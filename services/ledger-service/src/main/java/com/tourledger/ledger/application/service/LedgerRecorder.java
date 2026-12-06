package com.tourledger.ledger.application.service;

import com.tourledger.ledger.application.port.in.RecordLedgerEventUseCase;
import com.tourledger.ledger.application.port.out.JournalRepository;
import com.tourledger.ledger.application.port.out.PayablesRepository;
import com.tourledger.ledger.domain.model.JournalEntry;
import com.tourledger.ledger.domain.model.LedgerRules;
import com.tourledger.ledger.domain.model.LedgerRules.SupplierCost;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

/**
 * One transaction per fact: journal entry + (for confirmations) supplier obligations. The entry's source key is the
 * idempotency check: a redelivered or replayed event finds its entry and changes nothing. No processed_event table
 * is needed, the business key is stronger (it also catches the same fact re-published under a new eventId).
 */
@Service
@Transactional
class LedgerRecorder implements RecordLedgerEventUseCase {

    private final JournalRepository journal;
    private final PayablesRepository payables;

    LedgerRecorder(JournalRepository journal, PayablesRepository payables) {
        this.journal = journal;
        this.payables = payables;
    }

    @Override
    public Outcome record(LedgerEvent event) {
        LocalDate businessDate = LocalDate.ofInstant(event.occurredAt(), ZoneOffset.UTC);
        return switch (event) {
            case PaymentCaptured e -> append(LedgerRules.paymentCaptured(e.eventId(), e.paymentId(), e.bookingId(),
                    e.amount(), e.pspReference(), businessDate));
            case PaymentRefunded e -> append(LedgerRules.paymentRefunded(e.eventId(), e.refundId(), e.bookingId(),
                    e.amount(), e.pspReference(), businessDate));
            case BookingConfirmed e -> confirmed(e, businessDate);
        };
    }

    private Outcome confirmed(BookingConfirmed e, LocalDate businessDate) {
        List<SupplierCost> costs = e.lines().stream().map(l -> new SupplierCost(l.supplierId(), l.cost())).toList();
        JournalEntry entry = LedgerRules.bookingConfirmed(e.eventId(), e.bookingId(), e.totalSellPrice(), costs,
                businessDate);
        if (!journal.append(entry)) {
            return Outcome.DUPLICATE;
        }
        e.lines().forEach(l -> payables.upsertSupplier(l.supplierId(), l.supplierCountry()));
        LedgerRules.payables(costs).forEach((supplier, amount) ->
                payables.addObligation(e.bookingId(), supplier.supplierId(), amount, entry.id()));
        return Outcome.RECORDED;
    }

    private Outcome append(JournalEntry entry) {
        return journal.append(entry) ? Outcome.RECORDED : Outcome.DUPLICATE;
    }
}
