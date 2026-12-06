package com.tourledger.ledger.application.port.in;

import com.tourledger.kernel.money.Money;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Turns a business fact into a journal entry, exactly once per fact (by business key, not by eventId). */
public interface RecordLedgerEventUseCase {

    Outcome record(LedgerEvent event);

    enum Outcome { RECORDED, DUPLICATE }

    sealed interface LedgerEvent {
        UUID eventId();

        UUID bookingId();

        Instant occurredAt();
    }

    record PaymentCaptured(UUID eventId, UUID paymentId, UUID bookingId, Money amount, String pspReference,
                           Instant occurredAt) implements LedgerEvent {
    }

    record PaymentRefunded(UUID eventId, UUID refundId, UUID bookingId, Money amount, String pspReference,
                           Instant occurredAt) implements LedgerEvent {
    }

    record BookingConfirmed(UUID eventId, UUID bookingId, Money totalSellPrice, List<Line> lines, Instant occurredAt)
            implements LedgerEvent {
    }

    /** @param supplierCountry ISO-3166, may be null for events produced before Phase 4 */
    record Line(String supplierId, String supplierCountry, Money cost) {
    }
}
