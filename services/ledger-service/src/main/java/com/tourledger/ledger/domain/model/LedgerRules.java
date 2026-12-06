package com.tourledger.ledger.domain.model;

import com.tourledger.kernel.money.Money;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * How each business fact moves money between accounts:
 * <pre>
 * PaymentCaptured    Dr 1000 Cash               Cr 2100 Customer deposits    (we hold the customer's money)
 * BookingConfirmed   Dr 2100 Customer deposits  Cr 4000 Revenue              (sell price: deposit becomes revenue)
 *                    Dr 5000 Cost of sales      Cr 2000 Payable[supplier]    (cost, one pair per supplier)
 * PaymentRefunded    Dr 2100 Customer deposits  Cr 1000 Cash
 * SupplierPayout     Dr 2000 Payable[supplier]  Cr 1000 Cash
 * </pre>
 * Every pair balances on its own, so the entries can arrive in any order (the topics are independent): customer
 * deposits may dip below zero for a moment if BookingConfirmed overtakes PaymentCaptured, the ledger as a whole
 * always balances.
 */
public final class LedgerRules {

    private LedgerRules() {
    }

    /** A supplier's cost on a confirmed booking. Several lines of one supplier are summed into one payable. */
    public record SupplierCost(String supplierId, Money cost) {
    }

    public static JournalEntry paymentCaptured(UUID eventId, UUID paymentId, UUID bookingId, Money amount,
                                               String pspReference, LocalDate businessDate) {
        return new JournalEntry(UUID.randomUUID(), "PaymentCaptured:" + paymentId, EntryType.PAYMENT_CAPTURED,
                eventId, bookingId, pspReference, businessDate, "Customer payment captured for booking " + bookingId,
                List.of(Posting.debit(Account.CASH, amount), Posting.credit(Account.CUSTOMER_DEPOSITS, amount)));
    }

    public static JournalEntry paymentRefunded(UUID eventId, UUID refundId, UUID bookingId, Money amount,
                                               String pspReference, LocalDate businessDate) {
        return new JournalEntry(UUID.randomUUID(), "PaymentRefunded:" + refundId, EntryType.PAYMENT_REFUNDED,
                eventId, bookingId, pspReference, businessDate, "Refund to customer for booking " + bookingId,
                List.of(Posting.debit(Account.CUSTOMER_DEPOSITS, amount), Posting.credit(Account.CASH, amount)));
    }

    public static JournalEntry bookingConfirmed(UUID eventId, UUID bookingId, Money totalSellPrice,
                                                List<SupplierCost> costs, LocalDate businessDate) {
        List<Posting> postings = new ArrayList<>();
        postings.add(Posting.debit(Account.CUSTOMER_DEPOSITS, totalSellPrice));
        postings.add(Posting.credit(Account.REVENUE, totalSellPrice));
        payables(costs).forEach((supplier, cost) -> {
            postings.add(Posting.debit(Account.COST_OF_SALES, cost));
            postings.add(Posting.credit(Account.SUPPLIER_PAYABLE, cost, supplier.supplierId()));
        });
        return new JournalEntry(UUID.randomUUID(), "BookingConfirmed:" + bookingId, EntryType.BOOKING_CONFIRMED,
                eventId, bookingId, null, businessDate, "Booking " + bookingId + " confirmed: revenue and supplier costs",
                postings);
    }

    public static JournalEntry supplierPayout(UUID payoutId, String supplierId, Money amount, LocalDate businessDate) {
        return new JournalEntry(UUID.randomUUID(), "SupplierPayout:" + payoutId, EntryType.SUPPLIER_PAYOUT, null, null,
                null, businessDate, "Payout " + payoutId + " to supplier " + supplierId,
                List.of(Posting.debit(Account.SUPPLIER_PAYABLE, amount, supplierId), Posting.credit(Account.CASH, amount)));
    }

    /** Sums cost per (supplier, currency), keeping the order in which suppliers appear. */
    public static Map<SupplierCost, Money> payables(List<SupplierCost> costs) {
        Map<SupplierCost, Money> sums = new LinkedHashMap<>();
        for (SupplierCost c : costs) {
            SupplierCost key = new SupplierCost(c.supplierId(), Money.zero(c.cost().currency()));
            sums.merge(key, c.cost(), Money::plus);
        }
        return sums;
    }
}
