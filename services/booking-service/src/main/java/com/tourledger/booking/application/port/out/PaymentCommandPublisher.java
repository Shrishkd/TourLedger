package com.tourledger.booking.application.port.out;

import com.tourledger.booking.application.saga.SagaInstance;
import com.tourledger.booking.domain.model.Booking;

/**
 * Driven port for commands to payment-service (ADR-0007: async through the outbox, so an instruction is durable even
 * while payment-service is down). Same rule as {@link BookingEventPublisher}: call it inside the transaction that
 * records the intent ({@code CHARGE_REQUESTED}, {@code REFUND_REQUESTED}).
 *
 * <p>Each command carries a deterministic idempotency key ({@code <sagaId>:charge}, {@code <sagaId>:refund}):
 * however often it is delivered or re-sent, payment-service charges or refunds at most once.
 */
public interface PaymentCommandPublisher {

    void chargeCustomer(Booking booking, SagaInstance saga);

    void refundPayment(Booking booking, SagaInstance saga, String reason);
}
