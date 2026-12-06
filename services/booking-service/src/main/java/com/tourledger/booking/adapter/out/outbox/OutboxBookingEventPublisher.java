package com.tourledger.booking.adapter.out.outbox;

import com.tourledger.booking.application.port.out.BookingEventPublisher;
import com.tourledger.booking.application.saga.SagaInstance;
import com.tourledger.booking.domain.model.Booking;
import com.tourledger.booking.domain.model.BookingLine;
import com.tourledger.booking.domain.model.WorkingCalendarProvider;
import com.tourledger.events.booking.BookingConfirmed;
import com.tourledger.events.booking.BookingFailed;
import com.tourledger.events.booking.BookingRequested;
import com.tourledger.events.common.EventMetadata;
import com.tourledger.events.common.Money;
import com.tourledger.events.common.SupplierType;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.List;
import java.util.UUID;

/**
 * Transactional outbox (ADR-0002): maps domain state to Avro events and INSERTs them into {@code outbox} within the
 * caller's transaction. Debezium publishes committed rows to Kafka; a rolled-back transaction leaves no event.
 *
 * <p>{@code Propagation.MANDATORY}: calling this outside a transaction is a bug (the event could exist without its
 * state change, or vice versa), so it fails loudly instead of silently opening a transaction of its own.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
class OutboxBookingEventPublisher implements BookingEventPublisher {

    static final String PRODUCER = "booking-service";
    static final String AGGREGATE_TYPE = "Booking";

    private final JdbcClient jdbc;
    private final AvroEventSerializer serializer;
    private final WorkingCalendarProvider calendars;
    private final OutboxProperties props;
    private final Clock clock;

    OutboxBookingEventPublisher(JdbcClient jdbc, AvroEventSerializer serializer, WorkingCalendarProvider calendars,
                                OutboxProperties props, Clock clock) {
        this.jdbc = jdbc;
        this.serializer = serializer;
        this.calendars = calendars;
        this.props = props;
        this.clock = clock;
    }

    @Override
    public void bookingRequested(Booking b, SagaInstance saga) {
        UUID eventId = UUID.randomUUID();
        append(eventId, b, "BookingRequested", BookingRequested.newBuilder()
                .setMetadata(metadata(eventId, "BookingRequested", saga))
                .setBookingId(b.id().value())
                .setTourId(b.tourId().value())
                .setCustomerId(b.customerId().value())
                .setLines(lines(b))
                .setTotalSellPrice(money(b.totalSellPrice()))
                .build());
    }

    @Override
    public void bookingConfirmed(Booking b, SagaInstance saga) {
        UUID eventId = UUID.randomUUID();
        append(eventId, b, "BookingConfirmed", BookingConfirmed.newBuilder()
                .setMetadata(metadata(eventId, "BookingConfirmed", saga))
                .setBookingId(b.id().value())
                .setTourId(b.tourId().value())
                .setCustomerId(b.customerId().value())
                .setPaymentId(null)                         // payment step arrives in Phase 4
                .setLines(lines(b))
                .setTotalSellPrice(money(b.totalSellPrice()))
                .setTotalCost(money(b.totalCost()))
                .build());
    }

    @Override
    public void bookingFailed(Booking b, SagaInstance saga) {
        UUID eventId = UUID.randomUUID();
        append(eventId, b, "BookingFailed", BookingFailed.newBuilder()
                .setMetadata(metadata(eventId, "BookingFailed", saga))
                .setBookingId(b.id().value())
                .setCustomerId(b.customerId().value())
                .setReasonCode(saga.compensationReasonCode())
                .setReason(b.failureReason().orElse(saga.compensationReasonCode()))
                .setRefundedAmount(null)                    // nothing is charged before Phase 4
                .build());
    }

    private void append(UUID eventId, Booking b, String eventType, SpecificRecord event) {
        String topic = props.bookingEventsTopic();
        jdbc.sql("""
                        INSERT INTO outbox (id, aggregate_type, aggregate_id, event_type, topic, payload)
                        VALUES (:id, :aggregateType, :aggregateId, :eventType, :topic, :payload)
                        """)
                .param("id", eventId)
                .param("aggregateType", AGGREGATE_TYPE)
                .param("aggregateId", b.id().value().toString())   // Kafka key: all events of a booking, in order
                .param("eventType", eventType)
                .param("topic", topic)
                .param("payload", serializer.serialize(topic, event))
                .update();
    }

    private EventMetadata metadata(UUID eventId, String eventType, SagaInstance saga) {
        return EventMetadata.newBuilder()
                .setEventId(eventId)
                .setEventType(eventType)
                .setOccurredAt(clock.instant())
                .setProducer(PRODUCER)
                .setCorrelationId(saga.sagaId().toString())
                .setCausationId(null)
                .build();
    }

    private List<com.tourledger.events.common.BookingLine> lines(Booking b) {
        return b.lines().stream().map(this::line).toList();
    }

    private com.tourledger.events.common.BookingLine line(BookingLine l) {
        return com.tourledger.events.common.BookingLine.newBuilder()
                .setLineId(l.id().value())
                .setSegmentId(l.segmentId().value())
                .setSupplierType(SupplierType.valueOf(l.supplierType().name()))
                .setSupplierId(l.supplierId())
                .setProductCode(l.productCode())
                .setServiceDate(l.serviceDate())
                .setQuantity(l.quantity())
                .setCost(money(l.cost()))
                .setSellPrice(money(l.sellPrice()))
                .setSupplierReference(l.supplierReference())
                .setCancellationDeadline(l.cancellationPolicy()
                        .deadline(l.serviceDate(), calendars.forCountry(l.supplierCountry())))
                .build();
    }

    private static Money money(com.tourledger.kernel.money.Money m) {
        return Money.newBuilder().setAmountMinor(m.amountMinor()).setCurrency(m.currencyCode()).build();
    }
}
