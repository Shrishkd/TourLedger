package com.tourledger.messaging.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional outbox (ADR-0002): INSERTs the serialised message into {@code outbox} within the caller's
 * transaction. Debezium publishes committed rows to Kafka; a rolled-back transaction leaves no message.
 *
 * <p>{@code Propagation.MANDATORY}: calling this outside a transaction is a bug (the message could exist without its
 * state change, or vice versa), so it fails loudly instead of silently opening a transaction of its own.
 *
 * <p>Table (each producing service creates it, plus a publication for Debezium, in its own Flyway migration):
 * <pre>
 * CREATE TABLE outbox (
 *     id UUID PRIMARY KEY, aggregate_type VARCHAR(64) NOT NULL, aggregate_id VARCHAR(64) NOT NULL,
 *     event_type VARCHAR(128) NOT NULL, topic VARCHAR(255) NOT NULL, payload BYTEA NOT NULL,
 *     traceparent VARCHAR(55), tracestate VARCHAR(512), created_at TIMESTAMPTZ NOT NULL DEFAULT now());
 * CREATE PUBLICATION &lt;service&gt;_outbox_pub FOR TABLE outbox;
 * </pre>
 */
public class OutboxWriter {

    private final JdbcClient jdbc;
    private final AvroPayloadSerializer serializer;

    public OutboxWriter(JdbcClient jdbc, AvroPayloadSerializer serializer) {
        this.jdbc = jdbc;
        this.serializer = serializer;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void append(OutboxMessage message) {
        jdbc.sql("""
                        INSERT INTO outbox (id, aggregate_type, aggregate_id, event_type, topic, payload)
                        VALUES (:id, :aggregateType, :aggregateId, :eventType, :topic, :payload)
                        """)
                .param("id", message.eventId())
                .param("aggregateType", message.aggregateType())
                .param("aggregateId", message.aggregateId())
                .param("eventType", message.eventType())
                .param("topic", message.topic())
                .param("payload", serializer.serialize(message.topic(), message.payload()))
                .update();
    }
}
