/**
 * Consumer-side Kafka plumbing shared by every consuming service (ADR-0009, ADR-0013):
 * {@link com.tourledger.messaging.idempotency.ProcessedEvents} (idempotent consumer),
 * {@link com.tourledger.messaging.deadletter.DeadLetterRecorder} (DLT → table) and
 * {@link com.tourledger.messaging.deadletter.DeadLetterReplayer} (table → source topic) with an admin API.
 */
package com.tourledger.messaging;
