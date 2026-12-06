package com.tourledger.booking.application.saga;

import com.tourledger.booking.domain.model.Ids.BookingId;
import com.tourledger.booking.domain.model.Ids.LineId;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Persisted state of one booking saga.
 *
 * <p>{@code nextAttemptAt} doubles as a <b>lease</b>: while it lies in the future, no poller picks the saga up.
 * A runner that crashes simply lets its lease expire, and another instance resumes the saga from its persisted
 * state. Every step is safe to repeat because supplier calls use deterministic keys ({@link #holdKey}).
 */
public final class SagaInstance {

    private final UUID sagaId;
    private final BookingId bookingId;
    private SagaStatus status;
    private int attempt;
    private Instant nextAttemptAt;
    private final Instant deadlineAt;
    private String lastError;
    private final long version;

    public SagaInstance(UUID sagaId, BookingId bookingId, SagaStatus status, int attempt, Instant nextAttemptAt,
                        Instant deadlineAt, String lastError, long version) {
        this.sagaId = Objects.requireNonNull(sagaId);
        this.bookingId = Objects.requireNonNull(bookingId);
        this.status = Objects.requireNonNull(status);
        this.attempt = attempt;
        this.nextAttemptAt = Objects.requireNonNull(nextAttemptAt);
        this.deadlineAt = Objects.requireNonNull(deadlineAt);
        this.lastError = lastError;
        this.version = version;
    }

    /** New saga, leased to the creator for {@code lease} so the poller does not race the immediate kick-off. */
    public static SagaInstance start(BookingId bookingId, Instant now, Duration lease, Duration timeout) {
        return new SagaInstance(UUID.randomUUID(), bookingId, SagaStatus.STARTED, 0, now.plus(lease),
                now.plus(timeout), null, 0);
    }

    /**
     * Deterministic idempotency key for everything this saga does with one line at its supplier.
     * Re-running a step after a crash or timeout sends the same key, so the supplier returns the same hold.
     */
    public String holdKey(LineId lineId) {
        return sagaId + ":" + lineId.value();
    }

    /** Progress was made: move on, reset the failure counter, keep the lease. */
    public void advanceTo(SagaStatus next, Instant now, Duration lease) {
        this.status = next;
        this.attempt = 0;
        this.lastError = null;
        this.nextAttemptAt = now.plus(lease);
    }

    /** No progress (outcomes unknown): release the lease until {@code now + backoff}. */
    public void scheduleRetry(Instant now, Duration backoff, String error) {
        this.attempt++;
        this.lastError = error;
        this.nextAttemptAt = now.plus(backoff);
    }

    /** Forward path is over; compensation must run (executed from Phase 3 on). */
    public void startCompensation(String reason, Instant now) {
        this.status = SagaStatus.COMPENSATING;
        this.attempt = 0;
        this.lastError = reason;
        this.nextAttemptAt = now;
    }

    public void complete(Instant now) {
        this.status = SagaStatus.COMPLETED;
        this.lastError = null;
        this.nextAttemptAt = now;
    }

    public boolean deadlinePassed(Instant now) {
        return !now.isBefore(deadlineAt);
    }

    public UUID sagaId() {
        return sagaId;
    }

    public BookingId bookingId() {
        return bookingId;
    }

    public SagaStatus status() {
        return status;
    }

    public int attempt() {
        return attempt;
    }

    public Instant nextAttemptAt() {
        return nextAttemptAt;
    }

    public Instant deadlineAt() {
        return deadlineAt;
    }

    public String lastError() {
        return lastError;
    }

    public long version() {
        return version;
    }
}
