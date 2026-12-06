package com.tourledger.booking.application.saga;

import com.tourledger.booking.application.port.out.BookingRepository;
import com.tourledger.booking.application.port.out.SagaRepository;
import com.tourledger.booking.application.port.out.SupplierGateway;
import com.tourledger.booking.application.port.out.SupplierGateway.ConfirmOutcome;
import com.tourledger.booking.application.port.out.SupplierGateway.HoldOutcome;
import com.tourledger.booking.application.port.out.SupplierGateway.HoldRequest;
import com.tourledger.booking.domain.model.Booking;
import com.tourledger.booking.domain.model.BookingLine;
import com.tourledger.booking.domain.model.Ids.BookingId;
import com.tourledger.booking.domain.model.Ids.LineId;
import com.tourledger.booking.domain.model.LineStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * Drives one booking saga forward: <b>hold every supplier line → confirm every line → booking CONFIRMED</b>.
 *
 * <h2>Step pattern: record intent → call → record outcome</h2>
 * Each step is split into short transactions with the remote calls OUTSIDE any transaction (no DB connection or
 * row lock is held while a slow supplier answers):
 * <ol>
 *   <li>TX 1: mark PENDING lines HOLD_REQUESTED (intent is durable before we call anyone);</li>
 *   <li>no TX: call all suppliers in parallel (virtual threads) with deterministic idempotency keys;</li>
 *   <li>TX 2: re-load the aggregate (optimistic version check) and apply every outcome at once.</li>
 * </ol>
 * A crash between 1 and 3 leaves lines HOLD_REQUESTED; the next run re-sends the same keys and the supplier
 * answers with the hold it already made. Applying all outcomes in one transaction also avoids optimistic-lock
 * conflicts between the parallel calls of the same booking.
 *
 * <h2>Outcomes</h2>
 * Definitive "no" → compensation (executed from Phase 3). Unknown (timeout, 5xx, open circuit) → retry later
 * with exponential backoff, never treated as "no". Saga deadline passed → compensation.
 */
@Component
public class BookingSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(BookingSagaOrchestrator.class);
    private static final int MAX_STEPS_PER_RUN = 10;

    private final SagaRepository sagas;
    private final BookingRepository bookings;
    private final SupplierGateway suppliers;
    private final TransactionTemplate tx;
    private final SagaSettings settings;
    private final Clock clock;

    public BookingSagaOrchestrator(SagaRepository sagas, BookingRepository bookings, SupplierGateway suppliers,
                                   TransactionTemplate tx, SagaSettings settings, Clock clock) {
        this.sagas = sagas;
        this.bookings = bookings;
        this.suppliers = suppliers;
        this.tx = tx;
        this.settings = settings;
        this.clock = clock;
    }

    /** Runs the saga until it finishes, parks (waiting for a retry) or hands over to compensation. */
    public void run(UUID sagaId) {
        for (int step = 0; step < MAX_STEPS_PER_RUN; step++) {
            SagaInstance saga = sagas.find(sagaId).orElseThrow(() -> new IllegalStateException("no saga " + sagaId));
            if (!saga.status().isActive()) {
                return;
            }
            if (saga.deadlinePassed(clock.instant())) {
                inTx(() -> {
                    SagaInstance fresh = loadSaga(sagaId);
                    fresh.startCompensation("SAGA_DEADLINE_EXCEEDED", clock.instant());
                    sagas.update(fresh);
                });
                log.warn("saga {} exceeded its deadline, compensation required", sagaId);
                return;
            }
            boolean progressed = switch (saga.status()) {
                case STARTED -> begin(sagaId);
                case RESERVING -> reserve(saga);
                case CONFIRMING -> confirm(saga);
                default -> false;
            };
            if (!progressed) {
                return;
            }
        }
    }

    private boolean begin(UUID sagaId) {
        inTx(() -> {
            SagaInstance saga = loadSaga(sagaId);
            saga.advanceTo(SagaStatus.RESERVING, clock.instant(), settings.lease());
            sagas.update(saga);
        });
        return true;
    }

    // ------------------------------------------------------------------ step 1: hold every line

    private boolean reserve(SagaInstance saga) {
        // TX 1 - record intent
        Booking booking = inTx(() -> {
            Booking b = loadBooking(saga.bookingId());
            List<BookingLine> pending = b.linesIn(LineStatus.PENDING);
            if (pending.isEmpty()) {
                return b;
            }
            pending.forEach(l -> b.markHoldRequested(l.id()));
            bookings.update(b);
            return loadBooking(saga.bookingId());
        });

        // No TX - remote calls in parallel. HOLD_REQUESTED includes lines left over by a crashed run.
        Map<LineId, HoldOutcome> outcomes = callInParallel(booking.linesIn(LineStatus.HOLD_REQUESTED),
                line -> suppliers.hold(saga.holdKey(line.id()), HoldRequest.of(line)),
                cause -> new HoldOutcome.Unknown(cause));

        // TX 2 - record outcomes and decide
        return inTx(() -> {
            Instant now = clock.instant();
            // Write against the version this run STARTED with: if the lease was taken over meanwhile
            // (version bumped by claimDue), our update fails instead of overwriting the new owner (fencing).
            SagaInstance fresh = saga;
            Booking b = loadBooking(saga.bookingId());
            List<String> unknown = new ArrayList<>();
            outcomes.forEach((lineId, outcome) -> {
                if (b.findLine(lineId).map(l -> l.status() != LineStatus.HOLD_REQUESTED).orElse(true)) {
                    return; // already applied by a concurrent runner
                }
                switch (outcome) {
                    case HoldOutcome.Held held -> b.markHoldSucceeded(lineId, held.holdReference());
                    case HoldOutcome.Rejected rejected -> b.markHoldRejected(lineId, rejected.reason());
                    case HoldOutcome.Unknown u -> unknown.add(u.cause());
                }
            });
            bookings.update(b);

            if (b.anyLineRejected()) {
                String reasons = b.linesIn(LineStatus.REJECTED).stream()
                        .map(l -> l.supplierId() + "=" + l.rejectionReason()).toList().toString();
                fresh.startCompensation("SUPPLIER_REJECTED " + reasons, now);
                sagas.update(fresh);
                log.info("saga {}: hold rejected {}, compensation required", fresh.sagaId(), reasons);
                return false;
            }
            if (b.allLinesHeld()) {
                fresh.advanceTo(SagaStatus.CONFIRMING, now, settings.lease());
                sagas.update(fresh);
                return true;
            }
            retryLater(fresh, now, unknown.size() + " hold outcome(s) unknown: " + unknown);
            return false;
        });
    }

    // ------------------------------------------------------------------ step 2: confirm every line

    private boolean confirm(SagaInstance saga) {
        Booking booking = inTx(() -> loadBooking(saga.bookingId()));

        Map<LineId, ConfirmOutcome> outcomes = callInParallel(booking.linesIn(LineStatus.HELD),
                line -> suppliers.confirm(saga.holdKey(line.id()), line.supplierType()),
                cause -> new ConfirmOutcome.Unknown(cause));

        return inTx(() -> {
            Instant now = clock.instant();
            // Write against the version this run STARTED with: if the lease was taken over meanwhile
            // (version bumped by claimDue), our update fails instead of overwriting the new owner (fencing).
            SagaInstance fresh = saga;
            Booking b = loadBooking(saga.bookingId());
            List<String> unknown = new ArrayList<>();
            List<String> refused = new ArrayList<>();
            outcomes.forEach((lineId, outcome) -> {
                if (b.findLine(lineId).map(l -> l.status() != LineStatus.HELD).orElse(true)) {
                    return;
                }
                switch (outcome) {
                    case ConfirmOutcome.Confirmed c -> b.markLineConfirmed(lineId, c.supplierReference());
                    case ConfirmOutcome.Refused r -> refused.add(lineId.value() + "=" + r.reason());
                    case ConfirmOutcome.Unknown u -> unknown.add(u.cause());
                }
            });

            if (!refused.isEmpty()) {
                bookings.update(b);
                fresh.startCompensation("SUPPLIER_CONFIRM_REFUSED " + refused, now);
                sagas.update(fresh);
                return false;
            }
            if (b.allLinesConfirmed()) {
                b.confirm();                // the aggregate re-checks the invariant itself
                bookings.update(b);
                fresh.complete(now);
                sagas.update(fresh);
                log.info("saga {} completed: booking {} CONFIRMED", fresh.sagaId(), b.id());
                return false;
            }
            bookings.update(b);
            retryLater(fresh, now, unknown.size() + " confirm outcome(s) unknown: " + unknown);
            return false;
        });
    }

    // ------------------------------------------------------------------ helpers

    private void retryLater(SagaInstance saga, Instant now, String error) {
        saga.scheduleRetry(now, settings.backoff(saga.attempt(), ThreadLocalRandom.current().nextDouble()), error);
        sagas.update(saga);
        log.info("saga {} will retry (attempt {}): {}", saga.sagaId(), saga.attempt(), error);
    }

    /**
     * Fans out one call per line on virtual threads. Any unexpected exception becomes an "unknown" outcome:
     * when in doubt, the saga retries with the same key rather than assuming failure.
     */
    private <T> Map<LineId, T> callInParallel(List<BookingLine> lines, Function<BookingLine, T> call,
                                              Function<String, T> unknown) {
        Map<LineId, T> results = new LinkedHashMap<>();
        if (lines.isEmpty()) {
            return results;
        }
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Map<LineId, Future<T>> futures = new LinkedHashMap<>();
            lines.forEach(line -> futures.put(line.id(), pool.submit(() -> call.apply(line))));
            futures.forEach((lineId, future) -> {
                try {
                    results.put(lineId, future.get());
                } catch (ExecutionException e) {
                    results.put(lineId, unknown.apply(String.valueOf(e.getCause())));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    results.put(lineId, unknown.apply("interrupted"));
                }
            });
        }
        return results;
    }

    private SagaInstance loadSaga(UUID sagaId) {
        return sagas.find(sagaId).orElseThrow(() -> new IllegalStateException("no saga " + sagaId));
    }

    private Booking loadBooking(BookingId id) {
        return bookings.find(id).orElseThrow(() -> new IllegalStateException("no booking " + id));
    }

    private <T> T inTx(java.util.function.Supplier<T> work) {
        return tx.execute(status -> work.get());
    }

    private void inTx(Runnable work) {
        tx.executeWithoutResult(status -> work.run());
    }
}
