package com.tourledger.booking.application.saga;

import com.tourledger.booking.application.port.out.SagaRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

/**
 * Two ways a saga gets executed:
 * <ol>
 *   <li><b>Kick-off:</b> right after the booking transaction commits (fast path, no polling delay).</li>
 *   <li><b>Recovery poller:</b> every second, claims sagas whose lease expired or whose retry is due:
 *       crashed instances, retries after unknown outcomes, sagas that never got their kick-off.</li>
 * </ol>
 * Correctness never depends on (1); it only lowers latency. (2) alone would complete every saga.
 */
@Component
public class SagaRunner {

    private static final Logger log = LoggerFactory.getLogger(SagaRunner.class);

    private final BookingSagaOrchestrator orchestrator;
    private final SagaRepository sagas;
    private final ExecutorService executor;
    private final SagaSettings settings;
    private final Clock clock;
    /** Local de-duplication: don't start a second run of a saga this instance is already running. */
    private final Set<UUID> running = ConcurrentHashMap.newKeySet();

    private final boolean recoveryEnabled;

    public SagaRunner(BookingSagaOrchestrator orchestrator, SagaRepository sagas,
                      @Qualifier("sagaExecutor") ExecutorService executor, SagaSettings settings, Clock clock,
                      @Value("${tourledger.saga.recovery.enabled:true}") boolean recoveryEnabled) {
        this.orchestrator = orchestrator;
        this.sagas = sagas;
        this.executor = executor;
        this.settings = settings;
        this.clock = clock;
        this.recoveryEnabled = recoveryEnabled;
    }

    /** AFTER_COMMIT: never start a saga for a booking whose transaction might still roll back. */
    @TransactionalEventListener
    public void onSagaStarted(SagaStartRequested event) {
        submit(event.sagaId());
    }

    @Scheduled(fixedDelayString = "${tourledger.saga.poll-interval:PT1S}")
    public void resumeDueSagas() {
        if (!recoveryEnabled) {
            return;
        }
        Instant now = clock.instant();
        List<UUID> claimed = sagas.claimDue(now, now.plus(settings.lease()), settings.pollBatch());
        claimed.forEach(this::submit);
    }

    private void submit(UUID sagaId) {
        if (!running.add(sagaId)) {
            return;
        }
        try {
            executor.execute(() -> {
                try {
                    orchestrator.run(sagaId);
                } catch (OptimisticLockingFailureException e) {
                    log.info("saga {} was advanced by another runner, stepping back", sagaId);
                } catch (RuntimeException e) {
                    log.warn("saga {} run failed, it will be resumed when its lease expires", sagaId, e);
                } finally {
                    running.remove(sagaId);
                }
            });
        } catch (RejectedExecutionException shuttingDown) {
            running.remove(sagaId); // the lease expires and another instance resumes it
        }
    }
}
