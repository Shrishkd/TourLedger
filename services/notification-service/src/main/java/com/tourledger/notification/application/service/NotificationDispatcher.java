package com.tourledger.notification.application.service;

import com.tourledger.notification.application.port.in.DispatchNotificationsUseCase;
import com.tourledger.notification.application.port.out.NotificationRepository;
import com.tourledger.notification.application.port.out.NotificationSender;
import com.tourledger.notification.domain.model.Notification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Sends PENDING notifications outside any transaction: claim (lease) → send → record the result. The same
 * "lease, call, record" shape as the booking saga, for the same reason: never hold a DB transaction open across a
 * remote call.
 */
@Service
public class NotificationDispatcher implements DispatchNotificationsUseCase {

    private static final Logger log = LoggerFactory.getLogger(NotificationDispatcher.class);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final int BATCH = 50;

    private final NotificationRepository notifications;
    private final NotificationSender sender;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final int maxAttempts;

    public NotificationDispatcher(NotificationRepository notifications, NotificationSender sender,
                                  TransactionTemplate tx, Clock clock,
                                  @Value("${tourledger.notification.max-send-attempts:5}") int maxAttempts) {
        this.notifications = notifications;
        this.sender = sender;
        this.tx = tx;
        this.clock = clock;
        this.maxAttempts = maxAttempts;
    }

    @Override
    public int dispatchDue() {
        Instant now = clock.instant();
        List<Notification> due = tx.execute(s -> notifications.claimDue(now, now.plus(LEASE), BATCH));
        for (Notification n : due) {
            try {
                sender.send(n);
                n.markSent(clock.instant());
            } catch (RuntimeException e) {
                Duration backoff = Duration.ofSeconds(Math.min(300, 1L << Math.min(n.attempts() + 1, 8)));
                n.recordSendFailure(e.toString(), clock.instant(), backoff, maxAttempts);
                log.warn("notification {} send failed (attempt {}): {}", n.id(), n.attempts(), e.toString());
            }
            tx.executeWithoutResult(s -> notifications.update(n));
        }
        return due.size();
    }
}
