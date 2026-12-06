package com.tourledger.notification.adapter.out.email;

import com.tourledger.notification.application.port.out.NotificationSender;
import com.tourledger.notification.domain.model.Notification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Stand-in for an email provider (SES, SendGrid...). A real adapter would pass {@code notification.id()} as the
 * provider's idempotency key. Phase 5 adds templates and an SMS channel.
 */
@Component
class LoggingEmailSender implements NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(LoggingEmailSender.class);

    @Override
    public void send(Notification n) {
        log.info("EMAIL to={} subject=\"{}\" idempotencyKey={}", n.recipient(), n.subject(), n.id());
    }
}
