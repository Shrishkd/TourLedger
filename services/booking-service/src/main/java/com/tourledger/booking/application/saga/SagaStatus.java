package com.tourledger.booking.application.saga;

/**
 * Technical state of the booking saga (separate from the business {@code BookingStatus}).
 *
 * <pre>
 * STARTED → RESERVING → CHARGING → CONFIRMING → COMPLETED
 *               │           │           │
 *               └───────────┴───────────┴──► COMPENSATING → COMPENSATED
 *                (declined)                       │   ▲
 *                                                 ▼   │ (operator retry)
 *                                            NEEDS_ATTENTION
 * </pre>
 * CHARGING waits for payment-service's reply (PaymentCaptured / PaymentFailed) and has NO deadline: once the charge
 * is requested, the saga never walks away from it without a definitive answer (ADR-0014).
 */
public enum SagaStatus {
    STARTED,
    RESERVING,
    CHARGING,
    CONFIRMING,
    COMPLETED,
    COMPENSATING,
    COMPENSATED,
    NEEDS_ATTENTION;

    /** Forward path: still trying to complete the booking. */
    public boolean isForward() {
        return this == STARTED || this == RESERVING || this == CHARGING || this == CONFIRMING;
    }

    /**
     * Forward steps bounded by the saga deadline. CHARGING is not: walking away from a charge whose outcome is
     * unknown could leave the customer charged for a failed booking. It waits for payment-service's answer.
     */
    public boolean hasDeadline() {
        return this == STARTED || this == RESERVING || this == CONFIRMING;
    }

    /** Statuses a runner works on: forward path plus compensation. */
    public boolean isActive() {
        return isForward() || this == COMPENSATING;
    }
}
