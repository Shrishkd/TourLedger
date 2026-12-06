package com.tourledger.booking.application.saga;

/**
 * Technical state of the booking saga (separate from the business {@code BookingStatus}).
 *
 * <pre>
 * STARTED → RESERVING → CONFIRMING → COMPLETED
 *               │            │
 *               └────────────┴──► COMPENSATING → COMPENSATED
 *                                      │   ▲
 *                                      ▼   │ (operator retry)
 *                                 NEEDS_ATTENTION
 * </pre>
 * The CHARGING step is inserted between RESERVING and CONFIRMING in Phase 4.
 */
public enum SagaStatus {
    STARTED,
    RESERVING,
    CONFIRMING,
    COMPLETED,
    COMPENSATING,
    COMPENSATED,
    NEEDS_ATTENTION;

    /** Forward path: still trying to complete the booking (bounded by the saga deadline). */
    public boolean isForward() {
        return this == STARTED || this == RESERVING || this == CONFIRMING;
    }

    /** Statuses a runner works on: forward path plus compensation. */
    public boolean isActive() {
        return isForward() || this == COMPENSATING;
    }
}
