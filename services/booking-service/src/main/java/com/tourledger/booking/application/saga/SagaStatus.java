package com.tourledger.booking.application.saga;

/**
 * Technical state of the booking saga (separate from the business {@code BookingStatus}).
 * Phase 2 drives STARTED → RESERVING → CONFIRMING → COMPLETED and parks failures in COMPENSATING;
 * Phase 3 adds the compensation executor (COMPENSATING → COMPENSATED / NEEDS_ATTENTION).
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

    /** Statuses the forward-path runner works on. */
    public boolean isActive() {
        return this == STARTED || this == RESERVING || this == CONFIRMING;
    }
}
