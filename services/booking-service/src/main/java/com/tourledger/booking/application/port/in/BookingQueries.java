package com.tourledger.booking.application.port.in;

import com.tourledger.booking.application.saga.SagaInstance;
import com.tourledger.booking.domain.model.Booking;
import com.tourledger.booking.domain.model.CancellationQuote;
import com.tourledger.booking.domain.model.Ids.BookingId;

import java.time.LocalDate;
import java.util.Optional;

public interface BookingQueries {

    Optional<BookingView> get(BookingId id);

    /** What cancelling on {@code date} would cost, line by line, on each supplier's working-day calendar. */
    CancellationQuote quoteCancellation(BookingId id, LocalDate date);

    record BookingView(Booking booking, SagaInstance saga) {
    }
}
