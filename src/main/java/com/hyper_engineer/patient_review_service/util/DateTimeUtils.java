package com.hyper_engineer.patient_review_service.util;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

public final class DateTimeUtils {

    private DateTimeUtils() {
    }

    // Add months to an Instant using UTC zone rules
    public static Instant addMonthsToInstant(Instant base, int months) {
        if (base == null) return null;
        ZonedDateTime z = ZonedDateTime.ofInstant(base, ZoneOffset.UTC);
        return z.plusMonths(months).toInstant();
    }
}