/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or
 *  modify it under the terms of the GNU Affero General Public License
 *  as published by the Free Software Foundation, either version 3 or
 *  any later version.
 *
 *  Paikka is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied
 *  warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *  See the GNU Affero General Public License for more details.
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.history;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/**
 * Parses the public {@code date} query parameter.
 *
 * <p>A date-only value is interpreted as the start of that day in UTC. All
 * other values must be ISO-8601 instants or offset date-times.</p>
 */
public final class HistoryDateParser {

    private HistoryDateParser() {
    }

    public static Long parseEpochSeconds(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        try {
            if (trimmed.length() == 10) {
                return LocalDate.parse(trimmed, DateTimeFormatter.ISO_LOCAL_DATE)
                        .atStartOfDay(ZoneOffset.UTC)
                        .toEpochSecond();
            }
            try {
                return Instant.parse(trimmed).getEpochSecond();
            } catch (DateTimeParseException ignored) {
                // Try offset date-time and local date-time below.
            }
            try {
                return OffsetDateTime.parse(trimmed, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                        .toInstant()
                        .getEpochSecond();
            } catch (DateTimeParseException ignored) {
                // Try local date-time below.
            }
            return LocalDateTime.parse(trimmed, DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                    .toInstant(ZoneOffset.UTC)
                    .getEpochSecond();
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Invalid date '" + value + "'. Use YYYY-MM-DD or an ISO-8601 timestamp.", e);
        }
    }

    public static String formatEpochSeconds(long epochSeconds) {
        return DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochSecond(epochSeconds));
    }

    public static String formatNullableEpochSeconds(long epochSeconds) {
        return epochSeconds <= 0 ? null : formatEpochSeconds(epochSeconds);
    }
}
