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

import java.util.Locale;

/**
 * Controls how much history is serialized into an API response.
 */
public enum HistoryMode {
    NONE,
    SUMMARY,
    FULL,
    MERGED;

    public static HistoryMode parse(String value) {
        if (value == null || value.isBlank()) {
            return NONE;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "none", "false", "off" -> NONE;
            case "summary", "names", "true", "on" -> SUMMARY;
            case "full", "all", "timeline" -> FULL;
            case "merged", "merge", "coalesced", "coalesce" -> MERGED;
            default -> throw new IllegalArgumentException(
                    "Invalid history mode '" + value + "'. Use none, summary, full or merged.");
        };
    }
}
