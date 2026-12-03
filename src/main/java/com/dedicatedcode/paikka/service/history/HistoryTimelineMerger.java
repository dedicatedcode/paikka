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
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.history;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Presentation-only coalescing for historical timelines.
 *
 * <p>Short-lived states are folded forward into the following significant
 * state. This is useful for editing sessions where an object was saved, then
 * its name or tags were added seconds later. The stored timeline is never
 * changed; only the API response is merged.</p>
 */
public final class HistoryTimelineMerger {

    private HistoryTimelineMerger() {
    }

    public static List<HistoryEntry> merge(List<HistoryEntry> entries, long thresholdSeconds) {
        if (entries == null || entries.size() < 2 || thresholdSeconds <= 0) {
            return entries == null ? List.of() : entries;
        }

        List<HistoryEntry> sorted = new ArrayList<>(entries);
        sorted.sort(Comparator.comparingLong(HistoryEntry::validFrom));

        List<HistoryEntry> result = new ArrayList<>(sorted.size());
        long pendingValidFrom = -1;

        for (int i = 0; i < sorted.size(); i++) {
            HistoryEntry entry = sorted.get(i);
            boolean hasNext = i + 1 < sorted.size();
            boolean shortAndContiguous = hasNext
                    && isContiguous(entry, sorted.get(i + 1))
                    && durationSeconds(entry) < thresholdSeconds;

            if (shortAndContiguous) {
                if (pendingValidFrom < 0) {
                    pendingValidFrom = entry.validFrom();
                }
                continue;
            }

            if (pendingValidFrom >= 0) {
                result.add(entry.withValidity(pendingValidFrom, entry.validTo()));
                pendingValidFrom = -1;
            } else {
                result.add(entry);
            }
        }

        return result;
    }

    private static boolean isContiguous(HistoryEntry previous, HistoryEntry next) {
        return previous.validTo() != 0 && previous.validTo() == next.validFrom();
    }

    private static long durationSeconds(HistoryEntry entry) {
        if (entry.validTo() == 0 || entry.validTo() <= entry.validFrom()) {
            return Long.MAX_VALUE;
        }
        return entry.validTo() - entry.validFrom();
    }
}
