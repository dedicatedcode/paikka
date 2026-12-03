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
import java.util.Collections;
import java.util.List;

/**
 * Ordered, immutable timeline. Entries are sorted by {@code validFrom}.
 */
public final class HistoryTimeline {

    private final List<HistoryEntry> entries;

    private HistoryTimeline(List<HistoryEntry> entries) {
        this.entries = entries;
    }

    public static HistoryTimeline empty() {
        return new HistoryTimeline(List.of());
    }

    public static HistoryTimeline of(List<HistoryEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return empty();
        }
        List<HistoryEntry> sorted = new ArrayList<>(entries);
        sorted.sort((a, b) -> {
            int byTime = Long.compare(a.validFrom(), b.validFrom());
            return byTime != 0 ? byTime : Integer.compare(a.version(), b.version());
        });
        return new HistoryTimeline(Collections.unmodifiableList(sorted));
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    public int size() {
        return entries.size();
    }

    public List<HistoryEntry> entries() {
        return entries;
    }

    public HistoryEntry latest() {
        return entries.isEmpty() ? null : entries.getLast();
    }

    /**
     * Returns the significant state valid at the given instant, or {@code null}
     * if the entity did not exist then (before creation or after deletion).
     */
    public HistoryEntry resolveAt(long epochSeconds) {
        if (entries.isEmpty()) {
            return null;
        }
        int low = 0;
        int high = entries.size() - 1;
        HistoryEntry candidate = null;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            HistoryEntry entry = entries.get(mid);
            if (entry.validFrom() <= epochSeconds) {
                candidate = entry;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        if (candidate == null) {
            return null;
        }
        return candidate.activeAt(epochSeconds) ? candidate : null;
    }
}
