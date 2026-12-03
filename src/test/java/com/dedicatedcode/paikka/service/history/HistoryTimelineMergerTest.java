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

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class HistoryTimelineMergerTest {

    @Test
    void shortStateIsFoldedIntoFollowingState() {
        HistoryEntry shortState = entry(100, 110, "Empty");
        HistoryEntry next = entry(110, 2_000, "Papa No");

        List<HistoryEntry> merged = HistoryTimelineMerger.merge(List.of(shortState, next), 60);

        assertEquals(1, merged.size());
        assertEquals(100, merged.getFirst().validFrom());
        assertEquals(2_000, merged.getFirst().validTo());
        assertEquals("Papa No", merged.getFirst().names().getFirst().text());
    }

    @Test
    void shortStateIsNotMergedAcrossDeletionGap() {
        HistoryEntry first = entry(100, 110, "Old");
        HistoryEntry second = entry(120, 2_000, "New");

        List<HistoryEntry> merged = HistoryTimelineMerger.merge(List.of(first, second), 60);

        assertEquals(2, merged.size());
        assertEquals(100, merged.get(0).validFrom());
        assertEquals(110, merged.get(0).validTo());
        assertEquals(120, merged.get(1).validFrom());
    }

    @Test
    void chainOfShortStatesIsFoldedIntoNextStableState() {
        HistoryEntry first = entry(100, 110, "First");
        HistoryEntry second = entry(110, 120, "Second");
        HistoryEntry stable = entry(120, 2_000, "Stable");

        List<HistoryEntry> merged = HistoryTimelineMerger.merge(List.of(first, second, stable), 60);

        assertEquals(1, merged.size());
        assertEquals(100, merged.getFirst().validFrom());
        assertEquals(2_000, merged.getFirst().validTo());
        assertEquals("Stable", merged.getFirst().names().getFirst().text());
    }

    @Test
    void shortStateBeforeStableStateFoldsForward() {
        HistoryEntry stable = entry(100, 1_000, "Stable");
        HistoryEntry shortState = entry(1_000, 1_010, "Typo");
        HistoryEntry next = entry(1_010, 2_000, "Corrected");

        List<HistoryEntry> merged = HistoryTimelineMerger.merge(List.of(stable, shortState, next), 60);

        assertEquals(2, merged.size());
        assertEquals("Stable", merged.get(0).names().getFirst().text());
        assertEquals(1_000, merged.get(1).validFrom());
        assertEquals(2_000, merged.get(1).validTo());
        assertEquals("Corrected", merged.get(1).names().getFirst().text());
    }

    @Test
    void finalShortStateIsKept() {
        HistoryEntry shortState = entry(100, 110, "Current");

        List<HistoryEntry> merged = HistoryTimelineMerger.merge(List.of(shortState), 60);

        assertEquals(1, merged.size());
        assertEquals(100, merged.getFirst().validFrom());
        assertEquals(110, merged.getFirst().validTo());
    }

    @Test
    void disabledThresholdLeavesTimelineUnchanged() {
        List<HistoryEntry> entries = List.of(entry(100, 110, "A"), entry(110, 2_000, "B"));

        List<HistoryEntry> merged = HistoryTimelineMerger.merge(entries, 0);

        assertEquals(2, merged.size());
    }

    private HistoryEntry entry(long from, long to, String name) {
        return new HistoryEntry(from, to, 1, 52.5f, 13.4f, "amenity", "restaurant",
                List.of(new HistoryEntry.HistoryName("default", name)),
                null, List.of(), null);
    }
}
