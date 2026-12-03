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

import com.dedicatedcode.paikka.service.geometry.EncodedGeometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HistorySupportTest {

    @Test
    void timelineResolvesHalfOpenIntervals() {
        HistoryEntry first = entry(100, 200, "Old");
        HistoryEntry second = entry(200, 0, "New");
        HistoryTimeline timeline = HistoryTimeline.of(List.of(second, first));

        assertNull(timeline.resolveAt(99));
        assertEquals("Old", timeline.resolveAt(100).names().getFirst().text());
        assertEquals("Old", timeline.resolveAt(199).names().getFirst().text());
        assertEquals("New", timeline.resolveAt(200).names().getFirst().text());
        assertEquals("New", timeline.resolveAt(1_000).names().getFirst().text());
    }

    @Test
    void timelineRespectsDeletionGap() {
        HistoryTimeline timeline = HistoryTimeline.of(List.of(entry(100, 200, "Old"), entry(300, 0, "Restored")));
        assertNull(timeline.resolveAt(250));
        assertEquals("Restored", timeline.resolveAt(300).names().getFirst().text());
    }

    @Test
    void dateParserAcceptsDateAndInstant() {
        assertEquals(0L, HistoryDateParser.parseEpochSeconds("1970-01-01"));
        assertEquals(1_609_459_200L, HistoryDateParser.parseEpochSeconds("2021-01-01"));
        assertEquals(1_609_459_200L, HistoryDateParser.parseEpochSeconds("2021-01-01T00:00:00Z"));
        assertEquals(1_609_459_200L, HistoryDateParser.parseEpochSeconds("2021-01-01T01:00:00+01:00"));
        assertNull(HistoryDateParser.parseEpochSeconds(null));
        assertThrows(IllegalArgumentException.class,
                () -> HistoryDateParser.parseEpochSeconds("yesterday"));
    }

    @Test
    void significanceOnlyCaresAboutStoredFields() {
        assertFalse(HistorySignificance.namesChanged(
                List.of(new HistoryEntry.HistoryName("default", "Cafe")),
                List.of(new HistoryEntry.HistoryName("default", "Cafe"))));
        assertTrue(HistorySignificance.namesChanged(
                List.of(new HistoryEntry.HistoryName("default", "Cafe")),
                List.of(new HistoryEntry.HistoryName("default", "Bakery"))));
        assertFalse(HistorySignificance.addressChanged(
                new HistoryEntry.HistoryAddress("A", "1", null, null, null),
                new HistoryEntry.HistoryAddress("A", "1", null, null, null)));
        assertTrue(HistorySignificance.nodeMoved(43.0, 7.0, 43.001, 7.0, 5));
        assertFalse(HistorySignificance.nodeMoved(43.0, 7.0, 43.00001, 7.0, 5));
    }

    @Test
    void geometryChangeDetectsShapeGrowth() {
        GeometryFactory factory = new GeometryFactory();
        EncodedGeometry small = GeometryCodec.encode(factory.createPolygon(new Coordinate[]{
                new Coordinate(7.0, 43.0), new Coordinate(7.0, 43.001),
                new Coordinate(7.001, 43.001), new Coordinate(7.001, 43.0),
                new Coordinate(7.0, 43.0)}));
        EncodedGeometry large = GeometryCodec.encode(factory.createPolygon(new Coordinate[]{
                new Coordinate(7.0, 43.0), new Coordinate(7.0, 43.01),
                new Coordinate(7.01, 43.01), new Coordinate(7.01, 43.0),
                new Coordinate(7.0, 43.0)}));
        assertTrue(HistorySignificance.geometryChanged(small, large, 1e-7));
        assertFalse(HistorySignificance.geometryChanged(small, small, 1e-7));
    }

    private HistoryEntry entry(long from, long to, String name) {
        return new HistoryEntry(from, to, 1, 43.0f, 7.0f, "amenity", "cafe",
                List.of(new HistoryEntry.HistoryName("default", name)),
                null, List.of(), null);
    }
}
