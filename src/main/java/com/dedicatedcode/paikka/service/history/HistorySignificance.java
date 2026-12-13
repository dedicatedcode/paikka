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
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Significance rules for historical states. Only fields that Paikka actually
 * stores are compared, so noisy tag edits cannot create timeline entries.
 */
public final class HistorySignificance {

    private HistorySignificance() {
    }

    public static boolean namesChanged(List<HistoryEntry.HistoryName> previous,
                                       List<HistoryEntry.HistoryName> current) {
        return !nameMap(previous).equals(nameMap(current));
    }

    public static boolean addressChanged(HistoryEntry.HistoryAddress previous,
                                         HistoryEntry.HistoryAddress current) {
        if (previous == null || previous.isEmpty()) {
            return current != null && !current.isEmpty();
        }
        if (current == null || current.isEmpty()) {
            return true;
        }
        return !Objects.equals(previous.street(), current.street())
                || !Objects.equals(previous.houseNumber(), current.houseNumber())
                || !Objects.equals(previous.postcode(), current.postcode())
                || !Objects.equals(previous.city(), current.city())
                || !Objects.equals(previous.country(), current.country());
    }

    public static boolean geometryChanged(EncodedGeometry previous,
                                          EncodedGeometry current,
                                          double toleranceDegrees) {
        boolean previousEmpty = previous == null || previous.isEmpty();
        boolean currentEmpty = current == null || current.isEmpty();
        if (previousEmpty || currentEmpty) {
            return previousEmpty != currentEmpty;
        }
        if (previous.format() == current.format()
                && java.util.Arrays.equals(previous.data(), current.data())) {
            return false;
        }
        Geometry a = GeometryCodec.decode(previous.format(), previous.data());
        Geometry b = GeometryCodec.decode(current.format(), current.data());
        if (a == null || b == null) {
            return !java.util.Arrays.equals(previous.data(), current.data());
        }
        return geometryChanged(a, b, toleranceDegrees);
    }

    /**
     * Compares already-decoded geometries. This avoids serializing both sides again for every
     * historical boundary event.
     */
    public static boolean geometryChanged(Geometry a, Geometry b, double toleranceDegrees) {
        boolean previousEmpty = a == null || a.isEmpty();
        boolean currentEmpty = b == null || b.isEmpty();
        if (previousEmpty || currentEmpty) {
            return previousEmpty != currentEmpty;
        }
        Envelope ea = a.getEnvelopeInternal();
        Envelope eb = b.getEnvelopeInternal();
        double tolerance = Math.max(0, toleranceDegrees);
        if (Math.abs(ea.getMinX() - eb.getMinX()) > tolerance
                || Math.abs(ea.getMinY() - eb.getMinY()) > tolerance
                || Math.abs(ea.getMaxX() - eb.getMaxX()) > tolerance
                || Math.abs(ea.getMaxY() - eb.getMaxY()) > tolerance) {
            return true;
        }
        double maxArea = Math.max(a.getArea(), b.getArea());
        if (maxArea > 0 && Math.abs(a.getArea() - b.getArea()) / maxArea > 1e-4) {
            return true;
        }
        return !a.equalsExact(b, tolerance);
    }

    public static boolean nodeMoved(double lat1, double lon1, double lat2, double lon2,
                                    double thresholdMeters) {
        if (!Double.isFinite(lat1) || !Double.isFinite(lon1)
                || !Double.isFinite(lat2) || !Double.isFinite(lon2)) {
            return true;
        }
        double latMeters = (lat1 - lat2) * 111_320.0;
        double lonMeters = (lon1 - lon2) * 111_320.0
                * Math.cos(Math.toRadians((lat1 + lat2) / 2.0));
        return Math.sqrt(latMeters * latMeters + lonMeters * lonMeters)
                > Math.max(0, thresholdMeters);
    }

    private static Map<String, String> nameMap(List<HistoryEntry.HistoryName> names) {
        Map<String, String> map = new HashMap<>();
        if (names != null) {
            for (HistoryEntry.HistoryName name : names) {
                if (name != null && name.lang() != null && name.text() != null) {
                    map.put(name.lang(), name.text());
                }
            }
        }
        return map;
    }
}
