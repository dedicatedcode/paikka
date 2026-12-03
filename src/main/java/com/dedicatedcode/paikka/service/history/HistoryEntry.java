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

import java.util.List;

/**
 * One significant state of an entity. Intervals are half-open:
 * {@code [validFrom, validTo)}. {@code validTo == 0} means open-ended.
 */
public record HistoryEntry(
        long validFrom,
        long validTo,
        int version,
        float lat,
        float lon,
        String type,
        String subtype,
        List<HistoryName> names,
        HistoryAddress address,
        List<HistoryHierarchy> hierarchy,
        EncodedGeometry boundary
) {

    public boolean activeAt(long epochSeconds) {
        return validFrom <= epochSeconds && (validTo == 0 || epochSeconds < validTo);
    }

    public boolean isActiveNow() {
        long now = System.currentTimeMillis() / 1000L;
        return validFrom <= now && (validTo == 0 || now < validTo);
    }

    public HistoryEntry withValidity(long newValidFrom, long newValidTo) {
        return new HistoryEntry(newValidFrom, newValidTo, version, lat, lon, type, subtype,
                names, address, hierarchy, boundary);
    }

    public record HistoryName(String lang, String text) {
    }

    public record HistoryAddress(String street, String houseNumber, String postcode,
                                 String city, String country) {
        public boolean isEmpty() {
            return street == null && houseNumber == null && postcode == null
                    && city == null && country == null;
        }
    }

    public record HistoryHierarchy(int level, String type, String name, long osmId, String code) {
    }
}
