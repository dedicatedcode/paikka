/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or
 *  modify it under the terms of the GNU Affero General Public License
 *  as published by the Free Software Foundation, either version 3 or
 *  any later version.
 *
 *  Paikka is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *  See the GNU Affero General Public License for more details.
 * You should have received a copy of the GNU Affero General Public License
 * along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public record PaikkaMetadata(
        @JsonProperty("importTimestamp") String importTimestamp,
        @JsonProperty("dataVersion") String dataVersion,
        @JsonProperty("file") List<String> files,
        @JsonProperty("gridLevel") Integer gridLevel,
        @JsonProperty("paikkaVersion") String paikkaVersion,
        @JsonProperty("geometryFormat") String geometryFormat,
        @JsonProperty("historyEnabled") Boolean historyEnabled,
        @JsonProperty("historySchemaVersion") Integer historySchemaVersion,
        @JsonProperty("regionOsmId") Long regionOsmId,
        @JsonProperty("regionAdminLevel") Integer regionAdminLevel,
        @JsonProperty("countryCode") String countryCode,
        @JsonProperty("regionName") String regionName,
        @JsonProperty("bounds") List<Double> bounds,
        @JsonProperty("coveringCells") List<Long> coveringCells
) {
    public PaikkaMetadata(
            String importTimestamp,
            String dataVersion,
            List<String> files,
            Integer gridLevel,
            String paikkaVersion,
            String geometryFormat,
            Boolean historyEnabled,
            Integer historySchemaVersion
    ) {
        this(importTimestamp, dataVersion, files, gridLevel, paikkaVersion, geometryFormat,
                historyEnabled, historySchemaVersion, null, null, null, null, null, null);
    }
}
