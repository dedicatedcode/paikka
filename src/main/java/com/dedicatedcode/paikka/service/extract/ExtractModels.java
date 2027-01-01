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
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.extract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

public final class ExtractModels {

    private ExtractModels() {
    }

    public record CountryInfo(
            String code,
            String name,
            List<Long> osmIds,
            List<Double> bounds
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record CountrySummary(
            String code,
            String name,
            List<Double> bounds
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExtractCatalog(
            String dataVersion,
            boolean historyEnabled,
            int chunkSizeBytes,
            List<CountrySummary> countries
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExtractPart(
            int index,
            long offset,
            long sizeBytes,
            String sha256,
            String url
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExtractManifest(
            String dataVersion,
            String regionCode,
            String regionName,
            long totalBytes,
            String sha256,
            int chunkSizeBytes,
            boolean historyEnabled,
            String createdAt,
            List<Double> bounds,
            List<ExtractPart> parts
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExtractStatusResponse(
            String status,
            String dataVersion,
            String regionCode,
            Integer queuePosition,
            String manifestUrl,
            String triggerUrl,
            String error
    ) {
    }
}
