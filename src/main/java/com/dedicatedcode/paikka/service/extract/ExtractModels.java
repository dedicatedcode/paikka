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

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RegionInfo(
            long osmId,
            String name,
            int adminLevel,
            String countryCode,
            Long parentOsmId,
            boolean atomic,
            List<Long> childOsmIds,
            List<Double> bounds,
            double areaKm2
    ) {
        public RegionSummary toSummary() {
            return new RegionSummary(
                    osmId,
                    name,
                    adminLevel,
                    countryCode,
                    parentOsmId,
                    atomic,
                    childOsmIds == null || childOsmIds.isEmpty() ? null : childOsmIds,
                    bounds,
                    areaKm2
            );
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record StoredExtractCatalog(
            int schemaVersion,
            String generatedAt,
            List<RegionInfo> regions
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RegionSummary(
            long osmId,
            String name,
            int adminLevel,
            String countryCode,
            Long parentOsmId,
            boolean atomic,
            List<Long> childOsmIds,
            List<Double> bounds,
            double areaKm2
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExtractCatalog(
            String dataVersion,
            boolean historyEnabled,
            int chunkSizeBytes,
            List<RegionSummary> regions
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record CachedExtractSummary(
            long osmId,
            String name,
            int adminLevel,
            String countryCode,
            Long parentOsmId,
            long totalBytes,
            int partCount,
            boolean historyEnabled,
            String createdAt,
            List<Double> bounds,
            String manifestUrl
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record CachedExtractList(
            String dataVersion,
            List<CachedExtractSummary> extracts
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ChildRegionRef(
            long osmId,
            String name,
            int adminLevel,
            String countryCode,
            List<Double> bounds,
            double areaKm2,
            String manifestUrl,
            String triggerUrl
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
            long osmId,
            String regionName,
            int adminLevel,
            String countryCode,
            boolean aggregate,
            Long totalBytes,
            String sha256,
            Integer chunkSizeBytes,
            boolean historyEnabled,
            String createdAt,
            List<Double> bounds,
            List<ExtractPart> parts,
            List<ChildRegionRef> children
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExtractStatusResponse(
            String status,
            String dataVersion,
            long osmId,
            Integer queuePosition,
            String manifestUrl,
            String triggerUrl,
            String error
    ) {
    }
}
