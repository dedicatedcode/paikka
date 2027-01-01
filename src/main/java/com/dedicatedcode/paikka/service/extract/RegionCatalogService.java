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

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ChildRegionRef;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionInfo;
import com.dedicatedcode.paikka.service.extract.ExtractModels.StoredExtractCatalog;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Serves the precomputed regional extract catalog from {@code <dataDir>/extract_catalog.json}.
 * Never scans RocksDB at runtime so startup and {@code /admin/refresh-db} stay instant.
 */
@Service
@ConditionalOnProperty(name = "paikka.extracts.enabled", havingValue = "true")
@ConditionalOnExpression("'${paikka.import-mode:false}' != 'true'")
public class RegionCatalogService {

    private static final Logger logger = LoggerFactory.getLogger(RegionCatalogService.class);
    private static final Pattern ISO_ALPHA2 = Pattern.compile("^[A-Z]{2}$");

    private final PaikkaConfiguration config;
    private final ObjectMapper objectMapper;

    private volatile Map<Long, RegionInfo> regionsByOsmId = Collections.emptyMap();
    private volatile Map<String, RegionInfo> countriesByCode = Collections.emptyMap();
    private volatile String generatedAt;
    private volatile boolean catalogLoaded = false;

    public RegionCatalogService(PaikkaConfiguration config,
                                DataStoreManager dataStoreManager,
                                ObjectMapper objectMapper) {
        this.config = config;
        this.objectMapper = objectMapper;
        dataStoreManager.addReloadListener(this::refresh);
    }

    @PostConstruct
    public void init() {
        refresh();
    }

    public void refresh() {
        Path catalogPath = Paths.get(config.getDataDir()).resolve(DataStoreManager.EXTRACT_CATALOG_FILE_NAME);
        if (!Files.isRegularFile(catalogPath)) {
            logger.warn("Extract catalog file not found at {}; extract endpoints will return 503 until generated during import",
                    catalogPath);
            this.regionsByOsmId = Collections.emptyMap();
            this.countriesByCode = Collections.emptyMap();
            this.generatedAt = null;
            this.catalogLoaded = false;
            return;
        }

        long start = System.currentTimeMillis();
        try (InputStream in = Files.newInputStream(catalogPath)) {
            StoredExtractCatalog stored = objectMapper.readValue(in, StoredExtractCatalog.class);
            Map<Long, RegionInfo> indexed = new LinkedHashMap<>();
            Map<String, RegionInfo> byCode = new LinkedHashMap<>();
            if (stored.regions() != null) {
                for (RegionInfo region : stored.regions()) {
                    if (region != null && region.osmId() > 0L) {
                        indexed.put(region.osmId(), region);
                        if (region.adminLevel() == 2 && region.countryCode() != null && !region.countryCode().isBlank()) {
                            String code = region.countryCode().trim().toUpperCase(Locale.ROOT);
                            if (ISO_ALPHA2.matcher(code).matches()) {
                                RegionInfo existing = byCode.get(code);
                                if (existing == null || region.areaKm2() > existing.areaKm2()) {
                                    byCode.put(code, region);
                                }
                            }
                        }
                    }
                }
            }
            this.regionsByOsmId = Collections.unmodifiableMap(indexed);
            this.countriesByCode = Collections.unmodifiableMap(byCode);
            this.generatedAt = stored.generatedAt();
            this.catalogLoaded = true;
            logger.info("Loaded extract catalog ({} regions) from {} in {} ms",
                    indexed.size(), catalogPath, System.currentTimeMillis() - start);
        } catch (IOException e) {
            logger.error("Failed to load extract catalog from {}: {}", catalogPath, e.getMessage());
            this.regionsByOsmId = Collections.emptyMap();
            this.countriesByCode = Collections.emptyMap();
            this.generatedAt = null;
            this.catalogLoaded = false;
        }
    }

    public boolean isCatalogLoaded() {
        return catalogLoaded;
    }

    public List<RegionInfo> listRegions() {
        return List.copyOf(regionsByOsmId.values());
    }

    public Optional<RegionInfo> findRegion(long osmId) {
        if (osmId <= 0L) {
            return Optional.empty();
        }
        return Optional.ofNullable(regionsByOsmId.get(osmId));
    }

    /**
     * Resolves a region by either its numeric OSM relation ID or a case-insensitive
     * ISO 3166-1 alpha-2 country code (e.g. {@code "DE"} or {@code "de"}).
     */
    public Optional<RegionInfo> findRegion(String rawRegionId) {
        if (rawRegionId == null || rawRegionId.isBlank()) {
            return Optional.empty();
        }
        String trimmed = rawRegionId.trim();
        String upper = trimmed.toUpperCase(Locale.ROOT);
        if (ISO_ALPHA2.matcher(upper).matches()) {
            return Optional.ofNullable(countriesByCode.get(upper));
        }
        try {
            long osmId = Long.parseLong(trimmed);
            return findRegion(osmId);
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    public ExtractManifest buildAggregateManifest(String dataVersion, RegionInfo region, boolean historyEnabled) {
        List<ChildRegionRef> children = new ArrayList<>();
        if (region.childOsmIds() != null) {
            for (Long childId : region.childOsmIds()) {
                RegionInfo child = regionsByOsmId.get(childId);
                if (child == null) {
                    continue;
                }
                children.add(new ChildRegionRef(
                        child.osmId(),
                        child.name(),
                        child.adminLevel(),
                        child.countryCode(),
                        child.bounds(),
                        child.areaKm2(),
                        String.format("/api/v1/extracts/%s/%d/manifest.json", dataVersion, child.osmId()),
                        String.format("/api/v1/extracts/%s/%d", dataVersion, child.osmId())
                ));
            }
        }
        return new ExtractManifest(
                dataVersion,
                region.osmId(),
                region.name(),
                region.adminLevel(),
                region.countryCode(),
                true,
                null,
                null,
                null,
                historyEnabled,
                generatedAt,
                region.bounds(),
                null,
                List.copyOf(children)
        );
    }
}
