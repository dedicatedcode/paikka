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

import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CountryInfo;
import jakarta.annotation.PostConstruct;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Discovers all extractable ISO 3166-1 alpha-2 countries from the loaded boundaries RocksDB.
 */
@Service
@ConditionalOnProperty(name = "paikka.extracts.enabled", havingValue = "true")
@ConditionalOnExpression("'${paikka.import-mode:false}' != 'true'")
public class CountryCatalogService {

    private static final Logger logger = LoggerFactory.getLogger(CountryCatalogService.class);
    private static final Pattern ISO_ALPHA2 = Pattern.compile("^[A-Z]{2}$");

    private final DataStoreManager dataStoreManager;
    private volatile Map<String, CountryInfo> countriesByCode = Collections.emptyMap();

    public CountryCatalogService(DataStoreManager dataStoreManager) {
        this.dataStoreManager = dataStoreManager;
        this.dataStoreManager.addReloadListener(this::refresh);
    }

    @PostConstruct
    public void init() {
        refresh();
    }

    public void refresh() {
        long start = System.currentTimeMillis();
        Map<String, MutableCountry> discovered = new TreeMap<>();

        dataStoreManager.withReadLock(snapshot -> {
            if (!snapshot.hasBoundariesDb()) {
                return null;
            }
            Boundary reusable = new Boundary();
            try (ReadOptions readOptions = new ReadOptions().setFillCache(false)) {
                for (DataStoreManager.DatasetHandle dataset : snapshot.datasets()) {
                    if (dataset.boundariesDb() == null) {
                        continue;
                    }
                    try (RocksIterator iterator = dataset.boundariesDb().newIterator(readOptions)) {
                        for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                            if (dataStoreManager.isReloadRequested()) {
                                return null;
                            }
                            byte[] value = iterator.value();
                            if (value == null || value.length == 0) {
                                continue;
                            }
                            Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(value), reusable);
                            if (boundary.level() != 2) {
                                continue;
                            }
                            String rawCode = boundary.code();
                            if (rawCode == null || rawCode.isBlank()) {
                                continue;
                            }
                            String code = rawCode.trim().toUpperCase(Locale.ROOT);
                            if (!ISO_ALPHA2.matcher(code).matches()) {
                                continue;
                            }
                            String name = boundary.name() != null && !boundary.name().isBlank()
                                    ? boundary.name()
                                    : code;
                            MutableCountry entry = discovered.computeIfAbsent(code, c -> new MutableCountry(c, name));
                            entry.addRelation(boundary.osmId(), name,
                                    boundary.minX(), boundary.minY(), boundary.maxX(), boundary.maxY());
                        }
                    }
                }
            }
            return null;
        });

        Map<String, CountryInfo> frozen = new LinkedHashMap<>(discovered.size());
        for (MutableCountry entry : discovered.values()) {
            frozen.put(entry.code, entry.toCountryInfo());
        }
        this.countriesByCode = Collections.unmodifiableMap(frozen);
        logger.info("Indexed {} extractable countries in {} ms", frozen.size(), System.currentTimeMillis() - start);
    }

    public List<CountryInfo> listCountries() {
        return List.copyOf(countriesByCode.values());
    }

    public Optional<CountryInfo> findCountry(String rawCode) {
        if (rawCode == null || rawCode.isBlank()) {
            return Optional.empty();
        }
        String code = rawCode.trim().toUpperCase(Locale.ROOT);
        if (!ISO_ALPHA2.matcher(code).matches()) {
            return Optional.empty();
        }
        return Optional.ofNullable(countriesByCode.get(code));
    }

    private static final class MutableCountry {
        private final String code;
        private String name;
        private double largestSpan = -1.0;
        private final List<Long> osmIds = new ArrayList<>();
        private double minX = Double.POSITIVE_INFINITY;
        private double minY = Double.POSITIVE_INFINITY;
        private double maxX = Double.NEGATIVE_INFINITY;
        private double maxY = Double.NEGATIVE_INFINITY;

        private MutableCountry(String code, String name) {
            this.code = code;
            this.name = name;
        }

        private void addRelation(long osmId, String relationName,
                                 double rMinX, double rMinY, double rMaxX, double rMaxY) {
            if (!osmIds.contains(osmId)) {
                osmIds.add(osmId);
            }
            boolean validBounds = !(rMinX == 0.0 && rMinY == 0.0 && rMaxX == 0.0 && rMaxY == 0.0)
                    && rMaxX >= rMinX && rMaxY >= rMinY;
            if (validBounds) {
                double span = (rMaxX - rMinX) * (rMaxY - rMinY);
                if (span > largestSpan && relationName != null && !relationName.isBlank()) {
                    largestSpan = span;
                    this.name = relationName;
                }
                minX = Math.min(minX, rMinX);
                minY = Math.min(minY, rMinY);
                maxX = Math.max(maxX, rMaxX);
                maxY = Math.max(maxY, rMaxY);
            }
        }

        private CountryInfo toCountryInfo() {
            List<Double> bounds = Double.isFinite(minX)
                    ? List.of(minX, minY, maxX, maxY)
                    : List.of();
            return new CountryInfo(code, name, List.copyOf(osmIds), bounds);
        }
    }
}
