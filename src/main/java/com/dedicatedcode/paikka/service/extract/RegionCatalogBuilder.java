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
import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.S2Geometry;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionInfo;
import com.dedicatedcode.paikka.service.extract.ExtractModels.StoredExtractCatalog;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.geometry.S2Polygon;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Builds {@code extract_catalog.json} from the {@code boundaries} RocksDB at import time.
 * <p>
 * Indexes only {@code admin_level=2} (ISO 3166-1 alpha-2 countries) and {@code admin_level=4}
 * (states/provinces) boundaries that have valid S2-convertible geometry, resolves level-4 to
 * level-2 parent containment by best area overlap, and marks countries with sufficient level-4
 * subdivisions as aggregate regions while keeping micro-states and undivided countries atomic.
 */
public final class RegionCatalogBuilder {

    public static final int SCHEMA_VERSION = 1;
    public static final double EARTH_RADIUS_KM = 6371.0088;
    private static final double MIN_PARENT_OVERLAP_RATIO = 0.80;
    private static final double MIN_PARENT_OVERLAP_MARGIN = 0.20;
    private static final double MIN_LEVEL4_AREA_KM2 = 10.0;

    private static final Logger logger = LoggerFactory.getLogger(RegionCatalogBuilder.class);
    private static final Pattern ISO_ALPHA2 = Pattern.compile("^[A-Z]{2}$");

    private RegionCatalogBuilder() {
    }

    public static StoredExtractCatalog writeCatalog(RocksDB boundariesDb,
                                                    Path dataDirectory,
                                                    PaikkaConfiguration.ExtractsConfiguration extractsConfig,
                                                    ObjectMapper objectMapper) throws IOException {
        return writeCatalog(
                boundariesDb,
                dataDirectory,
                extractsConfig.getMinSubdivisionAreaKm2(),
                extractsConfig.getMinSubdivisionCoverageRatio(),
                objectMapper
        );
    }

    public static StoredExtractCatalog writeCatalog(Path dataDirectory,
                                                    PaikkaConfiguration.ExtractsConfiguration extractsConfig,
                                                    ObjectMapper objectMapper) throws IOException, RocksDBException {
        Path boundariesPath = dataDirectory.resolve(DataStoreManager.BOUNDARIES_DIR);
        if (!Files.isDirectory(boundariesPath)) {
            throw new IOException("Boundaries directory not found: " + boundariesPath);
        }
        RocksDB.loadLibrary();
        try (Options options = new Options().setCreateIfMissing(false);
             RocksDB boundariesDb = RocksDB.openReadOnly(options, boundariesPath.toString())) {
            return writeCatalog(boundariesDb, dataDirectory, extractsConfig, objectMapper);
        }
    }

    public static StoredExtractCatalog writeCatalog(RocksDB boundariesDb,
                                                    Path dataDirectory,
                                                    double minSubdivisionAreaKm2,
                                                    double minSubdivisionCoverageRatio,
                                                    ObjectMapper objectMapper) throws IOException {
        StoredExtractCatalog catalog = buildCatalog(boundariesDb, minSubdivisionAreaKm2, minSubdivisionCoverageRatio);
        Path target = dataDirectory.resolve(DataStoreManager.EXTRACT_CATALOG_FILE_NAME);
        Path temp = dataDirectory.resolve(DataStoreManager.EXTRACT_CATALOG_FILE_NAME + "." + UUID.randomUUID() + ".tmp");
        try {
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), catalog);
            try {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            Files.deleteIfExists(temp);
            throw e;
        }
        logger.info("Wrote extract catalog ({} regions) to {}", catalog.regions().size(), target);
        return catalog;
    }

    public static StoredExtractCatalog buildCatalog(RocksDB boundariesDb,
                                                    double minSubdivisionAreaKm2,
                                                    double minSubdivisionCoverageRatio) {
        long start = System.currentTimeMillis();
        List<CountryCandidate> countries = new ArrayList<>();
        List<StateCandidate> states = new ArrayList<>();

        Boundary reusable = new Boundary();
        try (ReadOptions readOptions = new ReadOptions().setFillCache(false);
             RocksIterator iterator = boundariesDb.newIterator(readOptions)) {
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                byte[] value = iterator.value();
                if (value == null || value.length == 0) {
                    continue;
                }
                Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(value), reusable);
                int level = boundary.level();
                if (level != 2 && level != 4) {
                    continue;
                }
                long osmId = boundary.osmId();
                if (osmId <= 0L) {
                    continue;
                }

                String isoCode = null;
                if (level == 2) {
                    String rawCode = boundary.code();
                    if (rawCode == null || rawCode.isBlank()) {
                        continue;
                    }
                    isoCode = rawCode.trim().toUpperCase(Locale.ROOT);
                    if (!ISO_ALPHA2.matcher(isoCode).matches()) {
                        continue;
                    }
                }

                Geometry jtsGeom = decodeGeometry(boundary.geometry());
                if (jtsGeom == null || jtsGeom.isEmpty()) {
                    continue;
                }

                List<S2Polygon> s2Polygons = S2Geometry.toS2Polygons(jtsGeom);
                if (s2Polygons.isEmpty()) {
                    continue;
                }

                double areaKm2 = computeAreaKm2(s2Polygons);
                if (level == 4 && areaKm2 < MIN_LEVEL4_AREA_KM2) {
                    continue;
                }

                Geometry cleanGeom = normalizeGeometry(jtsGeom);
                if (cleanGeom == null || cleanGeom.isEmpty()) {
                    continue;
                }

                List<Double> bounds = resolveBounds(boundary, cleanGeom);
                String name = resolveName(boundary, isoCode, osmId);

                if (level == 2) {
                    PreparedGeometry prepared = PreparedGeometryFactory.prepare(cleanGeom);
                    countries.add(new CountryCandidate(osmId, name, isoCode, bounds, areaKm2, cleanGeom, prepared));
                } else {
                    states.add(new StateCandidate(osmId, name, bounds, areaKm2, cleanGeom, cleanGeom.getArea()));
                }
            }
        }

        countries.sort(Comparator.comparingDouble(CountryCandidate::areaKm2).reversed()
                .thenComparingLong(CountryCandidate::osmId));

        Map<Long, List<StateCandidate>> childrenByCountry = new HashMap<>();
        List<StateCandidate> orphanStates = new ArrayList<>();

        for (StateCandidate state : states) {
            CountryCandidate parent = findContainingCountry(state, countries);
            if (parent != null) {
                childrenByCountry.computeIfAbsent(parent.osmId(), ignored -> new ArrayList<>()).add(state);
            } else {
                orphanStates.add(state);
            }
        }

        List<RegionInfo> result = new ArrayList<>(countries.size() + states.size());
        int aggregateCount = 0;
        int atomicCount = 0;

        for (CountryCandidate country : countries) {
            List<StateCandidate> children = childrenByCountry.getOrDefault(country.osmId(), List.of());
            double childrenAreaKm2 = 0.0;
            for (StateCandidate child : children) {
                childrenAreaKm2 += child.areaKm2();
            }
            double coverageRatio = country.areaKm2() > 0.0 ? childrenAreaKm2 / country.areaKm2() : 0.0;
            boolean shouldSubdivide = children.size() >= 2
                    && country.areaKm2() >= minSubdivisionAreaKm2
                    && coverageRatio >= minSubdivisionCoverageRatio;

            if (shouldSubdivide) {
                List<StateCandidate> sortedChildren = new ArrayList<>(children);
                sortedChildren.sort(Comparator.comparing(StateCandidate::name, String.CASE_INSENSITIVE_ORDER)
                        .thenComparingLong(StateCandidate::osmId));

                List<Long> childIds = sortedChildren.stream().map(StateCandidate::osmId).toList();
                result.add(new RegionInfo(
                        country.osmId(),
                        country.name(),
                        2,
                        country.countryCode(),
                        null,
                        false,
                        childIds,
                        country.bounds(),
                        roundArea(country.areaKm2())
                ));
                aggregateCount++;

                for (StateCandidate child : sortedChildren) {
                    result.add(new RegionInfo(
                            child.osmId(),
                            child.name(),
                            4,
                            country.countryCode(),
                            country.osmId(),
                            true,
                            List.of(),
                            child.bounds(),
                            roundArea(child.areaKm2())
                    ));
                    atomicCount++;
                }
            } else {
                result.add(new RegionInfo(
                        country.osmId(),
                        country.name(),
                        2,
                        country.countryCode(),
                        null,
                        true,
                        List.of(),
                        country.bounds(),
                        roundArea(country.areaKm2())
                ));
                atomicCount++;
            }
        }

        // Only emit standalone level-4 regions when no level-2 country boundaries exist in the dataset
        // (e.g. a single-state PBF import). When countries are present, unmatched level-4 geometries
        // are clipped neighboring-country border fragments and must not pollute the catalog.
        if (countries.isEmpty()) {
            for (StateCandidate orphan : orphanStates) {
                result.add(new RegionInfo(
                        orphan.osmId(),
                        orphan.name(),
                        4,
                        null,
                        null,
                        true,
                        List.of(),
                        orphan.bounds(),
                        roundArea(orphan.areaKm2())
                ));
                atomicCount++;
            }
        }

        result.sort(Comparator
                .comparingInt(RegionInfo::adminLevel)
                .thenComparing(RegionInfo::countryCode, Comparator.nullsLast(String::compareTo))
                .thenComparing(RegionInfo::name, String.CASE_INSENSITIVE_ORDER)
                .thenComparingLong(RegionInfo::osmId));

        logger.info("Built extract catalog with {} regions ({} aggregate countries, {} atomic packs) in {} ms",
                result.size(), aggregateCount, atomicCount, System.currentTimeMillis() - start);

        return new StoredExtractCatalog(SCHEMA_VERSION, Instant.now().toString(), List.copyOf(result));
    }

    /**
     * Resolves the parent country for a level-4 state by maximum fractional area overlap.
     * Requires at least {@value #MIN_PARENT_OVERLAP_RATIO} of the state's geometry area to fall
     * inside the winning country so clipped cross-border fragments from partial PBF extracts are
     * never attached to a neighboring country.
     */
    private static CountryCandidate findContainingCountry(StateCandidate state, List<CountryCandidate> countries) {
        if (state.jtsArea() <= 0.0 || countries.isEmpty()) {
            return null;
        }
        Envelope stateEnv = state.geometry().getEnvelopeInternal();
        CountryCandidate bestCountry = null;
        double bestOverlap = 0.0;
        double secondBestOverlap = 0.0;

        for (CountryCandidate country : countries) {
            if (!country.geometry().getEnvelopeInternal().intersects(stateEnv)) {
                continue;
            }
            if (!country.preparedGeometry().intersects(state.geometry())) {
                continue;
            }
            double overlap;
            if (country.preparedGeometry().covers(state.geometry())) {
                overlap = 1.0;
            } else {
                double intersectionArea = safeIntersectionArea(state.geometry(), country.geometry());
                overlap = intersectionArea / state.jtsArea();
            }
            if (overlap > bestOverlap) {
                secondBestOverlap = bestOverlap;
                bestOverlap = overlap;
                bestCountry = country;
            } else if (overlap > secondBestOverlap) {
                secondBestOverlap = overlap;
            }
        }

        if (bestOverlap < MIN_PARENT_OVERLAP_RATIO) {
            return null;
        }
        if ((bestOverlap - secondBestOverlap) < MIN_PARENT_OVERLAP_MARGIN) {
            return null;
        }
        return bestCountry;
    }

    private static double safeIntersectionArea(Geometry a, Geometry b) {
        try {
            return a.intersection(b).getArea();
        } catch (RuntimeException first) {
            try {
                return a.buffer(0).intersection(b.buffer(0)).getArea();
            } catch (RuntimeException second) {
                return 0.0;
            }
        }
    }

    private static Geometry normalizeGeometry(Geometry geometry) {
        if (geometry == null || geometry.isEmpty()) {
            return null;
        }
        if (geometry.isValid()) {
            return geometry;
        }
        try {
            Geometry fixed = geometry.buffer(0);
            return fixed != null && !fixed.isEmpty() ? fixed : geometry;
        } catch (RuntimeException e) {
            return geometry;
        }
    }

    private static Geometry decodeGeometry(com.dedicatedcode.paikka.flatbuffers.Geometry fbGeom) {
        if (fbGeom == null || fbGeom.dataLength() == 0) {
            return null;
        }
        byte[] bytes = new byte[fbGeom.dataLength()];
        ByteBuffer buffer = fbGeom.dataAsByteBuffer();
        if (buffer != null) {
            buffer.get(bytes);
        } else {
            for (int i = 0; i < bytes.length; i++) {
                bytes[i] = (byte) fbGeom.data(i);
            }
        }
        try {
            return GeometryCodec.decode((byte) fbGeom.format(), bytes);
        } catch (Exception e) {
            return null;
        }
    }

    private static double computeAreaKm2(List<S2Polygon> polygons) {
        double steradians = 0.0;
        for (S2Polygon polygon : polygons) {
            steradians += polygon.getArea();
        }
        return steradians * EARTH_RADIUS_KM * EARTH_RADIUS_KM;
    }

    private static double roundArea(double areaKm2) {
        return Math.round(areaKm2 * 100.0) / 100.0;
    }

    private static List<Double> resolveBounds(Boundary boundary, Geometry jtsGeom) {
        double minX = boundary.minX();
        double minY = boundary.minY();
        double maxX = boundary.maxX();
        double maxY = boundary.maxY();
        boolean valid = !(minX == 0.0 && minY == 0.0 && maxX == 0.0 && maxY == 0.0)
                && maxX >= minX && maxY >= minY;
        if (valid) {
            return List.of(minX, minY, maxX, maxY);
        }
        Envelope env = jtsGeom.getEnvelopeInternal();
        if (env != null && !env.isNull()) {
            return List.of(env.getMinX(), env.getMinY(), env.getMaxX(), env.getMaxY());
        }
        return List.of();
    }

    private static String resolveName(Boundary boundary, String isoCode, long osmId) {
        String raw = boundary.name();
        if (raw != null && !raw.isBlank()) {
            return raw.trim();
        }
        return isoCode != null ? isoCode : String.valueOf(osmId);
    }

    private record CountryCandidate(
            long osmId,
            String name,
            String countryCode,
            List<Double> bounds,
            double areaKm2,
            Geometry geometry,
            PreparedGeometry preparedGeometry
    ) {
    }

    private record StateCandidate(
            long osmId,
            String name,
            List<Double> bounds,
            double areaKm2,
            Geometry geometry,
            double jtsArea
    ) {
    }
}
