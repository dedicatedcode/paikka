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
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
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
 * level-2 parent containment spatially, and marks countries with sufficient level-4 subdivisions
 * as aggregate regions while keeping micro-states and undivided countries atomic.
 */
public final class RegionCatalogBuilder {

    public static final int SCHEMA_VERSION = 1;
    public static final double EARTH_RADIUS_KM = 6371.0088;

    private static final Logger logger = LoggerFactory.getLogger(RegionCatalogBuilder.class);
    private static final Pattern ISO_ALPHA2 = Pattern.compile("^[A-Z]{2}$");
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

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
                List<Double> bounds = resolveBounds(boundary, jtsGeom);
                String name = resolveName(boundary, isoCode, osmId);

                if (level == 2) {
                    PreparedGeometry prepared = PreparedGeometryFactory.prepare(jtsGeom);
                    countries.add(new CountryCandidate(osmId, name, isoCode, bounds, areaKm2, prepared));
                } else {
                    Point interior = resolveInteriorPoint(jtsGeom, bounds);
                    states.add(new StateCandidate(osmId, name, bounds, areaKm2, interior));
                }
            }
        }

        // Prefer larger countries first if two level-2 boundaries ever overlap on an interior point
        countries.sort(Comparator.comparingDouble(CountryCandidate::areaKm2).reversed()
                .thenComparingLong(CountryCandidate::osmId));

        Map<Long, List<StateCandidate>> childrenByCountry = new HashMap<>();
        List<StateCandidate> orphanStates = new ArrayList<>();

        for (StateCandidate state : states) {
            CountryCandidate parent = findContainingCountry(state.interiorPoint(), countries);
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

        // Keep standalone level-4 boundaries from partial regional imports where no level-2 country was present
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

        result.sort(Comparator
                .comparingInt(RegionInfo::adminLevel)
                .thenComparing(RegionInfo::countryCode, Comparator.nullsLast(String::compareTo))
                .thenComparing(RegionInfo::name, String.CASE_INSENSITIVE_ORDER)
                .thenComparingLong(RegionInfo::osmId));

        logger.info("Built extract catalog with {} regions ({} aggregate countries, {} atomic packs) in {} ms",
                result.size(), aggregateCount, atomicCount, System.currentTimeMillis() - start);

        return new StoredExtractCatalog(SCHEMA_VERSION, Instant.now().toString(), List.copyOf(result));
    }

    private static CountryCandidate findContainingCountry(Point point, List<CountryCandidate> countries) {
        if (point == null || point.isEmpty()) {
            return null;
        }
        double x = point.getX();
        double y = point.getY();
        for (CountryCandidate country : countries) {
            List<Double> b = country.bounds();
            if (b.size() == 4 && (x < b.get(0) || x > b.get(2) || y < b.get(1) || y > b.get(3))) {
                continue;
            }
            if (country.preparedGeometry().covers(point)) {
                return country;
            }
        }
        return null;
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

    private static Point resolveInteriorPoint(Geometry geometry, List<Double> bounds) {
        try {
            Point p = geometry.getInteriorPoint();
            if (p != null && !p.isEmpty()) {
                return p;
            }
        } catch (Exception ignored) {
        }
        try {
            Point c = geometry.getCentroid();
            if (c != null && !c.isEmpty()) {
                return c;
            }
        } catch (Exception ignored) {
        }
        if (bounds.size() == 4) {
            return GEOMETRY_FACTORY.createPoint(new Coordinate(
                    (bounds.get(0) + bounds.get(2)) / 2.0,
                    (bounds.get(1) + bounds.get(3)) / 2.0
            ));
        }
        return null;
    }

    private record CountryCandidate(
            long osmId,
            String name,
            String countryCode,
            List<Double> bounds,
            double areaKm2,
            PreparedGeometry preparedGeometry
    ) {
    }

    private record StateCandidate(
            long osmId,
            String name,
            List<Double> bounds,
            double areaKm2,
            Point interiorPoint
    ) {
    }
}
