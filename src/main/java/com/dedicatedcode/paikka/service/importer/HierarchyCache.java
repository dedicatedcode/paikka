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
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.importer;

import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.BoundaryVersion;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.S2Geometry;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2Point;
import com.google.common.geometry.S2Polygon;
import org.locationtech.jts.geom.Envelope;
import org.rocksdb.RocksDB;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class HierarchyCache {
    private static final Logger log = LoggerFactory.getLogger(HierarchyCache.class);

    /**
     * Identifies one historical boundary version. Used to cache the (expensive) S2 polygon
     * conversion independently from the raw boundary data.
     */
    public record BoundaryVersionKey(long osmId, long validFrom) {
    }

    private final RocksDB boundariesDb;
    private final RocksDB gridIndexDb;
    private final S2Helper s2Helper;
    private final Cache<Long, CachedBoundary> globalCache;
    private final Cache<BoundaryVersionKey, List<S2Polygon>> decodedCache;

    private long lastS2CellId = -1;
    private long lastEpochSecond = Long.MIN_VALUE;
    private List<SimpleHierarchyItem> lastHierarchy;
    private boolean lastCellFullyContained = false;

    public HierarchyCache(RocksDB boundariesDb, RocksDB gridIndexDb, S2Helper s2Helper, Cache<Long, CachedBoundary> globalCache) {
        this(boundariesDb, gridIndexDb, s2Helper, globalCache,
                Caffeine.newBuilder().maximumSize(10_000).build());
    }

    public HierarchyCache(RocksDB boundariesDb,
                          RocksDB gridIndexDb,
                          S2Helper s2Helper,
                          Cache<Long, CachedBoundary> globalCache,
                          Cache<BoundaryVersionKey, List<S2Polygon>> decodedCache) {
        this.boundariesDb = boundariesDb;
        this.gridIndexDb = gridIndexDb;
        this.s2Helper = s2Helper;
        this.globalCache = globalCache;
        this.decodedCache = decodedCache;
    }

    /**
     * Cache of raw boundary timelines. There are tens of thousands of administrative boundaries,
     * so a small cache thrashes and forces repeated FlatBuffer parsing. The raw data is compact;
     * the decoded S2 polygons live in a separate, bounded cache.
     */
    public static Cache<Long, CachedBoundary> newBoundaryCache(long maximumSize) {
        return Caffeine.newBuilder().maximumSize(maximumSize).build();
    }

    /**
     * Cache of decoded S2 polygons, weighted by vertex count so large countries cannot blow up
     * the heap while small municipalities stay cheap. S2 polygons are far more compact than JTS
     * prepared geometries, which matters because this cache is shared by every POI worker.
     */
    public static Cache<BoundaryVersionKey, List<S2Polygon>> newDecodedCache(long maximumVertices) {
        return Caffeine.newBuilder()
                .maximumWeight(maximumVertices)
                .weigher((BoundaryVersionKey key, List<S2Polygon> polygons) -> {
                    int weight = 1;
                    for (S2Polygon polygon : polygons) {
                        weight += Math.max(1, polygon.getNumVertices());
                    }
                    return weight;
                })
                .build();
    }

    public List<SimpleHierarchyItem> resolve(Double lon, Double lat) {
        return resolve(lon, lat, System.currentTimeMillis() / 1000L);
    }

    public List<SimpleHierarchyItem> resolve(double lon, double lat, long epochSeconds) {
        long currentS2Cell = s2Helper.getS2CellId(lon, lat, S2Helper.GRID_LEVEL);
        if (currentS2Cell == lastS2CellId && epochSeconds == lastEpochSecond
                && lastHierarchy != null && lastCellFullyContained) {
            return lastHierarchy;
        }

        lastHierarchy = refresh(lon, lat, currentS2Cell, epochSeconds);
        lastS2CellId = currentS2Cell;
        lastEpochSecond = epochSeconds;
        return lastHierarchy;
    }

    private List<SimpleHierarchyItem> refresh(double lon, double lat, long cellId, long epochSeconds) {
        long[] candidates = fetchGridCandidates(cellId);
        List<CachedBoundaryVersion> lastActiveBoundaries = new ArrayList<>();

        Envelope cellEnvelope = s2Helper.getCellEnvelope(cellId);
        boolean allLayersContainCell = true;

        if (candidates != null) {
            for (long id : candidates) {
                CachedBoundary cb = globalCache.get(id, this::fetchFromDb);

                if (cb != null) {
                    CachedBoundaryVersion version = cb.activeAt(epochSeconds);
                    if (version != null && contains(version, lon, lat)) {
                        lastActiveBoundaries.add(version);

                        if (version.antimeridianCrossing || version.mir == null
                                || !version.mir.contains(cellEnvelope)) {
                            allLayersContainCell = false;
                        }
                    } else {
                        allLayersContainCell = false;
                    }
                } else {
                    allLayersContainCell = false;
                }
            }
        }

        this.lastCellFullyContained = !lastActiveBoundaries.isEmpty() && allLayersContainCell;

        return lastActiveBoundaries.stream()
                .sorted(Comparator.comparingInt(CachedBoundaryVersion::level))
                .map(v -> new SimpleHierarchyItem(v.level, "administrative", v.name, v.osmId, v.code))
                .toList();
    }

    private boolean contains(CachedBoundaryVersion version, double lon, double lat) {
        if (version.mir != null && version.mir.contains(lon, lat)) return true;
        if (!version.antimeridianCrossing && !version.mbr.contains(lon, lat)) return false;
        List<S2Polygon> polygons = decodedCache.get(
                new BoundaryVersionKey(version.osmId, version.validFrom),
                key -> decodePolygons(version.geometryFormat, version.geometryData));
        S2Point point = S2LatLng.fromDegrees(lat, lon).toPoint();
        for (S2Polygon polygon : polygons) {
            if (polygon.contains(point)) return true;
        }
        return false;
    }

    private CachedBoundary fetchFromDb(long id) {
        try {
            byte[] data = boundariesDb.get(s2Helper.longToByteArray(id));
            if (data == null) return null;
            Boundary b = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));

            List<CachedBoundaryVersion> versions = new ArrayList<>(1 + b.historyLength());
            versions.add(fromBoundary(b, id));
            BoundaryVersion reusable = new BoundaryVersion();
            for (int i = 0; i < b.historyLength(); i++) {
                b.history(reusable, i);
                versions.add(fromBoundaryVersion(reusable, id));
            }
            // The stored timeline is [latest, oldest, ...]. Sort so activeAt can binary search.
            versions.sort(Comparator.comparingLong(v -> v.validFrom));
            return new CachedBoundary(versions);
        } catch (Exception e) {
            log.warn("Failed to load boundary {}: {}", id, e.getMessage());
            return null;
        }
    }

    private CachedBoundaryVersion fromBoundary(Boundary b, long id) {
        return new CachedBoundaryVersion(b.level(), b.name(), b.code(), id,
                b.validFrom(), b.validTo(), b.minX(), b.maxX(), b.minY(), b.maxY(),
                b.mirMinX(), b.mirMaxX(), b.mirMinY(), b.mirMaxY(), copyGeometry(b.geometry()));
    }

    private CachedBoundaryVersion fromBoundaryVersion(BoundaryVersion b, long id) {
        return new CachedBoundaryVersion(b.level(), b.name(), b.code(), id,
                b.validFrom(), b.validTo(), b.minX(), b.maxX(), b.minY(), b.maxY(),
                b.mirMinX(), b.mirMaxX(), b.mirMinY(), b.mirMaxY(), copyGeometry(b.geometry()));
    }

    private static EncodedGeometry copyGeometry(Geometry geometry) {
        if (geometry == null || geometry.dataLength() == 0) {
            return new EncodedGeometry((byte) 0, new byte[0]);
        }
        byte[] bytes = new byte[geometry.dataLength()];
        ByteBuffer buffer = geometry.dataAsByteBuffer();
        if (buffer != null) {
            buffer.get(bytes);
        } else {
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) geometry.data(i);
        }
        return new EncodedGeometry((byte) geometry.format(), bytes);
    }

    private static List<S2Polygon> decodePolygons(byte format, byte[] data) {
        if (data == null || data.length == 0) return List.of();
        org.locationtech.jts.geom.Geometry jts = GeometryCodec.decode(format, data);
        if (jts == null || jts.isEmpty()) return List.of();
        return S2Geometry.toS2Polygons(jts);
    }

    private long[] fetchGridCandidates(long cellId) {
        try {
            byte[] data = gridIndexDb.get(s2Helper.longToByteArray(cellId));
            return (data == null) ? null : s2Helper.byteArrayToLongArray(data);
        } catch (Exception e) {
            log.warn("Failed to fetch grid candidates for cell {}: {}", cellId, e.getMessage());
            return null;
        }
    }

    private record EncodedGeometry(byte format, byte[] data) {
    }

    public record CachedBoundary(List<CachedBoundaryVersion> versions, boolean staticGeometry) {
        public CachedBoundary(List<CachedBoundaryVersion> versions) {
            this(versions, !versions.isEmpty() && versions.getLast().level() <= 6);
        }

        public CachedBoundaryVersion activeAt(long epochSeconds) {
            if (versions.isEmpty()) {
                return null;
            }
            // Countries, states and counties are stable at the scale of a hierarchy lookup.
            // Using their latest geometry avoids rebuilding S2 indexes for thousands of
            // near-identical historical versions, which dominated the POI phase. Municipality
            // and district geometry keeps full per-version history.
            if (staticGeometry) {
                return versions.getLast();
            }
            int low = 0;
            int high = versions.size() - 1;
            int candidate = -1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                if (versions.get(mid).validFrom <= epochSeconds) {
                    candidate = mid;
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }
            if (candidate < 0) {
                // The query precedes our retained history (OSM boundary history starts later than
                // POI history). Use the earliest known state rather than dropping the boundary,
                // otherwise early historical POIs get an empty hierarchy.
                candidate = 0;
            }
            CachedBoundaryVersion version = versions.get(candidate);
            if (version.validTo != 0 && epochSeconds >= version.validTo) return null;
            return version;
        }
    }

    public static final class CachedBoundaryVersion {
        private final int level;
        private final String name;
        private final String code;
        private final long osmId;
        private final long validFrom;
        private final long validTo;
        private final Envelope mir;
        private final Envelope mbr;
        private final boolean antimeridianCrossing;
        private final byte geometryFormat;
        private final byte[] geometryData;

        private CachedBoundaryVersion(int level, String name, String code, long osmId,
                                      long validFrom, long validTo,
                                      double minX, double maxX, double minY, double maxY,
                                      double mirMinX, double mirMaxX, double mirMinY, double mirMaxY,
                                      EncodedGeometry geometry) {
            this.level = level;
            this.name = name;
            this.code = code;
            this.osmId = osmId;
            this.validFrom = validFrom;
            this.validTo = validTo;
            this.mbr = new Envelope(minX, maxX, minY, maxY);
            this.antimeridianCrossing = mbr.getWidth() > 180;
            this.mir = (!antimeridianCrossing && mirMinX != 0)
                    ? new Envelope(mirMinX, mirMaxX, mirMinY, mirMaxY) : null;
            this.geometryFormat = geometry.format();
            this.geometryData = geometry.data();
        }

        private int level() { return level; }
    }

    public record SimpleHierarchyItem(int level, String type, String name, long osmId, String code) {}
}
