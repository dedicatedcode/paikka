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

    private final RocksDB boundariesDb;
    private final RocksDB gridIndexDb;
    private final S2Helper s2Helper;
    private final Cache<Long, CachedBoundary> globalCache;

    private long lastS2CellId = -1;
    private long lastEpochSecond = Long.MIN_VALUE;
    private List<SimpleHierarchyItem> lastHierarchy;
    private boolean lastCellFullyContained = false;

    public HierarchyCache(RocksDB boundariesDb, RocksDB gridIndexDb, S2Helper s2Helper, Cache<Long, CachedBoundary> globalCache) {
        this.boundariesDb = boundariesDb;
        this.gridIndexDb = gridIndexDb;
        this.s2Helper = s2Helper;
        this.globalCache = globalCache;
    }

    public List<SimpleHierarchyItem> resolve(Double lon, Double lat) {
        return resolve((double) lon, (double) lat, System.currentTimeMillis() / 1000L);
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
                    if (version != null && version.contains(lon, lat)) {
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

    private CachedBoundary fetchFromDb(long id) {
        try {
            byte[] data = boundariesDb.get(s2Helper.longToByteArray(id));
            if (data == null) return null;
            Boundary b = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));

            List<CachedBoundaryVersion> versions = new ArrayList<>();
            versions.add(fromBoundary(b, id));
            BoundaryVersion reusable = new BoundaryVersion();
            for (int i = 0; i < b.historyLength(); i++) {
                b.history(reusable, i);
                versions.add(fromBoundaryVersion(reusable, id));
            }
            return new CachedBoundary(versions);
        } catch (Exception e) {
            log.warn("Failed to load boundary {}: {}", id, e.getMessage());
            return null;
        }
    }

    private CachedBoundaryVersion fromBoundary(Boundary b, long id) {
        return new CachedBoundaryVersion(b.level(), b.name(), b.code(), id,
                b.validFrom(), b.validTo(), b.minX(), b.maxX(), b.minY(), b.maxY(),
                b.mirMinX(), b.mirMaxX(), b.mirMinY(), b.mirMaxY(), b.geometry());
    }

    private CachedBoundaryVersion fromBoundaryVersion(BoundaryVersion b, long id) {
        return new CachedBoundaryVersion(b.level(), b.name(), b.code(), id,
                b.validFrom(), b.validTo(), b.minX(), b.maxX(), b.minY(), b.maxY(),
                b.mirMinX(), b.mirMaxX(), b.mirMinY(), b.mirMaxY(), b.geometry());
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

    public record CachedBoundary(List<CachedBoundaryVersion> versions) {
        public CachedBoundaryVersion activeAt(long epochSeconds) {
            CachedBoundaryVersion selected = null;
            for (CachedBoundaryVersion version : versions) {
                if (version.validFrom <= epochSeconds
                        && (version.validTo == 0 || epochSeconds < version.validTo)) {
                    if (selected == null || version.validFrom >= selected.validFrom) {
                        selected = version;
                    }
                }
            }
            return selected;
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
        private final List<S2Polygon> s2Polygons;

        private CachedBoundaryVersion(int level, String name, String code, long osmId,
                                      long validFrom, long validTo,
                                      double minX, double maxX, double minY, double maxY,
                                      double mirMinX, double mirMaxX, double mirMinY, double mirMaxY,
                                      Geometry geometry) {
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
            this.s2Polygons = decodePolygons(geometry);
        }

        private int level() { return level; }

        private boolean contains(double lon, double lat) {
            if (mir != null && mir.contains(lon, lat)) return true;
            if (!antimeridianCrossing && !mbr.contains(lon, lat)) return false;
            S2Point point = S2LatLng.fromDegrees(lat, lon).toPoint();
            for (S2Polygon sp : s2Polygons) {
                if (sp.contains(point)) return true;
            }
            return false;
        }

        private static List<S2Polygon> decodePolygons(Geometry geometry) {
            if (geometry == null || geometry.dataLength() == 0) return List.of();
            byte[] bytes = new byte[geometry.dataLength()];
            ByteBuffer buffer = geometry.dataAsByteBuffer();
            if (buffer != null) {
                buffer.get(bytes);
            } else {
                for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) geometry.data(i);
            }
            org.locationtech.jts.geom.Geometry jts = GeometryCodec.decode((byte) geometry.format(), bytes);
            if (jts == null) return List.of();
            return S2Geometry.toS2Polygons(jts);
        }
    }

    public record SimpleHierarchyItem(int level, String type, String name, long osmId, String code) {}
}
