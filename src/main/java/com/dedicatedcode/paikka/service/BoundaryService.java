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
 * You should have received a copy of the GNU Affero General Public License
 * along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.dto.GeoJsonGeometry;
import com.dedicatedcode.paikka.exception.POINotFoundException;
import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.BoundaryVersion;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Service for boundary geometry operations.
 */
@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class BoundaryService {
    
    private static final Logger logger = LoggerFactory.getLogger(BoundaryService.class);

    private final DataStoreManager dataStoreManager;
    private final boolean ownsDataStoreManager;

    @Autowired
    public BoundaryService(DataStoreManager dataStoreManager) {
        this.dataStoreManager = dataStoreManager;
        this.ownsDataStoreManager = false;
    }

    public BoundaryService(PaikkaConfiguration config) {
        this.dataStoreManager = new DataStoreManager(config, new ObjectMapper());
        this.ownsDataStoreManager = true;
    }
    
    /**
     * Reload the RocksDB database from the data directory.
     * This is useful when a new data folder has been uploaded or updated.
     */
    public synchronized void reloadDatabase() {
        logger.info("Reloading boundaries database...");
        dataStoreManager.reload();
    }

    @PreDestroy
    public synchronized void closeDatabase() {
        if (ownsDataStoreManager) {
            dataStoreManager.close();
        }
    }

    private byte[] lookupBoundaryBytes(long osmId) {
        byte[] key = longToByteArray(osmId);
        return dataStoreManager.withReadLock(snapshot -> {
            if (!snapshot.hasBoundariesDb()) {
                throw new RuntimeException("Boundaries database not available");
            }
            for (DataStoreManager.DatasetHandle dataset : snapshot.datasets()) {
                if (dataset.boundariesDb() == null) {
                    continue;
                }
                byte[] data = dataset.boundariesDb().get(key);
                if (data != null) {
                    return data;
                }
            }
            return null;
        });
    }

    /**
     * Returns the selected version metadata/geometry without converting through
     * the public GeoJSON-only method.
     */
    public BoundaryVersionInfo getBoundaryVersion(long osmId, Long epochSeconds) {
        byte[] data = lookupBoundaryBytes(osmId);
        if (data == null) {
            throw new POINotFoundException("No boundary found for OSM ID: " + osmId);
        }
        Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
        SelectedBoundary selected = selectVersion(boundary, epochSeconds);
        if (selected == null) {
            return null;
        }
        return new BoundaryVersionInfo(selected.validFrom(), selected.validTo(), selected.version(),
                selected.level(), selected.name(), selected.code(),
                selected.geometry() == null ? null : GeometryHelper.convertJtsToGeoJson(selected.geometry()));
    }

    /**
     * Get boundary geometry by OSM ID, optionally resolving the version active
     * at the given epoch second.
     */
    public GeoJsonGeometry getBoundaryGeometry(long osmId, Long epochSeconds) {
        logger.debug("Looking up boundary geometry for OSM ID: {} at {}", osmId, epochSeconds);

        try {
            byte[] data = lookupBoundaryBytes(osmId);
            if (data == null) {
                throw new POINotFoundException("No boundary found for OSM ID: " + osmId);
            }

            Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
            SelectedBoundary selected = selectVersion(boundary, epochSeconds);
            if (selected == null) {
                throw new POINotFoundException("No boundary version active for OSM ID: " + osmId
                        + (epochSeconds != null ? " at " + epochSeconds : ""));
            }
            if (selected.geometry() == null) {
                throw new POINotFoundException("No geometry data found for OSM ID: " + osmId);
            }
            return GeometryHelper.convertJtsToGeoJson(selected.geometry());
        } catch (POINotFoundException e) {
            throw e;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            logger.error("Error retrieving boundary for OSM ID {}: {}", osmId, e.getMessage());
            throw new RuntimeException("Internal error retrieving boundary", e);
        }
    }

    private SelectedBoundary selectVersion(Boundary boundary, Long epochSeconds) {
        long epoch = epochSeconds != null ? epochSeconds : System.currentTimeMillis() / 1000L;
        SelectedBoundary selected = null;
        if (boundary.validFrom() == 0 || isActive(boundary.validFrom(), boundary.validTo(), epoch)) {
            selected = new SelectedBoundary(boundary.level(), boundary.name(), boundary.code(),
                    decodeGeometry(boundary.geometry()), boundary.validFrom(), boundary.validTo(), boundary.version());
        }
        BoundaryVersion reusable = new BoundaryVersion();
        for (int i = 0; i < boundary.historyLength(); i++) {
            boundary.history(reusable, i);
            if (isActive(reusable.validFrom(), reusable.validTo(), epoch)) {
                if (selected == null || reusable.validFrom() >= selected.validFrom()) {
                    selected = new SelectedBoundary(reusable.level(), reusable.name(), reusable.code(),
                            decodeGeometry(reusable.geometry()), reusable.validFrom(), reusable.validTo(),
                            reusable.version());
                }
            }
        }
        return selected;
    }

    /**
     * Returns every stored state for a boundary, oldest first. Used by the
     * optional geometry history response.
     */
    public List<BoundaryVersionInfo> getBoundaryHistory(long osmId) {
        byte[] data = lookupBoundaryBytes(osmId);
        if (data == null) {
            throw new POINotFoundException("No boundary found for OSM ID: " + osmId);
        }
        Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
        List<BoundaryVersionInfo> result = new ArrayList<>();
        BoundaryVersion reusable = new BoundaryVersion();
        for (int i = 0; i < boundary.historyLength(); i++) {
            boundary.history(reusable, i);
            result.add(toVersionInfo(reusable.level(), reusable.name(), reusable.code(),
                    reusable.validFrom(), reusable.validTo(), reusable.version(), reusable.geometry()));
        }
        result.add(toVersionInfo(boundary.level(), boundary.name(), boundary.code(),
                boundary.validFrom(), boundary.validTo(), boundary.version(), boundary.geometry()));
        return result;
    }

    private BoundaryVersionInfo toVersionInfo(int level, String name, String code,
                                              long validFrom, long validTo, int version,
                                              Geometry geometry) {
        org.locationtech.jts.geom.Geometry jts = decodeGeometry(geometry);
        return new BoundaryVersionInfo(validFrom, validTo, version, level, name, code,
                jts == null ? null : GeometryHelper.convertJtsToGeoJson(jts));
    }

    private boolean isActive(long validFrom, long validTo, long epoch) {
        return validFrom <= epoch && (validTo == 0 || epoch < validTo);
    }

    private org.locationtech.jts.geom.Geometry decodeGeometry(Geometry geometry) {
        if (geometry == null || geometry.dataLength() == 0) return null;
        byte[] bytes = new byte[geometry.dataLength()];
        ByteBuffer buffer = geometry.dataAsByteBuffer();
        if (buffer != null) {
            buffer.get(bytes);
        } else {
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) geometry.data(i);
        }
        return GeometryCodec.decode((byte) geometry.format(), bytes);
    }

    private record SelectedBoundary(int level, String name, String code,
                                    org.locationtech.jts.geom.Geometry geometry,
                                    long validFrom, long validTo, int version) {
    }

    public record BoundaryVersionInfo(long validFrom, long validTo, int version,
                                      int level, String name, String code,
                                      GeoJsonGeometry geometry) {
    }
    
    /**
     * Convert long to byte array for RocksDB key.
     */
    private byte[] longToByteArray(long value) {
        return new byte[] {
            (byte) (value >>> 56),
            (byte) (value >>> 48),
            (byte) (value >>> 40),
            (byte) (value >>> 32),
            (byte) (value >>> 24),
            (byte) (value >>> 16),
            (byte) (value >>> 8),
            (byte) value
        };
    }
}
