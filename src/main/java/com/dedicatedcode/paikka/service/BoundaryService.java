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
import jakarta.annotation.PreDestroy;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.Cache;
import org.rocksdb.Filter;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

/**
 * Service for boundary geometry operations.
 */
@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class BoundaryService {
    
    private static final Logger logger = LoggerFactory.getLogger(BoundaryService.class);
    private static final long MEGABYTE = 1024L * 1024L;
    private static final long BLOCK_SIZE = 64L * 1024L;

    private final PaikkaConfiguration config;
    private RocksDB boundariesDb;
    private Options boundariesOptions;
    private Cache blockCache;
    private Filter filterPolicy;
    
    public BoundaryService(PaikkaConfiguration config) {
        this.config = config;
        initializeRocksDB();
    }
    
    private void initializeRocksDB() {
        if (boundariesDb != null) {
            return; // Already initialized
        }
        
        try {
            RocksDB.loadLibrary();
            Path boundariesDbPath = Paths.get(config.getDataDir(), "boundaries");
            
            // Check if the database directory exists
            if (!boundariesDbPath.toFile().exists()) {
                logger.warn("Boundaries database not found at: {}", boundariesDbPath);
                return;
            }

            long cacheSize = config.getRocksDbConfiguration().getBoundariesBlockCacheSizeMb() * MEGABYTE;
            this.blockCache = new LRUCache(cacheSize);
            this.filterPolicy = new BloomFilter(10, false);
            BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                    .setBlockCache(blockCache)
                    .setFilterPolicy(filterPolicy)
                    .setBlockSize(BLOCK_SIZE)
                    .setCacheIndexAndFilterBlocks(true)
                    .setPinL0FilterAndIndexBlocksInCache(true)
                    .setWholeKeyFiltering(true);
            this.boundariesOptions = new Options()
                    .setCreateIfMissing(false)
                    .setTableFormatConfig(tableConfig)
                    .setMaxOpenFiles(-1);
            this.boundariesDb = RocksDB.openReadOnly(boundariesOptions, boundariesDbPath.toString());
            logger.info("Successfully initialized RocksDB for boundaries (block cache: {} MB)", cacheSize / MEGABYTE);
        } catch (Exception e) {
            logger.warn("Failed to initialize RocksDB for boundaries: {}", e.getMessage());
            closeResources();
        }
    }
    
    /**
     * Reload the RocksDB database from the data directory.
     * This is useful when a new data folder has been uploaded or updated.
     */
    public synchronized void reloadDatabase() {
        logger.info("Reloading boundaries database...");
        closeResources();
        initializeRocksDB();
        
        if (boundariesDb != null) {
            logger.info("Boundaries database reloaded successfully");
        } else {
            logger.warn("Boundaries database reload completed but database is not available");
        }
    }

    @PreDestroy
    public synchronized void closeDatabase() {
        closeResources();
    }

    private void closeResources() {
        if (boundariesDb != null) {
            try {
                boundariesDb.close();
                logger.info("Closed existing boundaries database connection");
            } catch (Exception e) {
                logger.warn("Error closing existing boundaries database: {}", e.getMessage());
            }
            boundariesDb = null;
        }
        if (boundariesOptions != null) {
            try {
                boundariesOptions.close();
            } catch (Exception e) {
                logger.warn("Error closing boundaries database options: {}", e.getMessage());
            }
            boundariesOptions = null;
        }
        if (filterPolicy != null) {
            try {
                filterPolicy.close();
            } catch (Exception e) {
                logger.warn("Error closing boundaries filter policy: {}", e.getMessage());
            }
            filterPolicy = null;
        }
        if (blockCache != null) {
            try {
                blockCache.close();
            } catch (Exception e) {
                logger.warn("Error closing boundaries block cache: {}", e.getMessage());
            }
            blockCache = null;
        }
    }
    
    /**
     * Get boundary geometry by OSM ID.
     * 
     * @param osmId OSM relation ID
     * @return Boundary geometry in GeoJSON format
     * @throws POINotFoundException if no boundary is found for the given OSM ID
     */
    public GeoJsonGeometry getBoundaryGeometry(long osmId) {
        return getBoundaryGeometry(osmId, null);
    }

    /**
     * Returns the selected version metadata/geometry without converting through
     * the public GeoJSON-only method.
     */
    public BoundaryVersionInfo getBoundaryVersion(long osmId, Long epochSeconds) {
        if (boundariesDb == null) {
            throw new RuntimeException("Boundaries database not available");
        }
        try {
            byte[] data = boundariesDb.get(longToByteArray(osmId));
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
        } catch (RocksDBException e) {
            throw new RuntimeException("Database error retrieving boundary", e);
        }
    }

    /**
     * Get boundary geometry by OSM ID, optionally resolving the version active
     * at the given epoch second.
     */
    public GeoJsonGeometry getBoundaryGeometry(long osmId, Long epochSeconds) {
        logger.debug("Looking up boundary geometry for OSM ID: {} at {}", osmId, epochSeconds);

        if (boundariesDb == null) {
            throw new RuntimeException("Boundaries database not available");
        }

        try {
            byte[] data = boundariesDb.get(longToByteArray(osmId));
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
        } catch (RocksDBException e) {
            logger.error("RocksDB error retrieving boundary for OSM ID {}: {}", osmId, e.getMessage());
            throw new RuntimeException("Database error retrieving boundary", e);
        } catch (POINotFoundException e) {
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
        if (boundariesDb == null) {
            throw new RuntimeException("Boundaries database not available");
        }
        try {
            byte[] data = boundariesDb.get(longToByteArray(osmId));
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
        } catch (RocksDBException e) {
            throw new RuntimeException("Database error retrieving boundary", e);
        }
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
