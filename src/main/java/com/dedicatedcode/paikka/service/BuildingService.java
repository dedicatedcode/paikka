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
import com.dedicatedcode.paikka.flatbuffers.Building;
import com.dedicatedcode.paikka.flatbuffers.BuildingList;
import com.dedicatedcode.paikka.flatbuffers.BuildingVersion;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.rocksdb.RocksDBException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Service for querying building information from the buildings database.
 */
@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class BuildingService {
    
    private static final Logger logger = LoggerFactory.getLogger(BuildingService.class);
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    private final PaikkaConfiguration config;
    private final S2Helper s2Helper;
    private final DataStoreManager dataStoreManager;
    private final boolean ownsDataStoreManager;

    @Autowired
    public BuildingService(PaikkaConfiguration config, S2Helper s2Helper, DataStoreManager dataStoreManager) {
        this.config = config;
        this.s2Helper = s2Helper;
        this.dataStoreManager = dataStoreManager;
        this.ownsDataStoreManager = false;
    }

    public BuildingService(PaikkaConfiguration config, S2Helper s2Helper) {
        this.config = config;
        this.s2Helper = s2Helper;
        this.dataStoreManager = new DataStoreManager(config, new ObjectMapper());
        this.ownsDataStoreManager = true;
    }

    public synchronized void reloadDatabase() {
        logger.info("Reloading buildings database...");
        dataStoreManager.reload();
    }

    @PreDestroy
    public synchronized void closeDatabase() {
        if (ownsDataStoreManager) {
            dataStoreManager.close();
        }
    }
    
    /**
     * Creates a request-scoped lookup context. Reuse it for all results of one
     * reverse geocoding request so each building shard is read and indexed once.
     */
    public BuildingLookupContext newLookupContext() {
        return new BuildingLookupContext(
                config.getQueryConfiguration().getBuildingIndexMaxShards(),
                config.getQueryConfiguration().getBuildingIndexMaxBytes());
    }

    /**
     * Get building information for a point (lat, lon) by checking if it is contained in a building.
     * This searches in the given shard and surrounding shards if needed.
     */
    public BuildingInfo getBuildingInfo(double lat, double lon) {
        try (BuildingLookupContext context = newLookupContext()) {
            return getBuildingInfo(lat, lon, null, context);
        }
    }

    public BuildingInfo getBuildingInfo(double lat, double lon, Long epochSeconds) {
        try (BuildingLookupContext context = newLookupContext()) {
            return getBuildingInfo(lat, lon, epochSeconds, context);
        }
    }

    /**
     * Get building information using a shared request-scoped lookup context.
     */
    public BuildingInfo getBuildingInfo(double lat, double lon, BuildingLookupContext context) {
        return getBuildingInfo(lat, lon, null, context);
    }

    public BuildingInfo getBuildingInfo(double lat, double lon, Long epochSeconds, BuildingLookupContext context) {
        if (!isAvailable()) {
            logger.debug("Buildings database not initialized");
            return null;
        }

        try {
            Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(lon, lat));
            long centerShardId = s2Helper.getShardId(lat, lon);
            List<Long> shardsToSearch = new ArrayList<>();
            shardsToSearch.add(centerShardId);
            shardsToSearch.addAll(s2Helper.getNeighborShards(centerShardId));

            for (Long shardId : shardsToSearch) {
                List<BuildingShardIndex> shardIndices = context.get(shardId);
                for (BuildingShardIndex shard : shardIndices) {
                    Building building = shard.findContaining(point, epochSeconds);
                    if (building != null) {
                        return decodeBuildingInfo(building, epochSeconds);
                    }
                }
            }

            logger.debug("Building containing point ({}, {}) not found in buildings database", lon, lat);
            return null;

        } catch (RocksDBException e) {
            logger.error("RocksDB error while querying building info for point ({}, {})", lon, lat, e);
            return null;
        } catch (Exception e) {
            logger.error("Error while querying building info for point ({}, {})", lon, lat, e);
            return null;
        }
    }

    /**
     * Get a building by its OSM ID and known shard ID. Used for building POIs,
     * whose geometry is stored only in the building shards.
     */
    public BuildingInfo getBuildingById(long osmId, long shardId) {
        try (BuildingLookupContext context = newLookupContext()) {
            return getBuildingById(osmId, shardId, null, context);
        }
    }

    public BuildingInfo getBuildingById(long osmId, long shardId, Long epochSeconds, BuildingLookupContext context) {
        if (!isAvailable()) {
            logger.debug("Buildings database not initialized");
            return null;
        }

        try {
            List<BuildingShardIndex> shardIndices = context.get(shardId);
            for (BuildingShardIndex shard : shardIndices) {
                Building building = shard.findById(osmId, epochSeconds);
                if (building != null) {
                    return decodeBuildingInfo(building, epochSeconds);
                }
            }
            return null;
        } catch (RocksDBException e) {
            logger.error("RocksDB error while querying building {} in shard {}", osmId, shardId, e);
            return null;
        } catch (Exception e) {
            logger.error("Error while querying building {} in shard {}", osmId, shardId, e);
            return null;
        }
    }

    private List<byte[]> readBuildingShardData(long shardId) throws RocksDBException {
        byte[] key = s2Helper.longToByteArray(shardId);
        return dataStoreManager.withReadLock(snapshot -> {
            List<byte[]> payloads = new ArrayList<>(1);
            boolean mixedVersions = snapshot.hasMixedDataVersions();
            for (DataStoreManager.DatasetHandle dataset : snapshot.datasets()) {
                if (dataset.buildingsDb() == null || !dataset.mightCoverShard(shardId)) {
                    continue;
                }
                byte[] data = dataset.buildingsDb().get(key);
                if (data != null) {
                    payloads.add(data);
                    if (!mixedVersions) {
                        break;
                    }
                }
            }
            return payloads;
        });
    }

    /**
     * Request-scoped set of parsed building shards.
     */
    public final class BuildingLookupContext implements AutoCloseable {

        private final int maxShards;
        private final long maxBytes;
        private final Map<Long, List<BuildingShardIndex>> shards = new LinkedHashMap<>(16, 0.75f, true);
        private long indexedBytes;
        private int loadedShards;
        private int indexedBuildings;

        private BuildingLookupContext(int maxShards, long maxBytes) {
            this.maxShards = Math.max(1, maxShards);
            this.maxBytes = Math.max(1024L * 1024L, maxBytes);
        }

        private List<BuildingShardIndex> get(long shardId) throws RocksDBException {
            List<BuildingShardIndex> cached = shards.get(shardId);
            if (cached != null) {
                return cached;
            }

            List<byte[]> payloads = readBuildingShardData(shardId);
            if (payloads.isEmpty()) {
                return List.of();
            }

            List<BuildingShardIndex> indices = new ArrayList<>(payloads.size());
            long totalEstimatedBytes = 0;
            for (byte[] data : payloads) {
                BuildingShardIndex index = BuildingShardIndex.build(data);
                indices.add(index);
                totalEstimatedBytes += index.estimatedBytes();
                loadedShards++;
                indexedBuildings += index.count();
            }

            if (totalEstimatedBytes <= maxBytes) {
                while (!shards.isEmpty()
                        && (shards.size() >= maxShards || indexedBytes + totalEstimatedBytes > maxBytes)) {
                    Iterator<Map.Entry<Long, List<BuildingShardIndex>>> iterator = shards.entrySet().iterator();
                    Map.Entry<Long, List<BuildingShardIndex>> eldest = iterator.next();
                    iterator.remove();
                    for (BuildingShardIndex idx : eldest.getValue()) {
                        indexedBytes -= idx.estimatedBytes();
                    }
                }
                shards.put(shardId, indices);
                indexedBytes += totalEstimatedBytes;
            }

            return indices;
        }

        public int getLoadedShards() {
            return loadedShards;
        }

        public int getIndexedBuildings() {
            return indexedBuildings;
        }

        @Override
        public void close() {
            shards.clear();
            indexedBytes = 0;
        }
    }

    private static final class BuildingShardIndex {

        private final BuildingList buildingList;
        private final int count;
        private final double[] envelopes;
        private final boolean[] unsupported;
        private final long estimatedBytes;

        private BuildingShardIndex(BuildingList buildingList,
                                   int count,
                                   double[] envelopes,
                                   boolean[] unsupported,
                                   long estimatedBytes) {
            this.buildingList = buildingList;
            this.count = count;
            this.envelopes = envelopes;
            this.unsupported = unsupported;
            this.estimatedBytes = estimatedBytes;
        }

        private static BuildingShardIndex build(byte[] data) {
            BuildingList buildingList = BuildingList.getRootAsBuildingList(ByteBuffer.wrap(data));
            int count = buildingList.buildingsLength();
            double[] envelopes = new double[count * 4];
            boolean[] unsupported = new boolean[count];
            Building reusableBuilding = new Building();
            Geometry reusableGeometry = new Geometry();

            for (int i = 0; i < count; i++) {
                Building building = buildingList.buildings(reusableBuilding, i);
                if (building == null) {
                    unsupported[i] = true;
                    continue;
                }
                Geometry geometry = building.geometry(reusableGeometry);
                if (geometry == null || geometry.dataLength() == 0) {
                    unsupported[i] = true;
                    continue;
                }
                ByteBuffer geometryData = geometry.dataAsByteBuffer();
                if (geometryData == null
                        || !GeometryCodec.readEnvelope((byte) geometry.format(), geometryData, envelopes, i * 4)) {
                    unsupported[i] = true;
                }
            }

            long estimatedBytes = data.length
                    + (long) count * 4L * Double.BYTES
                    + count
                    + 256L;
            return new BuildingShardIndex(buildingList, count, envelopes, unsupported, estimatedBytes);
        }

        private Building findContaining(Point point, Long epochSeconds) {
            double x = point.getX();
            double y = point.getY();
            Building reusableBuilding = new Building();
            Geometry reusableGeometry = new Geometry();
            BuildingVersion reusableVersion = new BuildingVersion();
            long epoch = epochSeconds != null ? epochSeconds : System.currentTimeMillis() / 1000L;

            for (int i = 0; i < count; i++) {
                if (epochSeconds == null && !unsupported[i]) {
                    int offset = i * 4;
                    if (x < envelopes[offset]
                            || x > envelopes[offset + 2]
                            || y < envelopes[offset + 1]
                            || y > envelopes[offset + 3]) {
                        continue;
                    }
                }

                Building building = buildingList.buildings(reusableBuilding, i);
                if (building == null) {
                    continue;
                }
                if (epochSeconds == null) {
                    if (isActive(building.validFrom(), building.validTo(), epoch)) {
                        if (geometryContains(building.geometry(reusableGeometry), point)) {
                            return building;
                        }
                    } else {
                        for (int j = 0; j < building.historyLength(); j++) {
                            building.history(reusableVersion, j);
                            if (isActive(reusableVersion.validFrom(), reusableVersion.validTo(), epoch)
                                    && geometryContains(reusableVersion.geometry(reusableGeometry), point)) {
                                return building;
                            }
                        }
                    }
                } else {
                    if (isActive(building.validFrom(), building.validTo(), epoch)
                            && geometryContains(building.geometry(reusableGeometry), point)) {
                        return building;
                    }
                    for (int j = 0; j < building.historyLength(); j++) {
                        building.history(reusableVersion, j);
                        if (isActive(reusableVersion.validFrom(), reusableVersion.validTo(), epoch)
                                && geometryContains(reusableVersion.geometry(reusableGeometry), point)) {
                            return building;
                        }
                    }
                }
            }
            return null;
        }

        private Building findById(long osmId, Long epochSeconds) {
            Building reusableBuilding = new Building();
            BuildingVersion reusableVersion = new BuildingVersion();
            long epoch = epochSeconds != null ? epochSeconds : System.currentTimeMillis() / 1000L;
            for (int i = 0; i < count; i++) {
                Building building = buildingList.buildings(reusableBuilding, i);
                if (building == null || building.id() != osmId) {
                    continue;
                }
                if (isActive(building.validFrom(), building.validTo(), epoch)) {
                    return building;
                }
                for (int j = 0; j < building.historyLength(); j++) {
                    building.history(reusableVersion, j);
                    if (isActive(reusableVersion.validFrom(), reusableVersion.validTo(), epoch)) {
                        return building;
                    }
                }
            }
            return null;
        }

        private static boolean isActive(long validFrom, long validTo, long epoch) {
            if (validFrom == 0 && validTo == 0) return true;
            return validFrom <= epoch && (validTo == 0 || epoch < validTo);
        }

        private static boolean geometryContains(Geometry geometry, Point point) {
            if (geometry == null || geometry.dataLength() == 0) return false;
            try {
                org.locationtech.jts.geom.Geometry jtsGeometry =
                        GeometryCodec.decode((byte) geometry.format(), copyGeometry(geometry));
                return jtsGeometry != null && jtsGeometry.intersects(point);
            } catch (Exception e) {
                return false;
            }
        }

        private int count() {
            return count;
        }

        private long estimatedBytes() {
            return estimatedBytes;
        }

        private static byte[] copyGeometry(Geometry geometry) {
            int length = geometry.dataLength();
            byte[] wkb = new byte[length];
            ByteBuffer buffer = geometry.dataAsByteBuffer();
            if (buffer != null) {
                buffer.get(wkb);
            } else {
                for (int i = 0; i < length; i++) {
                    wkb[i] = (byte) geometry.data(i);
                }
            }
            return wkb;
        }
    }

    private BuildingInfo decodeBuildingInfo(com.dedicatedcode.paikka.flatbuffers.Building building, Long epochSeconds) {
        try {
            long epoch = epochSeconds != null ? epochSeconds : System.currentTimeMillis() / 1000L;
            String name = null;
            String code = null;
            Geometry geometryTable = null;
            long validFrom = 0;
            long validTo = 0;
            int version = 0;

            if (isActive(building.validFrom(), building.validTo(), epoch)) {
                name = building.name();
                code = building.code();
                geometryTable = building.geometry();
                validFrom = building.validFrom();
                validTo = building.validTo();
                version = building.version();
            } else {
                BuildingVersion reusable = new BuildingVersion();
                for (int i = 0; i < building.historyLength(); i++) {
                    building.history(reusable, i);
                    if (isActive(reusable.validFrom(), reusable.validTo(), epoch)) {
                        name = reusable.name();
                        code = reusable.code();
                        geometryTable = reusable.geometry();
                        validFrom = reusable.validFrom();
                        validTo = reusable.validTo();
                        version = reusable.version();
                        break;
                    }
                }
            }
            if (geometryTable == null) {
                return null;
            }

            BuildingInfo info = new BuildingInfo();
            info.setOsmId(building.id());
            info.setLevel(100);
            info.setName(name);
            info.setCode(code);
            info.setType(name);
            info.setValidFrom(validFrom);
            info.setValidTo(validTo);
            info.setVersion(version);

            byte[] wkbData = new byte[geometryTable.dataLength()];
            ByteBuffer geometryBuffer = geometryTable.dataAsByteBuffer();
            if (geometryBuffer != null) {
                geometryBuffer.get(wkbData);
            } else {
                for (int i = 0; i < geometryTable.dataLength(); i++) {
                    wkbData[i] = (byte) geometryTable.data(i);
                }
            }
            byte format = (byte) geometryTable.format();
            org.locationtech.jts.geom.Geometry jtsGeometry = GeometryCodec.decode(format, wkbData);
            info.setGeometry(jtsGeometry);
            if (format == GeometryCodec.FORMAT_WKB) {
                info.setBoundaryWkb(wkbData);
            }
            return info;
        } catch (Exception e) {
            logger.error("Failed to decode building info for OSM ID {}", building.id(), e);
            return null;
        }
    }

    private static boolean isActive(long validFrom, long validTo, long epoch) {
        if (validFrom == 0 && validTo == 0) return true;
        return validFrom <= epoch && (validTo == 0 || epoch < validTo);
    }
    
    /**
     * Check if the buildings database is available.
     */
    public boolean isAvailable() {
        return dataStoreManager.getCurrentSnapshot().hasBuildingsDb();
    }
    
    /**
     * Represents building information retrieved from the buildings database.
     */
    public static class BuildingInfo {
        private long osmId;
        private int level;
        private String name;
        private String code;
        private String type;
        private org.locationtech.jts.geom.Geometry geometry;
        private byte[] boundaryWkb;
        private long validFrom;
        private long validTo;
        private int version;
        
        public long getOsmId() {
            return osmId;
        }
        
        public void setOsmId(long osmId) {
            this.osmId = osmId;
        }
        
        public int getLevel() {
            return level;
        }
        
        public void setLevel(int level) {
            this.level = level;
        }
        
        public String getName() {
            return name;
        }
        
        public void setName(String name) {
            this.name = name;
        }
        
        public String getCode() {
            return code;
        }
        
        public void setCode(String code) {
            this.code = code;
        }
        
        public String getType() {
            return type;
        }
        
        public void setType(String type) {
            this.type = type;
        }
        
        public org.locationtech.jts.geom.Geometry getGeometry() {
            return geometry;
        }
        
        public void setGeometry(org.locationtech.jts.geom.Geometry geometry) {
            this.geometry = geometry;
        }
        
        public byte[] getBoundaryWkb() {
            return boundaryWkb;
        }
        
        public void setBoundaryWkb(byte[] boundaryWkb) {
            this.boundaryWkb = boundaryWkb;
        }

        public long getValidFrom() { return validFrom; }
        public void setValidFrom(long validFrom) { this.validFrom = validFrom; }
        public long getValidTo() { return validTo; }
        public void setValidTo(long validTo) { this.validTo = validTo; }
        public int getVersion() { return version; }
        public void setVersion(int version) { this.version = version; }
    }
}
