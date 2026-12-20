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
import com.dedicatedcode.paikka.dto.POIResponse;
import com.dedicatedcode.paikka.flatbuffers.*;
import com.dedicatedcode.paikka.service.geometry.EncodedGeometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.dedicatedcode.paikka.service.history.EntityKey;
import com.dedicatedcode.paikka.service.history.HistoryDateParser;
import com.dedicatedcode.paikka.service.history.HistoryEntry;
import com.dedicatedcode.paikka.service.history.HistoryMode;
import com.dedicatedcode.paikka.service.history.HistoryTimelineMerger;
import jakarta.annotation.PreDestroy;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.WKBReader;
import org.rocksdb.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;

/**
 * Service for reverse geocoding operations - finding POIs near coordinates.
 */
@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class ReverseGeocodingService {

    private static final Logger logger = LoggerFactory.getLogger(ReverseGeocodingService.class);
    private static final double SEARCH_RADIUS_KM = 10.0;
    private static final int MAX_SEARCH_RINGS = 3;
    private static final long MEGABYTE = 1024L * 1024L;
    private static final long BLOCK_SIZE = 64L * 1024L;

    private final PaikkaConfiguration config;
    private final S2Helper s2Helper;
    private final BuildingService buildingService;
    private RocksDB shardsDb;
    private Options shardsOptions;
    private Cache blockCache;
    private Filter filterPolicy;

    public ReverseGeocodingService(PaikkaConfiguration config, S2Helper s2Helper, BuildingService buildingService) {
        this.config = config;
        this.s2Helper = s2Helper;
        this.buildingService = buildingService;
        initializeRocksDB();
    }

    private void initializeRocksDB() {
        if (shardsDb != null) {
            return;
        }

        try {
            RocksDB.loadLibrary();
            Path shardsDbPath = Paths.get(config.getDataDir(), "poi_shards");

            // Check if the database directory exists
            if (!shardsDbPath.toFile().exists()) {
                logger.warn("POI shards database not found at: {}", shardsDbPath);
                return;
            }

            long cacheSize = config.getRocksDbConfiguration().getPoiBlockCacheSizeMb() * MEGABYTE;
            this.blockCache = new LRUCache(cacheSize);
            this.filterPolicy = new BloomFilter(10, false);
            BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                    .setBlockCache(blockCache)
                    .setFilterPolicy(filterPolicy)
                    .setBlockSize(BLOCK_SIZE)
                    .setCacheIndexAndFilterBlocks(true)
                    .setPinL0FilterAndIndexBlocksInCache(true)
                    .setWholeKeyFiltering(true);
            this.shardsOptions = new Options()
                    .setCreateIfMissing(false)
                    .setTableFormatConfig(tableConfig)
                    .setMaxOpenFiles(-1);
            this.shardsDb = RocksDB.openReadOnly(shardsOptions, shardsDbPath.toString());
            logger.info("Successfully initialized RocksDB for POI shards (block cache: {} MB)", cacheSize / MEGABYTE);
        } catch (Exception e) {
            logger.warn("Failed to initialize RocksDB for POI shards: {}", e.getMessage());
            closeResources();
        }
    }

    public synchronized void reloadDatabase() {
        logger.info("Reloading POI shards database...");
        closeResources();
        initializeRocksDB();

        if (shardsDb != null) {
            logger.info("POI shards database reloaded successfully");
        } else {
            logger.warn("POI shards database reload completed but database is not available");
        }
    }

    @PreDestroy
    public synchronized void closeDatabase() {
        closeResources();
    }

    private void closeResources() {
        if (shardsDb != null) {
            try {
                shardsDb.close();
                logger.info("Closed existing POI shards database connection");
            } catch (Exception e) {
                logger.warn("Error closing existing POI shards database: {}", e.getMessage());
            }
            shardsDb = null;
        }
        if (shardsOptions != null) {
            try {
                shardsOptions.close();
            } catch (Exception e) {
                logger.warn("Error closing POI shards database options: {}", e.getMessage());
            }
            shardsOptions = null;
        }
        if (filterPolicy != null) {
            try {
                filterPolicy.close();
            } catch (Exception e) {
                logger.warn("Error closing POI shards filter policy: {}", e.getMessage());
            }
            filterPolicy = null;
        }
        if (blockCache != null) {
            try {
                blockCache.close();
            } catch (Exception e) {
                logger.warn("Error closing POI shards block cache: {}", e.getMessage());
            }
            blockCache = null;
        }
    }

    public List<POIResponse> findNearbyPOIs(double lat, double lon, String lang, int limit,
                                            Long epochSeconds, HistoryMode historyMode,
                                            int maxUnnamedBuildings) {
        HistoryMode mode = historyMode == null ? HistoryMode.NONE : historyMode;
        logger.debug("Finding nearby POIs for lat={}, lon={}, lang={}, limit={}, unnamedBuildings={}, date={}, history={}",
                lat, lon, lang, limit, maxUnnamedBuildings, epochSeconds, mode);

        long requestStart = System.nanoTime();
        long poiLoadNanos;
        long buildingLookupNanos;
        int searchedShardCount;
        int buildingShardCount;
        int indexedBuildingCount;

        try {
            if (shardsDb == null) {
                throw new RuntimeException("RocksDB not available for reverse geocoding - database not initialized");
            }

            // Start with center shard
            long centerShardId = s2Helper.getShardId(lat, lon);
            Set<Long> searchedShards = new HashSet<>();

            long poiLoadStart = System.nanoTime();

            // Load POIs from center shard first
            List<POIData> allPOIs = new ArrayList<>(loadPOIsFromShard(centerShardId, epochSeconds, mode));
            searchedShards.add(centerShardId);

            // Get expanding rings of neighbor shards
            Map<Integer, Set<Long>> neighborRings = s2Helper.getExpandingNeighborRings(centerShardId, MAX_SEARCH_RINGS);

            // Search ring by ring until we have enough meaningful results or hit max radius
            for (int ring = 1; ring <= MAX_SEARCH_RINGS; ring++) {
                Set<Long> ringShards = neighborRings.get(ring);
                if (ringShards == null || ringShards.isEmpty()) {
                    logger.debug("No more shards in ring {}, stopping expansion", ring);
                    break;
                }

                // Load POIs from this ring
                List<POIData> ringPOIs = new ArrayList<>();
                for (long shardId : ringShards) {
                    if (!searchedShards.contains(shardId)) {
                        ringPOIs.addAll(loadPOIsFromShard(shardId, epochSeconds, mode));
                        searchedShards.add(shardId);
                    }
                }

                allPOIs.addAll(ringPOIs);
                logger.debug("Ring {}: searched {} shards, found {} POIs, total POIs: {}",
                    ring, ringShards.size(), ringPOIs.size(), allPOIs.size());

                // Keep expanding until we have enough meaningful results.
                List<POIWithDistance> candidatesWithinRadius = findCandidatesWithinRadius(allPOIs, lat, lon);
                long meaningfulCandidates = candidatesWithinRadius.stream()
                        .filter(candidate -> isMeaningful(candidate.poi()))
                        .count();
                if (meaningfulCandidates >= limit) {
                    logger.debug("Found sufficient meaningful candidates after ring {}, stopping expansion", ring);
                    break;
                }
            }
            poiLoadNanos = System.nanoTime() - poiLoadStart;
            searchedShardCount = searchedShards.size();

            // Select the closest POIs up to the limit, preferring named/addressed results
            // while allowing nearby unnamed buildings within the configured radius.
            List<POIWithDistance> candidates = dedupeByEntity(findCandidatesWithinRadius(allPOIs, lat, lon));
            List<POIData> closestPOIs = selectPOIs(candidates, limit, maxUnnamedBuildings,
                    config.getQueryConfiguration().getNearbyBuildingRadiusKm());

            // Convert POIs to response format and enhance with building info if needed
            List<POIResponse> results = new ArrayList<>();
            long buildingLookupStart = System.nanoTime();
            try (BuildingService.BuildingLookupContext buildingContext = buildingService.newLookupContext()) {
                for (POIData poi : closestPOIs) {
                    POIResponse response = convertPOIToResponse(poi, lat, lon, lang, epochSeconds, mode, buildingContext);

                    // Enhance with building information if this is a building or related to a building
                    enhanceWithBuildingInfo(response, poi, epochSeconds, buildingContext);

                    results.add(response);
                }
                buildingShardCount = buildingContext.getLoadedShards();
                indexedBuildingCount = buildingContext.getIndexedBuildings();
            }
            buildingLookupNanos = System.nanoTime() - buildingLookupStart;

            logSlowQuery(lat, lon, lang, limit, results.size(), searchedShardCount,
                    buildingShardCount, indexedBuildingCount, poiLoadNanos, buildingLookupNanos,
                    System.nanoTime() - requestStart);

            logger.debug("Final result: {} POIs found from {} searched shards", results.size(), searchedShards.size());
            return results;

        } catch (RocksDBException e) {
            logger.error("RocksDB error during reverse geocoding for lat={}, lon={}", lat, lon, e);
            throw new RuntimeException("Database error during reverse geocoding", e);
        } catch (Exception e) {
            logger.error("Error during reverse geocoding for lat={}, lon={}", lat, lon, e);
            throw new RuntimeException("Internal error during reverse geocoding", e);
        }
    }

    private List<POIData> loadPOIsFromShard(long shardId, Long epochSeconds, HistoryMode historyMode) throws RocksDBException {
        if (shardsDb == null) {
            logger.debug("RocksDB not initialized");
            return Collections.emptyList();
        }

        byte[] key = s2Helper.longToByteArray(shardId);
        byte[] data = shardsDb.get(key);
        if (data == null) {
            return Collections.emptyList();
        }

        POIList poiList = POIList.getRootAsPOIList(ByteBuffer.wrap(data));
        List<POIData> pois = new ArrayList<>();
        long now = System.currentTimeMillis() / 1000L;

        for (int i = 0; i < poiList.poisLength(); i++) {
            POI poi = poiList.pois(i);
            LoadedState selected = null;

            if (epochSeconds == null) {
                if (isActive(poi.validFrom(), poi.validTo(), now)) {
                    selected = loadState(poi);
                } else {
                    PoiVersion reusable = new PoiVersion();
                    for (int j = 0; j < poi.historyLength(); j++) {
                        poi.history(reusable, j);
                        if (isActive(reusable.validFrom(), reusable.validTo(), now)) {
                            if (selected == null || reusable.validFrom() >= selected.validFrom()) {
                                selected = loadState(reusable);
                            }
                        }
                    }
                }
            } else {
                PoiVersion reusable = new PoiVersion();
                for (int j = 0; j < poi.historyLength(); j++) {
                    poi.history(reusable, j);
                    if (isActive(reusable.validFrom(), reusable.validTo(), epochSeconds)) {
                        if (selected == null || reusable.validFrom() >= selected.validFrom()) {
                            selected = loadState(reusable);
                        }
                    }
                }
                if (isActive(poi.validFrom(), poi.validTo(), epochSeconds)) {
                    if (selected == null || poi.validFrom() >= selected.validFrom()) {
                        selected = loadState(poi);
                    }
                }
            }
            if (selected == null) {
                continue;
            }

            List<HistoryEntry> history = historyMode == HistoryMode.NONE
                    ? List.of() : loadHistoryEntries(poi, historyMode);
            int osmType = poi.osmType();
            POIData poiData = new POIData(poi.id(), selected.lat(), selected.lon(),
                    selected.type(), selected.subtype(), selected.names(), selected.address(),
                    selected.hierarchy(), shardId, selected.boundary(), osmType,
                    selected.validFrom(), selected.validTo(), selected.version(), history);
            pois.add(poiData);
        }
        return pois;
    }

    private LoadedState loadState(POI poi) {
        return new LoadedState(poi.lat(), poi.lon(), poi.type(), poi.subtype(),
                copyNames(poi.namesLength(), poi::names, poi::names),
                copyAddress(poi.address()),
                copyHierarchy(poi.hierarchyLength(), poi::hierarchy),
                copyBoundary(poi.boundary()),
                poi.validFrom(), poi.validTo(), poi.version());
    }

    private LoadedState loadState(PoiVersion poi) {
        return new LoadedState(poi.lat(), poi.lon(), poi.type(), poi.subtype(),
                copyNames(poi.namesLength(), poi::names, poi::names),
                copyAddress(poi.address()),
                copyHierarchy(poi.hierarchyLength(), poi::hierarchy),
                copyBoundary(poi.boundary()),
                poi.validFrom(), poi.validTo(), poi.version());
    }

    private List<HistoryEntry> loadHistoryEntries(POI poi, HistoryMode mode) {
        List<HistoryEntry> entries = new ArrayList<>();
        PoiVersion reusable = new PoiVersion();
        for (int j = 0; j < poi.historyLength(); j++) {
            poi.history(reusable, j);
            entries.add(toHistoryEntry(reusable, mode));
        }
        entries.add(toHistoryEntry(poi, mode));
        return entries;
    }

    private HistoryEntry toHistoryEntry(PoiVersion poi, HistoryMode mode) {
        return new HistoryEntry(poi.validFrom(), poi.validTo(), poi.version(), poi.lat(), poi.lon(),
                poi.type(), poi.subtype(),
                toHistoryNames(copyNames(poi.namesLength(), poi::names, poi::names)),
                toHistoryAddress(copyAddress(poi.address())),
                List.of(),
                mode == HistoryMode.FULL ? copyBoundary(poi.boundary()) : null);
    }

    private HistoryEntry toHistoryEntry(POI poi, HistoryMode mode) {
        return new HistoryEntry(poi.validFrom(), poi.validTo(), poi.version(), poi.lat(), poi.lon(),
                poi.type(), poi.subtype(),
                toHistoryNames(copyNames(poi.namesLength(), poi::names, poi::names)),
                toHistoryAddress(copyAddress(poi.address())),
                List.of(),
                mode == HistoryMode.FULL ? copyBoundary(poi.boundary()) : null);
    }

    private Map<String, String> copyNames(int length, java.util.function.IntFunction<Name> accessor,
                                          java.util.function.BiFunction<Name, Integer, Name> ignored) {
        Map<String, String> names = new HashMap<>();
        for (int i = 0; i < length; i++) {
            Name name = accessor.apply(i);
            if (name != null && name.lang() != null && name.text() != null) {
                names.put(name.lang(), name.text());
            }
        }
        return names;
    }

    private AddressData copyAddress(Address address) {
        if (address == null) return null;
        String street = address.street();
        String houseNumber = address.houseNumber();
        String postcode = address.postcode();
        String city = address.city();
        String country = address.country();
        if (street == null && houseNumber == null && postcode == null && city == null && country == null) {
            return null;
        }
        return new AddressData(street, houseNumber, postcode, city, country);
    }

    private List<HierarchyData> copyHierarchy(int length, java.util.function.IntFunction<HierarchyItem> accessor) {
        List<HierarchyData> hierarchy = new ArrayList<>(length);
        for (int i = 0; i < length; i++) {
            HierarchyItem item = accessor.apply(i);
            if (item == null) continue;
            hierarchy.add(new HierarchyData(item.level(),
                    item.type() != null ? item.type() : "unknown",
                    item.name() != null ? item.name() : "Unknown",
                    item.code(), item.osmId()));
        }
        return hierarchy;
    }

    private EncodedGeometry copyBoundary(com.dedicatedcode.paikka.flatbuffers.Geometry boundary) {
        if (boundary == null || boundary.dataLength() == 0) return null;
        byte[] bytes = new byte[boundary.dataLength()];
        ByteBuffer buffer = boundary.dataAsByteBuffer();
        if (buffer != null) {
            buffer.get(bytes);
        } else {
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) boundary.data(i);
        }
        return new EncodedGeometry((byte) boundary.format(), bytes);
    }

    private static boolean isActive(long validFrom, long validTo, long epoch) {
        if (validFrom == 0 && validTo == 0) return true;
        return validFrom <= epoch && (validTo == 0 || epoch < validTo);
    }

    private static List<HistoryEntry.HistoryName> toHistoryNames(Map<String, String> names) {
        List<HistoryEntry.HistoryName> result = new ArrayList<>();
        if (names != null) {
            names.forEach((lang, text) -> result.add(new HistoryEntry.HistoryName(lang, text)));
        }
        return result;
    }

    private static HistoryEntry.HistoryAddress toHistoryAddress(AddressData address) {
        if (address == null) return null;
        return new HistoryEntry.HistoryAddress(address.street(), address.houseNumber(),
                address.postcode(), address.city(), address.country());
    }

    private static List<POIWithDistance> dedupeByEntity(List<POIWithDistance> candidates) {
        Map<EntityKey, POIWithDistance> unique = new LinkedHashMap<>();
        for (POIWithDistance candidate : candidates) {
            EntityKey key = new EntityKey(candidate.poi().osmType(), candidate.poi().id());
            POIWithDistance existing = unique.get(key);
            if (existing == null || candidate.distance() < existing.distance()) {
                unique.put(key, candidate);
            }
        }
        return new ArrayList<>(unique.values());
    }

    static List<POIWithDistance> findCandidatesWithinRadius(List<POIData> pois, double targetLat, double targetLon) {
        List<POIWithDistance> poisWithDistance = new ArrayList<>();

        for (POIData poi : pois) {
            double distance = calculateDistance(targetLat, targetLon, poi.lat(), poi.lon());

            if (distance <= SEARCH_RADIUS_KM) {
                poisWithDistance.add(new POIWithDistance(poi, distance));
            }
        }

        // Sort by distance (closest first)
        poisWithDistance.sort(Comparator.comparingDouble(POIWithDistance::distance));
        return poisWithDistance;
    }

    /**
     * Selects the results for a response. Named and addressed POIs are preferred over
     * anonymous POIs so that a cluster of unnamed objects (for example several charging
     * stations at a parking lot) cannot crowd out meaningful places. Up to
     * {@code maxUnnamedBuildings} unnamed buildings within {@code nearbyBuildingRadiusKm}
     * remain eligible in distance order so queries directly at or next to an unnamed
     * building still return it. Other anonymous POIs are used to fill the response only
     * when there are not enough eligible candidates.
     */
    static List<POIData> selectPOIs(List<POIWithDistance> candidates, int limit,
                                    int maxUnnamedBuildings, double nearbyBuildingRadiusKm) {
        List<POIData> selected = new ArrayList<>(limit);
        Set<POIData> selectedPois = Collections.newSetFromMap(new IdentityHashMap<>());
        int unnamedBuildingsSelected = 0;

        for (POIWithDistance candidate : candidates) {
            if (selected.size() >= limit) break;
            POIData poi = candidate.poi();
            if (isMeaningful(poi)) {
                if (selectedPois.add(poi)) {
                    selected.add(poi);
                }
            } else if (unnamedBuildingsSelected < maxUnnamedBuildings
                    && isUnnamedNearbyBuilding(candidate, nearbyBuildingRadiusKm)
                    && selectedPois.add(poi)) {
                selected.add(poi);
                unnamedBuildingsSelected++;
            }
        }

        if (selected.size() < limit) {
            for (POIWithDistance candidate : candidates) {
                if (selected.size() >= limit) break;
                if (!selectedPois.contains(candidate.poi()) && selectedPois.add(candidate.poi())) {
                    selected.add(candidate.poi());
                }
            }
        }

        return selected;
    }

    static boolean isUnnamedNearbyBuilding(POIWithDistance candidate, double maxRadiusKm) {
        return "building".equals(candidate.poi().type()) && candidate.distance() <= maxRadiusKm;
    }

    static boolean isMeaningful(POIData poi) {
        return hasName(poi.names()) || hasUsableAddress(poi.address());
    }

    static boolean hasName(Map<String, String> names) {
        if (names == null || names.isEmpty()) {
            return false;
        }
        for (String name : names.values()) {
            if (name != null && !name.isBlank()) {
                return true;
            }
        }
        return false;
    }

    static boolean hasUsableAddress(AddressData address) {
        return address != null
                && (hasText(address.street())
                    || hasText(address.houseNumber())
                    || hasText(address.postcode())
                    || hasText(address.city()));
    }

    static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    static String formatAddress(AddressData address) {
        if (address == null) {
            return null;
        }

        StringBuilder streetLine = new StringBuilder();
        if (hasText(address.street())) {
            streetLine.append(address.street());
        }
        if (hasText(address.houseNumber())) {
            if (!streetLine.isEmpty()) {
                streetLine.append(' ');
            }
            streetLine.append(address.houseNumber());
        }

        StringBuilder cityLine = new StringBuilder();
        if (hasText(address.postcode())) {
            cityLine.append(address.postcode());
        }
        if (hasText(address.city())) {
            if (!cityLine.isEmpty()) {
                cityLine.append(' ');
            }
            cityLine.append(address.city());
        }

        if (!streetLine.isEmpty() && !cityLine.isEmpty()) {
            return streetLine + ", " + cityLine;
        }
        if (!streetLine.isEmpty()) {
            return streetLine.toString();
        }
        if (!cityLine.isEmpty()) {
            return cityLine.toString();
        }
        return null;
    }

    static double calculateDistance(double lat1, double lon1, double lat2, double lon2) {
        // Simple Euclidean distance calculation - sufficient for small areas (~2km shards)
        // Approximate conversion: 1 degree latitude ≈ 111 km, longitude varies by latitude
        double latDiff = lat1 - lat2;
        double lonDiff = (lon1 - lon2) * Math.cos(Math.toRadians((lat1 + lat2) / 2));

        // Convert to kilometers (approximately)
        double latDistKm = latDiff * 111.0;
        double lonDistKm = lonDiff * 111.0;

        return Math.sqrt(latDistKm * latDistKm + lonDistKm * lonDistKm);
    }

    private POIResponse convertPOIToResponse(POIData poi, double queryLat, double queryLon, String lang,
                                             Long epochSeconds, HistoryMode historyMode,
                                             BuildingService.BuildingLookupContext buildingContext) {
        POIResponse response = new POIResponse();

        // Basic POI information
        response.setId(poi.id());
        if (poi.osmType() != EntityKey.UNKNOWN) {
            response.setOsmType(EntityKey.typeName(poi.osmType()));
        }
        response.setLat(poi.lat());
        response.setLon(poi.lon());
        response.setType(poi.type());
        response.setSubtype(poi.subtype());
        if (epochSeconds != null || historyMode != HistoryMode.NONE) {
            response.setValidFrom(HistoryDateParser.formatNullableEpochSeconds(poi.validFrom()));
            response.setValidTo(HistoryDateParser.formatNullableEpochSeconds(poi.validTo()));
            response.setActive(isActive(poi.validFrom(), poi.validTo(),
                    epochSeconds != null ? epochSeconds : System.currentTimeMillis() / 1000L));
        }

        // Distance from query point
        double distance = calculateDistance(queryLat, queryLon, poi.lat(), poi.lon());
        response.setDistanceKm(Math.round(distance * 100.0) / 100.0);

        Map<String, String> poiNames = poi.names();
        String displayName;

        logger.debug("POI {} has {} names", poi.id(), poiNames.size());

        if (poiNames.containsKey(lang)) {
            displayName = poiNames.get(lang);
        } else if (poiNames.containsKey("default")) {
            displayName = poiNames.get("default");
        } else if (!poiNames.isEmpty()) {
            displayName = poiNames.values().iterator().next();
        } else {
            // Address-only objects (for example generic building footprints) are much
            // more useful with a formatted address than with a null display name.
            displayName = formatAddress(poi.address());
        }

        response.setNames(poiNames);
        response.setDisplayName(displayName);

        // Address information
        AddressData addressData = poi.address();
        if (addressData != null) {
            Map<String, String> addressMap = new HashMap<>();
            if (addressData.street() != null) addressMap.put("street", addressData.street());
            if (addressData.houseNumber() != null) addressMap.put("house_number", addressData.houseNumber());
            if (addressData.postcode() != null) addressMap.put("postcode", addressData.postcode());
            if (addressData.city() != null) addressMap.put("city", addressData.city());
            if (addressData.country() != null) addressMap.put("country", addressData.country());

            if (!addressMap.isEmpty()) {
                response.setAddress(addressMap);
                logger.debug("POI {} has address: {}", poi.id(), addressMap);
            }
        }

        // Hierarchy information
        List<POIResponse.HierarchyItem> hierarchy = new ArrayList<>();
        logger.debug("POI {} has {} hierarchy items", poi.id(), poi.hierarchy().size());

        for (HierarchyData item : poi.hierarchy()) {
            logger.debug("Hierarchy: level={}, type={}, name={}, osmId={}, code={}",
                         item.level(), item.type(), item.name(), item.osmId(), item.code());

            String geometryUrl = buildGeometryUrl(item.osmId(),
                    epochSeconds != null ? poi.validFrom() : null);
            hierarchy.add(new POIResponse.HierarchyItem(item.level(), item.type(), item.name(), item.code(), item.osmId(), geometryUrl));
        }
        response.setHierarchy(hierarchy);

        // Boundary information (if available)
        if (poi.boundary() != null && !poi.boundary().isEmpty()) {
            try {
                Geometry geometry = GeometryCodec.decode(poi.boundary().format(), poi.boundary().data());
                if (geometry != null) {
                    response.setBoundary(GeometryHelper.convertJtsToGeoJson(geometry));
                    logger.debug("POI {} has boundary geometry converted to GeoJSON", poi.id());
                }
            } catch (Exception e) {
                logger.warn("Failed to convert boundary geometry to GeoJSON for POI {}: {}", poi.id(), e.getMessage());
                response.setBoundary(null);
            }
        }

        if (response.getBoundary() == null && "building".equals(poi.type())
                && (poi.osmType() == EntityKey.WAY || poi.osmType() == EntityKey.UNKNOWN)) {
            BuildingService.BuildingInfo buildingInfo = buildingService.getBuildingById(poi.id(), poi.shardId(),
                    epochSeconds, buildingContext);
            if (buildingInfo != null && buildingInfo.getGeometry() != null) {
                response.setBoundary(GeometryHelper.convertJtsToGeoJson(buildingInfo.getGeometry()));
            }
        }

        if (historyMode != HistoryMode.NONE && poi.history() != null && !poi.history().isEmpty()) {
            int max = config.getQueryConfiguration().getHistoryMaxEntries();
            List<HistoryEntry> mergedEntries = historyMode == HistoryMode.MERGED
                    ? HistoryTimelineMerger.merge(poi.history(),
                    config.getQueryConfiguration().getHistoryMergeThresholdSeconds())
                    : poi.history();
            boolean truncated = mergedEntries.size() > max;
            List<HistoryEntry> entries = truncated
                    ? mergedEntries.subList(mergedEntries.size() - max, mergedEntries.size())
                    : mergedEntries;
            List<POIResponse.HistoryEntryResponse> history = new ArrayList<>(entries.size());
            for (HistoryEntry entry : entries) {
                POIResponse.HistoryEntryResponse item = new POIResponse.HistoryEntryResponse();
                item.setValidFrom(HistoryDateParser.formatNullableEpochSeconds(entry.validFrom()));
                item.setValidTo(HistoryDateParser.formatNullableEpochSeconds(entry.validTo()));
                item.setVersion(entry.version());
                item.setType(entry.type());
                item.setSubtype(entry.subtype());
                item.setLat(entry.lat());
                item.setLon(entry.lon());
                Map<String, String> entryNames = new HashMap<>();
                if (entry.names() != null) {
                    for (HistoryEntry.HistoryName name : entry.names()) {
                        if (name.lang() != null && name.text() != null) {
                            entryNames.put(name.lang(), name.text());
                        }
                    }
                }
                item.setNames(entryNames);
                if ((historyMode == HistoryMode.FULL || historyMode == HistoryMode.MERGED)
                        && entry.address() != null) {
                    Map<String, String> address = new HashMap<>();
                    if (entry.address().street() != null) address.put("street", entry.address().street());
                    if (entry.address().houseNumber() != null) address.put("house_number", entry.address().houseNumber());
                    if (entry.address().postcode() != null) address.put("postcode", entry.address().postcode());
                    if (entry.address().city() != null) address.put("city", entry.address().city());
                    if (entry.address().country() != null) address.put("country", entry.address().country());
                    if (!address.isEmpty()) item.setAddress(address);
                }
                history.add(item);
            }
            response.setHistory(history);
            response.setHistoryTruncated(truncated);
        }

        return response;
    }

    private void enhanceWithBuildingInfo(POIResponse response, POIData poi, Long epochSeconds,
                                         BuildingService.BuildingLookupContext buildingContext) {
        BuildingService.BuildingInfo buildingInfo = buildingService.getBuildingInfo(poi.lat(), poi.lon(),
                epochSeconds, buildingContext);
        if (buildingInfo != null) {
            // A POI inside a building keeps its own type/subtype (for example a shop
            // inside a commercial building). Building information is only used to fill
            // missing values.
            if (response.getType() == null || response.getType().isBlank() || "unknown".equals(response.getType())) {
                response.setType("building");
            }
            if (response.getSubtype() == null || response.getSubtype().isBlank()) {
                if (buildingInfo.getName() != null) {
                    response.setSubtype(buildingInfo.getName());
                } else if (buildingInfo.getCode() != null) {
                    response.setSubtype(buildingInfo.getCode());
                }
            }

            // Do not replace a geometry that belongs to the POI itself (for example a
            // mapped building or parking area) with the containing building footprint.
            if (response.getBoundary() == null) {
                try {
                    org.locationtech.jts.geom.Geometry geometry = buildingInfo.getGeometry();
                    if (geometry == null && buildingInfo.getBoundaryWkb() != null && buildingInfo.getBoundaryWkb().length > 0) {
                        geometry = new WKBReader().read(buildingInfo.getBoundaryWkb());
                    }
                    if (geometry != null) {
                        response.setBoundary(GeometryHelper.convertJtsToGeoJson(geometry));
                        logger.debug("Enhanced POI {} with building boundary", poi.id());
                    }
                } catch (Exception e) {
                    logger.warn("Failed to convert building boundary to GeoJSON for POI {}: {}", poi.id(), e.getMessage());
                }
            }
        }
    }


    private void logSlowQuery(double lat, double lon, String lang, int limit, int resultCount,
                              int searchedShards, int buildingShards, int indexedBuildings,
                              long poiLoadNanos, long buildingLookupNanos, long totalNanos) {
        long thresholdMs = config.getQueryConfiguration().getSlowQueryThresholdMs();
        if (thresholdMs <= 0 || totalNanos < thresholdMs * 1_000_000L) {
            return;
        }
        logger.warn("Slow reverse query: lat={}, lon={}, lang={}, limit={}, results={}, searchedShards={}, "
                        + "buildingShards={}, indexedBuildings={}, poiLoadMs={}, buildingLookupMs={}, totalMs={}",
                lat, lon, lang, limit, resultCount, searchedShards,
                buildingShards, indexedBuildings,
                poiLoadNanos / 1_000_000.0, buildingLookupNanos / 1_000_000.0, totalNanos / 1_000_000.0);
    }

    record POIData(long id, float lat, float lon, String type, String subtype, Map<String, String> names,
                   AddressData address, List<HierarchyData> hierarchy, long shardId,
                   EncodedGeometry boundary, int osmType, long validFrom, long validTo,
                   int version, List<HistoryEntry> history) {
        POIData(long id, float lat, float lon, String type, String subtype, Map<String, String> names,
                AddressData address, List<HierarchyData> hierarchy, long shardId,
                EncodedGeometry boundary) {
            this(id, lat, lon, type, subtype, names, address, hierarchy, shardId, boundary,
                    EntityKey.UNKNOWN, 0, 0, 0, List.of());
        }
    }

    private record LoadedState(float lat, float lon, String type, String subtype,
                               Map<String, String> names, AddressData address,
                               List<HierarchyData> hierarchy, EncodedGeometry boundary,
                               long validFrom, long validTo, int version) {
    }

    record AddressData(String street, String houseNumber, String postcode, String city, String country) {
    }

    record HierarchyData(int level, String type, String name, String code, long osmId) {
    }

    record POIWithDistance(POIData poi, double distance) {
    }

    private String buildGeometryUrl(long osmId, Long epochSeconds) {
        String baseUrl = config.getQueryConfiguration().getBaseUrl();

        if (baseUrl != null && baseUrl.endsWith("/")) {
            baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
        } else if (baseUrl == null || baseUrl.isEmpty()) {
            baseUrl = "";
        }

        String url = String.format("%s/api/v1/geometry/%s/%d", baseUrl, "latest", osmId);
        if (epochSeconds != null) {
            url += "?date=" + HistoryDateParser.formatEpochSeconds(epochSeconds);
        }
        return url;
    }

}
