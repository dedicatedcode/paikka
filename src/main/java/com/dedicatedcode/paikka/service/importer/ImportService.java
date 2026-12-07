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

package com.dedicatedcode.paikka.service.importer;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.flatbuffers.*;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.PaikkaMetadata;
import com.dedicatedcode.paikka.service.S2Geometry;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.geometry.EncodedGeometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.dedicatedcode.paikka.service.history.EntityKey;
import com.dedicatedcode.paikka.service.history.HistoryEntry;
import com.dedicatedcode.paikka.service.history.HistorySignificance;
import com.dedicatedcode.paikka.service.importer.ImportStatistics.Kind;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.geometry.S2CellId;
import com.google.common.geometry.S2CellUnion;
import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2LatLngRect;
import com.google.common.geometry.S2Polygon;
import com.google.common.geometry.S2RegionCoverer;
import com.google.flatbuffers.FlatBufferBuilder;
import de.topobyte.osm4j.core.access.OsmIterator;
import de.topobyte.osm4j.core.model.iface.*;
import de.topobyte.osm4j.pbf.seq.PbfIterator;
import org.locationtech.jts.algorithm.construct.MaximumInscribedCircle;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.rocksdb.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

@Service
public class ImportService {

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
    private static final int POI_EMIT_BATCH_SIZE = 2000;
    private static final int HISTORY_MAGIC = 0x50414948; // "PAIH"
    /**
     * Safety limits for the level-12 boundary grid. Germany needs roughly 100k cells; the
     * limits are deliberately high enough for large countries but stop a malformed historical
     * geometry from exhausting the heap while the S2 coverer is subdividing.
     */
    private static final long MAX_BOUNDARY_GRID_CELLS = 20_000_000L;
    private static final double MAX_BOUNDARY_GRID_AREA_DEG2 = 20_000.0;
    /**
     * S2's coverer budget is the number of covering cells, not the number of level-12 cells.
     * A large budget therefore produces very coarse cells that expand to an enormous level-12
     * union. The default budget of 8 keeps the coverer bounded while still covering the shape.
     */
    private static final int BOUNDARY_GRID_COVERER_MAX_CELLS = 8;
    private final S2Helper s2Helper;
    private final GeometrySimplificationService geometrySimplificationService;
    private final PaikkaConfiguration config;
    private final String version;

    private final Map<String, String> tagCache = new ConcurrentHashMap<>(1000);

    private final int fileReadWindowSize;

    private final AtomicLong sequence = new AtomicLong(0);
    private final AtomicLong buildingSequence = new AtomicLong(0);
    // RocksDB iterators are not thread-safe. Historical resolution now runs on many threads,
    // so each thread gets its own iterator per database and all of them are closed at cleanup.
    private final ThreadLocal<RocksIterator> historicalNodeIterator = new ThreadLocal<>();
    private final ThreadLocal<RocksIterator> historicalWayIterator = new ThreadLocal<>();
    private final ThreadLocal<RocksIterator> historicalNodeTimelineIterator = new ThreadLocal<>();
    private final ThreadLocal<RocksIterator> historicalWayTimelineIterator = new ThreadLocal<>();
    private final Set<RocksIterator> openHistoricalIterators = ConcurrentHashMap.newKeySet();

    public ImportService(S2Helper s2Helper, GeometrySimplificationService geometrySimplificationService, PaikkaConfiguration config, @Value("${paikka.version:1.0.0}") String version) {
        this.s2Helper = s2Helper;
        this.geometrySimplificationService = geometrySimplificationService;
        this.config = config;
        this.version = version;
        this.fileReadWindowSize = calculateFileReadWindowSize();
    }

    private int calculateFileReadWindowSize() {
        long maxHeap = Runtime.getRuntime().maxMemory();
        if (maxHeap > 24L * 1024 * 1024 * 1024) {
            return 256 * 1024 * 1024;
        } else if (maxHeap > 8L * 1024 * 1024 * 1024) {
            return 96 * 1024 * 1024;
        } else {
            return 48 * 1024 * 1024;
        }
    }

    public void importData(List<String> pbfFilePaths, String dataDir) throws Exception {
        importData(pbfFilePaths, dataDir, null);
    }

    public void importData(List<String> pbfFilePaths, String dataDir, String scratchDir) {
        long totalStartTime = System.currentTimeMillis();
        printHeader(pbfFilePaths, dataDir);

        List<Path> pbfPaths = pbfFilePaths.stream().map(Paths::get).toList();
        if (!config.getImportConfiguration().isHistoryEnabled()
                && pbfPaths.stream().anyMatch(this::looksLikeHistoryInput)) {
            throw new IllegalArgumentException(
                    "Historical input files (.osh.pbf or names containing 'history') require --history. "
                            + "Use a modern planet-latest.osm.pbf for modern-only imports.");
        }
        Path dataDirectory = Paths.get(dataDir);
        Path tmpDirectory = (scratchDir == null || scratchDir.isBlank())
                ? dataDirectory.resolve("tmp")
                : Paths.get(scratchDir).toAbsolutePath();
        if (tmpDirectory.getParent() == null) {
            throw new IllegalArgumentException("Refusing to use '" + tmpDirectory + "' as scratch directory");
        }
        dataDirectory.toFile().mkdirs();
        tmpDirectory.toFile().mkdirs();

        Path shardsDbPath = dataDirectory.resolve("poi_shards");
        Path boundariesDbPath = dataDirectory.resolve("boundaries");
        Path buildingsDbPath = dataDirectory.resolve("buildings_shards");
        Path appendBuildingDbPath = tmpDirectory.resolve("append_building");
        Path gridIndexDbPath = tmpDirectory.resolve("grid_index");
        Path buildingGridIndexDbPath = tmpDirectory.resolve("building_grid_index");
        Path appendDbPath = tmpDirectory.resolve("append_poi");
        Path nodeCacheDbPath = tmpDirectory.resolve("node_cache");
        Path wayIndexDbPath = tmpDirectory.resolve("way_index");
        Path boundaryWayIndexDbPath = tmpDirectory.resolve("boundary_way_index");
        Path neededNodesDbPath = tmpDirectory.resolve("needed_nodes");
        Path relIndexDbPath = tmpDirectory.resolve("rel_index");
        Path poiIndexDbPath = tmpDirectory.resolve("poi_index");
        Path poiVersionDbPath = tmpDirectory.resolve("poi_version_index");
        Path wayVersionDbPath = tmpDirectory.resolve("way_version_index");
        Path relVersionDbPath = tmpDirectory.resolve("rel_version_index");
        Path nodeVersionDbPath = tmpDirectory.resolve("node_version_cache");

        cleanupDatabase(shardsDbPath);
        cleanupDatabase(boundariesDbPath);
        cleanupDatabase(buildingsDbPath);
        cleanupDatabase(appendBuildingDbPath);
        cleanupDatabase(gridIndexDbPath);
        cleanupDatabase(buildingGridIndexDbPath);
        cleanupDatabase(nodeCacheDbPath);
        cleanupDatabase(wayIndexDbPath);
        cleanupDatabase(boundaryWayIndexDbPath);
        cleanupDatabase(neededNodesDbPath);
        cleanupDatabase(relIndexDbPath);
        cleanupDatabase(poiIndexDbPath);
        cleanupDatabase(appendDbPath);
        cleanupDatabase(poiVersionDbPath);
        cleanupDatabase(wayVersionDbPath);
        cleanupDatabase(relVersionDbPath);
        cleanupDatabase(nodeVersionDbPath);

        RocksDB.loadLibrary();
        ImportStatistics stats = new ImportStatistics();
        stats.startProgressReporter();
        RuntimeException importFailure = null;

        try (Cache sharedCache = new LRUCache(256L * 1024 * 1024)) {            BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                    .setBlockCache(sharedCache)
                    .setBlockSize(64 * 1024)
                    .setEnableIndexCompression(true)
                    .setFilterPolicy(new BloomFilter(10, false));


            Options poiShardsOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.ZSTD_COMPRESSION)
                    .setMaxOpenFiles(-1);

            Options gridOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setWriteBufferSize(32 * 1024 * 1024);

            Options nodeOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setWriteBufferSize(64 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options appendOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION);

            Options poiIndexOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setWriteBufferSize(64 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options wayIndexOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setWriteBufferSize(64 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options neededNodesOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setWriteBufferSize(64 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            try (RocksDB shardsDb = RocksDB.open(poiShardsOpts, shardsDbPath.toString());
                 RocksDB boundariesDb = RocksDB.open(poiShardsOpts, boundariesDbPath.toString());
                 RocksDB buildingsDb = RocksDB.open(poiShardsOpts, buildingsDbPath.toString());
                 RocksDB appendBuildingDb = RocksDB.open(appendOpts, appendBuildingDbPath.toString());
                 RocksDB gridIndexDb = RocksDB.open(gridOpts, gridIndexDbPath.toString());
                 RocksDB buildingGridIndexDb = RocksDB.open(gridOpts, buildingGridIndexDbPath.toString());
                 RocksDB nodeCache = RocksDB.open(nodeOpts, nodeCacheDbPath.toString());
                 RocksDB wayIndexDb = RocksDB.open(wayIndexOpts, wayIndexDbPath.toString());
                 RocksDB neededBoundaryWaysDb = RocksDB.open(wayIndexOpts, boundaryWayIndexDbPath.toString());
                 RocksDB neededNodesDb = RocksDB.open(neededNodesOpts, neededNodesDbPath.toString());
                 RocksDB relIndexDb = RocksDB.open(wayIndexOpts, relIndexDbPath.toString());
                 RocksDB poiIndexDb = RocksDB.open(poiIndexOpts, poiIndexDbPath.toString());
                 RocksDB appendDb = RocksDB.open(appendOpts, appendDbPath.toString());
                 RocksDB poiVersionDb = RocksDB.open(poiIndexOpts, poiVersionDbPath.toString());
                 RocksDB wayVersionDb = RocksDB.open(wayIndexOpts, wayVersionDbPath.toString());
                 RocksDB relVersionDb = RocksDB.open(wayIndexOpts, relVersionDbPath.toString());
                 RocksDB nodeVersionDb = RocksDB.open(nodeOpts, nodeVersionDbPath.toString())) {

                if (config.getImportConfiguration().isHistoryEnabled()) {
                    runHistoricalImport(pbfPaths, shardsDb, boundariesDb, buildingsDb, appendBuildingDb,
                                        gridIndexDb, neededBoundaryWaysDb,
                                        neededNodesDb, poiIndexDb, appendDb, poiVersionDb, wayVersionDb,
                                        relVersionDb, nodeVersionDb, stats);
                } else {
                    // PASS 1: Discovery & Indexing
                    stats.printPhaseHeader("PASS 1: Discovery & Indexing");
                    long pass1Start = System.currentTimeMillis();
                    stats.setCurrentPhase(1, "1.1.1: Discovery & Indexing");
                    for (Path pbfFile : pbfPaths) {
                        pass1DiscoveryAndIndexing(pbfFile, wayIndexDb, neededBoundaryWaysDb, neededNodesDb, relIndexDb, poiIndexDb, stats);
                    }
                    stats.setCurrentPhase(2, "1.1.2: Indexing boundary member ways");
                    for (Path pbfFile : pbfPaths) {
                        indexBoundaryMemberWays(pbfFile, neededBoundaryWaysDb, wayIndexDb, neededNodesDb, stats);
                    }
                    stats.printPhaseSummary("PASS 1", pass1Start);

                    // PASS 2: Nodes Cache, Boundaries, POIs
                    stats.printPhaseHeader("PASS 2: Nodes Cache, Boundaries, POIs");
                    long pass2Start = System.currentTimeMillis();
                    stats.setCurrentPhase(3, "1.2: Caching node coordinates");
                    for (Path pbfFile : pbfPaths) {
                        cacheNeededNodeCoordinates(pbfFile, neededNodesDb, nodeCache, stats);
                    }

                    stats.setCurrentPhase(4, "1.3: Processing administrative boundaries");
                    processAdministrativeBoundariesFromIndex(relIndexDb, nodeCache, wayIndexDb, gridIndexDb, boundariesDb, stats);

                    stats.setCurrentPhase(5, "1.4: Processing building boundaries");
                    processBuildingBoundariesFromIndex(poiIndexDb, nodeCache, wayIndexDb, buildingGridIndexDb, appendBuildingDb, stats);

                    pass2PoiShardingFromIndex(nodeCache, wayIndexDb, appendDb, boundariesDb, poiIndexDb, gridIndexDb, stats);

                    stats.setCurrentPhase(8, "2.2: Compacting POIs");
                    compactShards(appendDb, shardsDb, stats);
                    stats.setCurrentPhase(9, "2.3: Compacting Buildings");
                    compactBuildingShards(appendBuildingDb, buildingsDb, stats);
                    stats.stop();
                    stats.printPhaseSummary("PASS 2", pass2Start);

                    shardsDb.compactRange();
                    boundariesDb.compactRange();
                    buildingsDb.compactRange();
                }

                stats.setTotalTime(System.currentTimeMillis() - totalStartTime);


                recordSizeMetrics(stats,
                                  shardsDbPath,
                                  boundariesDbPath,
                                  buildingsDbPath,
                                  appendBuildingDbPath,
                                  gridIndexDbPath,
                                  buildingGridIndexDbPath,
                                  nodeCacheDbPath,
                                  wayIndexDbPath,
                                  boundaryWayIndexDbPath,
                                  neededNodesDbPath,
                                  relIndexDbPath,
                                  poiIndexDbPath,
                                  appendDbPath,
                                  poiVersionDbPath,
                                  wayVersionDbPath,
                                  relVersionDbPath,
                                  nodeVersionDbPath);

                shardsDb.flush(new FlushOptions().setWaitForFlush(true));
                boundariesDb.flush(new FlushOptions().setWaitForFlush(true));
                stats.printFinalStatistics();
                stats.printOutcomeAndErrors();
                writeMetadataFile(pbfPaths, dataDirectory);
            } catch (Exception e) {
                stats.stop();
                stats.printError("IMPORT FAILED: " + e.getMessage());
                e.printStackTrace();
                stats.recordError(ImportStatistics.Stage.OVERALL, Kind.OVERALL, null, "fatal", e);
                stats.printOutcomeAndErrors();
                importFailure = new RuntimeException("Import failed: " + e.getMessage(), e);
            }
            try {
                cleanupDatabase(tmpDirectory);
                System.out.println("\n\033[1;90mTemporary databases deleted.\033[0m");
            } catch (Exception e) {
                System.err.println("Warning: Failed to delete temporary databases: " + e.getMessage());
                stats.recordError(ImportStatistics.Stage.OVERALL, Kind.STORE, null, "cleanup-tmp-db", e);
            }
        }
        if (importFailure != null) {
            throw importFailure;
        }
    }

    private void runHistoricalImport(List<Path> pbfPaths,
                                     RocksDB shardsDb,
                                     RocksDB boundariesDb,
                                     RocksDB buildingsDb,
                                     RocksDB appendBuildingDb,
                                     RocksDB gridIndexDb,
                                     RocksDB neededBoundaryWaysDb,
                                     RocksDB neededNodesDb,
                                     RocksDB poiIndexDb,
                                     RocksDB appendDb,
                                     RocksDB poiVersionDb,
                                     RocksDB wayVersionDb,
                                     RocksDB relVersionDb,
                                     RocksDB nodeVersionDb,
                                     ImportStatistics stats) throws Exception {
        stats.printPhaseHeader("PASS 1: Historical Discovery & Version Indexing");
        long pass1Start = System.currentTimeMillis();
        stats.setCurrentPhase(1, "1.1.1: Historical discovery & version indexing");
        for (Path pbfFile : pbfPaths) {
            pass1Historical(pbfFile, neededBoundaryWaysDb, neededNodesDb, relVersionDb, poiVersionDb, stats);
        }
        stats.setCurrentPhase(2, "1.1.2: Indexing historical boundary member ways");
        for (Path pbfFile : pbfPaths) {
            indexBoundaryMemberWaysHistorical(pbfFile, neededBoundaryWaysDb, wayVersionDb, neededNodesDb, stats);
        }
        stats.printPhaseSummary("PASS 1", pass1Start);

        stats.printPhaseHeader("PASS 2: Historical Nodes, Timelines, Boundaries & POIs");
        long pass2Start = System.currentTimeMillis();
        stats.setCurrentPhase(3, "1.2: Caching versioned node coordinates");
        for (Path pbfFile : pbfPaths) {
            cacheNeededNodeCoordinatesHistorical(pbfFile, neededNodesDb, nodeVersionDb, stats);
        }

        stats.setCurrentPhase(4, "1.2b: Grouping historical POI/building versions");
        stats.setQueueCapacity(0);
        stats.resetQueueItems();
        try {
            groupHistoricalVersions(poiVersionDb, nodeVersionDb, poiIndexDb, stats);

            stats.setCurrentPhase(5, "1.3: Processing historical administrative boundaries");
            processAdministrativeBoundariesHistorical(relVersionDb, nodeVersionDb, wayVersionDb, gridIndexDb, boundariesDb, stats);

            stats.setCurrentPhase(6, "1.4: Processing historical building boundaries");
            processBuildingBoundariesHistorical(poiIndexDb, appendBuildingDb, stats);

            stats.setCurrentPhase(7, "2.1: Processing historical POIs & sharding");
            pass2PoiShardingHistorical(appendDb, boundariesDb, poiIndexDb, gridIndexDb, stats);

            stats.setCurrentPhase(8, "2.2: Compacting historical POIs");
            compactShards(appendDb, shardsDb, stats);
            stats.setCurrentPhase(9, "2.3: Compacting historical Buildings");
            compactBuildingShards(appendBuildingDb, buildingsDb, stats);
        } finally {
            for (RocksIterator it : openHistoricalIterators) {
                try {
                    it.close();
                } catch (Exception ignored) {
                }
            }
            openHistoricalIterators.clear();
            historicalNodeIterator.remove();
            historicalWayIterator.remove();
            historicalNodeTimelineIterator.remove();
            historicalWayTimelineIterator.remove();
        }
        stats.stop();
        stats.printPhaseSummary("PASS 2", pass2Start);

        shardsDb.compactRange();
        boundariesDb.compactRange();
        buildingsDb.compactRange();
    }

    private void pass1Historical(Path pbfFile,
                                 RocksDB neededBoundaryWaysDb,
                                 RocksDB neededNodesDb,
                                 RocksDB relVersionDb,
                                 RocksDB poiVersionDb,
                                 ImportStatistics stats) throws Exception {
        final byte[] ONE = new byte[]{1};
        try (RocksBatchWriter boundaryWayWriter = new RocksBatchWriter(neededBoundaryWaysDb, 10_000, stats);
             RocksBatchWriter neededWriter = new RocksBatchWriter(neededNodesDb, 500_000, stats);
             RocksBatchWriter relWriter = new RocksBatchWriter(relVersionDb, 2_000, stats);
             RocksBatchWriter poiWriter = new RocksBatchWriter(poiVersionDb, 20_000, stats)) {

            withPbfIterator(pbfFile, true, iterator -> {
                EntityType lastType = null;
                long lastId = Long.MIN_VALUE;
                boolean lastCandidate = false;

                while (iterator.hasNext()) {
                    EntityContainer container = iterator.next();
                    stats.incrementEntitiesRead();
                    EntityType type = container.getType();
                    try {
                        OsmEntity entity = container.getEntity();
                        long id = entity.getId();
                        if (type != lastType || id != lastId) {
                            lastType = type;
                            lastId = id;
                            lastCandidate = false;
                        }
                        boolean visible = isVisible(entity);
                        long timestamp = entityTimestampSeconds(entity);
                        int version = entityVersion(entity);

                        if (type == EntityType.Node) {
                            OsmNode node = (OsmNode) entity;
                            boolean candidate = visible && (isPoi(node) || hasAddressTags(node));
                            if (candidate || lastCandidate) {
                                PoiVersionRec rec = new PoiVersionRec();
                                rec.timestamp = timestamp;
                                rec.version = version;
                                rec.visible = visible;
                                rec.candidate = candidate;
                                if (candidate) {
                                    rec.lat = node.getLatitude();
                                    rec.lon = node.getLongitude();
                                    rec.rec = buildPoiIndexRecFromEntity(node);
                                    stats.incrementNodesFound();
                                    if (hasAddressTags(node)) stats.incrementAddressNodesFound();
                                }
                                poiWriter.put(buildVersionedKey((byte) 'N', id, timestamp, version),
                                        encodePoiVersionRec(rec));
                            }
                            lastCandidate = candidate;
                        } else if (type == EntityType.Way) {
                            OsmWay way = (OsmWay) entity;
                            boolean candidate = visible && isPoi(way);
                            if (candidate || lastCandidate) {
                                PoiVersionRec rec = new PoiVersionRec();
                                rec.timestamp = timestamp;
                                rec.version = version;
                                rec.visible = visible;
                                rec.candidate = candidate;
                                if (candidate) {
                                    int n = way.getNumberOfNodes();
                                    long[] nodeIds = new long[n];
                                    for (int j = 0; j < n; j++) {
                                        long nid = way.getNodeId(j);
                                        nodeIds[j] = nid;
                                        neededWriter.put(s2Helper.longToByteArray(nid), ONE);
                                    }
                                    rec.nodeIds = nodeIds;
                                    rec.rec = buildPoiIndexRecFromEntity(way);
                                    if ("building".equals(rec.rec.type)) {
                                        stats.incrementBuildingsFound();
                                    }
                                    stats.incrementWaysProcessed();
                                }
                                poiWriter.put(buildVersionedKey((byte) 'W', id, timestamp, version),
                                        encodePoiVersionRec(rec));
                            }
                            lastCandidate = candidate;
                        } else if (type == EntityType.Relation) {
                            OsmRelation relation = (OsmRelation) entity;
                            boolean candidate = visible && isAdministrativeBoundary(relation);
                            if (candidate || lastCandidate) {
                                RelVersionRec rec = new RelVersionRec();
                                rec.timestamp = timestamp;
                                rec.version = version;
                                rec.visible = visible;
                                rec.candidate = candidate;
                                if (candidate) {
                                    rec.rec = buildRelRec(relation);
                                    stats.incrementRelationsFound();
                                    for (long wid : rec.rec.outer) {
                                        boundaryWayWriter.put(s2Helper.longToByteArray(wid), ONE);
                                    }
                                    for (long wid : rec.rec.inner) {
                                        boundaryWayWriter.put(s2Helper.longToByteArray(wid), ONE);
                                    }
                                }
                                relWriter.put(buildEntityVersionKey(id, timestamp),
                                        encodeRelVersionRec(rec));
                            }
                            lastCandidate = candidate;
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.SCAN_PBF_STRUCTURE, Kind.STORE,
                                safeEntityId(container), "pass1-history-indexing", e);
                    }
                }
            });

            boundaryWayWriter.flush();
            neededWriter.flush();
            relWriter.flush();
            poiWriter.flush();
        }
    }

    private void indexBoundaryMemberWaysHistorical(Path pbfFile,
                                                   RocksDB neededBoundaryWaysDb,
                                                   RocksDB wayVersionDb,
                                                   RocksDB neededNodesDb,
                                                   ImportStatistics stats) throws Exception {
        final byte[] ONE = new byte[]{1};
        try (RocksBatchWriter wayWriter = new RocksBatchWriter(wayVersionDb, 10_000, stats);
             RocksBatchWriter neededWriter = new RocksBatchWriter(neededNodesDb, 500_000, stats)) {
            withPbfIterator(pbfFile, true, iterator -> {
                while (iterator.hasNext()) {
                    EntityContainer container = iterator.next();
                    stats.incrementBoundaryPhaseEntitiesRead();
                    if (container.getType() != EntityType.Way) continue;
                    OsmWay way = (OsmWay) container.getEntity();
                    byte[] wayKey = s2Helper.longToByteArray(way.getId());
                    if (neededBoundaryWaysDb.get(wayKey) == null) continue;

                    long timestamp = entityTimestampSeconds(way);
                    boolean visible = isVisible(way);
                    WayVersionRec rec = new WayVersionRec();
                    rec.wayId = way.getId();
                    rec.timestamp = timestamp;
                    rec.version = entityVersion(way);
                    rec.visible = visible;
                    if (visible) {
                        int n = way.getNumberOfNodes();
                        long[] nodeIds = new long[n];
                        for (int j = 0; j < n; j++) {
                            long nid = way.getNodeId(j);
                            nodeIds[j] = nid;
                            neededWriter.put(s2Helper.longToByteArray(nid), ONE);
                        }
                        rec.nodeIds = nodeIds;
                        stats.incrementBoundaryWaysProcessed();
                    }
                    byte[] key = new byte[16];
                    ByteBuffer.wrap(key).putLong(way.getId()).putLong(timestamp);
                    wayWriter.put(key, encodeWayVersionRec(rec));
                }
            });
            wayWriter.flush();
            neededWriter.flush();
        }
    }

    private void cacheNeededNodeCoordinatesHistorical(Path pbfFile,
                                                      RocksDB neededNodesDb,
                                                      RocksDB nodeVersionDb,
                                                      ImportStatistics stats) throws Exception {
        final int BATCH_SIZE = 50_000;
        int numProcessors = Math.max(1, config.getImportConfiguration().getThreads());
        int queueBatches = Math.max(2, numProcessors * 2);
        BlockingQueue<List<OsmNode>> nodeBatchQueue = new LinkedBlockingQueue<>(queueBatches);
        stats.setQueueCapacity((long) queueBatches * BATCH_SIZE);
        stats.resetQueueItems();
        CountDownLatch latch = new CountDownLatch(numProcessors);

        try (ExecutorService executor = createExecutorService(numProcessors)) {
            Thread reader = Thread.ofVirtual().start(() -> {
                List<OsmNode> buf = new ArrayList<>(BATCH_SIZE);
                try {
                    withPbfIterator(pbfFile, true, iterator -> {
                        while (iterator.hasNext()) {
                            EntityContainer c = iterator.next();
                            if (c.getType() == EntityType.Node) {
                                buf.add((OsmNode) c.getEntity());
                                if (buf.size() >= BATCH_SIZE) {
                                    nodeBatchQueue.put(new ArrayList<>(buf));
                                    stats.addQueueItems(buf.size());
                                    buf.clear();
                                }
                            }
                        }
                        if (!buf.isEmpty()) {
                            nodeBatchQueue.put(new ArrayList<>(buf));
                            stats.addQueueItems(buf.size());
                        }
                    });
                } catch (Exception e) {
                    stats.recordError(ImportStatistics.Stage.CACHING_NODE_COORDINATES, Kind.READ, null, "node-version-cache-reader", e);
                } finally {
                    for (int i = 0; i < numProcessors; i++) {
                        try {
                            nodeBatchQueue.put(Collections.emptyList());
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            });

            for (int i = 0; i < numProcessors; i++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    final ThreadLocal<RocksBatchWriter> writerLocal = ThreadLocal.withInitial(
                            () -> new RocksBatchWriter(nodeVersionDb, 50_000, stats));
                    final ThreadLocal<List<byte[]>> keysListLocal = ThreadLocal.withInitial(ArrayList::new);
                    try {
                        while (true) {
                            List<OsmNode> nodes = nodeBatchQueue.take();
                            stats.addQueueItems(-nodes.size());
                            if (nodes.isEmpty()) break;

                            List<byte[]> keys = keysListLocal.get();
                            keys.clear();
                            for (OsmNode n : nodes) {
                                keys.add(s2Helper.longToByteArray(n.getId()));
                            }
                            List<byte[]> presence = neededNodesDb.multiGetAsList(keys);
                            RocksBatchWriter writer = writerLocal.get();

                            for (int idx = 0; idx < nodes.size(); idx++) {
                                if (presence.get(idx) == null) continue;
                                OsmNode n = nodes.get(idx);
                                long timestamp = entityTimestampSeconds(n);
                                byte[] key = new byte[16];
                                ByteBuffer.wrap(key).putLong(n.getId()).putLong(timestamp);
                                NodeVersionRec rec = new NodeVersionRec();
                                rec.timestamp = timestamp;
                                rec.version = entityVersion(n);
                                rec.visible = isVisible(n);
                                if (rec.visible) {
                                    rec.lat = n.getLatitude();
                                    rec.lon = n.getLongitude();
                                }
                                writer.put(key, encodeNodeVersionRec(rec));
                                stats.incrementNodesCached();
                            }
                        }
                        writerLocal.get().flush();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (RocksDBException e) {
                        throw new RuntimeException(e);
                    } finally {
                        try {
                            writerLocal.get().close();
                        } catch (Exception e) {
                            stats.recordError(ImportStatistics.Stage.CACHING_NODE_COORDINATES, Kind.STORE, null, "node-version-cache-writer-close", e);
                        }
                        writerLocal.remove();
                        keysListLocal.remove();
                        stats.decrementActiveThreads();
                        latch.countDown();
                    }
                });
            }

            latch.await();
            reader.join();
        }
    }

    private void groupHistoricalVersions(RocksDB poiVersionDb,
                                         RocksDB nodeVersionDb,
                                         RocksDB poiIndexDb,
                                         ImportStatistics stats) throws Exception {
        try {
            stats.setHistoryVersionsTotal(poiVersionDb.getLongProperty("rocksdb.estimate-num-keys"));
        } catch (RocksDBException e) {
            // Reporting only; grouping still works without a total.
            stats.setHistoryVersionsTotal(0);
        }

        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        // Grouping is unbalanced: way versions dominate because each way resolves node geometry,
        // while node versions are cheap. Rather than statically splitting threads between the two
        // kinds, hand out many entity-aligned chunks from one shared queue so a thread that
        // finishes its node chunk immediately starts on the much heavier way chunks.
        List<HistoryGroupRange> ranges = historicalGroupRanges(poiVersionDb, requestedThreads);
        int numThreads = Math.min(requestedThreads, Math.max(1, ranges.size()));
        AtomicInteger nextRange = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numThreads);

        try (ExecutorService executor = createExecutorService(numThreads)) {
            for (int t = 0; t < numThreads; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    try (RocksBatchWriter indexWriter = new RocksBatchWriter(poiIndexDb, 2_000, stats);
                         RocksIterator it = poiVersionDb.newIterator()) {
                        int index;
                        while ((index = nextRange.getAndIncrement()) < ranges.size()) {
                            processHistoryGroupRange(ranges.get(index), it, nodeVersionDb, indexWriter, stats);
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.PASS, Kind.READ, null, "history-grouping", e);
                    } finally {
                        stats.decrementActiveThreads();
                        latch.countDown();
                    }
                });
            }
            try {
                latch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        stats.setHistoryVersionsTotal(stats.getHistoryVersionsRead());
        stats.printHistoryGroupingSummary();
    }

    private void processHistoryGroupRange(HistoryGroupRange range,
                                          RocksIterator it,
                                          RocksDB nodeVersionDb,
                                          RocksBatchWriter indexWriter,
                                          ImportStatistics stats) throws Exception {
        byte currentKind = 0;
        long currentId = Long.MIN_VALUE;
        List<PoiVersionRec> versions = new ArrayList<>();
        it.seek(range.startKey());
        while (it.isValid()) {
            byte[] key = it.key();
            if (range.endKey() != null && Arrays.compareUnsigned(key, range.endKey()) >= 0) {
                break;
            }
            byte kind = key[0];
            long id = bytesToLong(key, 1);
            if (kind != currentKind || id != currentId) {
                if (!versions.isEmpty()) {
                    buildAndStorePoiTimeline(currentKind, currentId, versions, nodeVersionDb, indexWriter, stats);
                    stats.incrementHistoryGroupsProcessed();
                    versions.clear();
                }
                currentKind = kind;
                currentId = id;
            }
            stats.incrementHistoryVersionsRead();
            versions.add(decodePoiVersionRec(it.value(), kind, id, bytesToLong(key, 9)));
            it.next();
        }
        if (!versions.isEmpty()) {
            buildAndStorePoiTimeline(currentKind, currentId, versions, nodeVersionDb, indexWriter, stats);
            stats.incrementHistoryGroupsProcessed();
        }
    }

    /**
     * Builds entity-aligned ranges over the (kind, id) key prefix. Every range starts at the first
     * possible key of an entity, so a single entity's history is never divided. Way ranges come
     * first and are more numerous because they are the expensive kind.
     */
    private List<HistoryGroupRange> historicalGroupRanges(RocksDB poiVersionDb, int requestedThreads) {
        boolean hasNodes = false;
        boolean hasWays = false;
        long minNodeId = 0, maxNodeId = 0, minWayId = 0, maxWayId = 0;

        try (RocksIterator it = poiVersionDb.newIterator()) {
            it.seek(versionedKeyStart((byte) 'N', 0L));
            if (it.isValid() && it.key()[0] == 'N') {
                hasNodes = true;
                minNodeId = bytesToLong(it.key(), 1);
                it.seekForPrev(versionedKeyStart((byte) 'N', Long.MAX_VALUE));
                maxNodeId = it.isValid() && it.key()[0] == 'N' ? bytesToLong(it.key(), 1) : minNodeId;
            }
            it.seek(versionedKeyStart((byte) 'W', 0L));
            if (it.isValid() && it.key()[0] == 'W') {
                hasWays = true;
                minWayId = bytesToLong(it.key(), 1);
                it.seekToLast();
                maxWayId = it.isValid() && it.key()[0] == 'W' ? bytesToLong(it.key(), 1) : minWayId;
            }
        }

        int threads = Math.max(1, requestedThreads);
        List<HistoryGroupRange> ranges = new ArrayList<>();
        if (hasWays) {
            ranges.addAll(kindRanges((byte) 'W', minWayId, maxWayId, threads * 8, null));
        }
        if (hasNodes) {
            byte[] nodeLastEnd = hasWays ? versionedKeyStart((byte) 'W', 0L) : null;
            ranges.addAll(kindRanges((byte) 'N', minNodeId, maxNodeId, threads * 4, nodeLastEnd));
        }
        return ranges;
    }

    private List<HistoryGroupRange> kindRanges(byte kind, long minId, long maxId, int count, byte[] lastEnd) {
        List<HistoryGroupRange> ranges = new ArrayList<>();
        if (count <= 0) return ranges;
        for (int i = 0; i < count; i++) {
            long startId = minId + (long) (((double) (maxId - minId)) * i / count);
            byte[] startKey = versionedKeyStart(kind, startId);
            byte[] endKey;
            if (i + 1 < count) {
                long nextId = minId + (long) (((double) (maxId - minId)) * (i + 1) / count);
                endKey = versionedKeyStart(kind, nextId);
            } else {
                endKey = lastEnd;
            }
            ranges.add(new HistoryGroupRange(startKey, endKey));
        }
        return ranges;
    }

    private record HistoryGroupRange(byte[] startKey, byte[] endKey) {
    }

    private static byte[] versionedKeyStart(byte kind, long id) {
        byte[] key = new byte[9];
        key[0] = kind;
        ByteBuffer.wrap(key, 1, 8).putLong(id);
        return key;
    }

    private void buildAndStorePoiTimeline(byte kind,
                                          long id,
                                          List<PoiVersionRec> versions,
                                          RocksDB nodeVersionDb,
                                          RocksBatchWriter indexWriter,
                                          ImportStatistics stats) throws Exception {
        versions.sort(Comparator.comparingLong((PoiVersionRec v) -> v.timestamp)
                .thenComparingInt(v -> v.version));
        Map<Long, PoiVersionRec> events = new java.util.TreeMap<>();
        for (int i = 0; i < versions.size(); i++) {
            PoiVersionRec version = versions.get(i);
            long nextTimestamp = i + 1 < versions.size() ? versions.get(i + 1).timestamp : Long.MAX_VALUE;
            events.put(version.timestamp, version);

            // Building/way geometry can change when one of its nodes changes even
            // if the way itself was not edited. Add those events for building ways.
            if (version.visible && version.candidate && version.nodeIds != null
                    && version.rec != null && "building".equals(version.rec.type)) {
                for (long nodeId : version.nodeIds) {
                    for (long nodeTimestamp : nodeVersionTimestamps(nodeId, version.timestamp, nextTimestamp, nodeVersionDb)) {
                        events.putIfAbsent(nodeTimestamp, version);
                    }
                }
            }
        }

        List<HistoryEntry> timeline = new ArrayList<>();
        HistoryEntry current = null;

        for (Map.Entry<Long, PoiVersionRec> event : events.entrySet()) {
            long timestamp = event.getKey();
            PoiVersionRec version = event.getValue();
            if (!version.visible || !version.candidate) {
                if (current != null) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = null;
                }
                continue;
            }

            ResolvedPoiState state = buildHistoricalPoiState(version, timestamp, nodeVersionDb);
            if (state == null) {
                if (current != null) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = null;
                }
                continue;
            }

            HistoryEntry next = new HistoryEntry(timestamp, 0L, version.version,
                    state.lat, state.lon, state.type, state.subtype, state.names,
                    state.address, List.of(), state.geometry);

            if (current == null) {
                current = next;
            } else if (isSignificantPoiChange(current, next)) {
                timeline.add(current.withValidity(current.validFrom(), timestamp));
                current = next;
            }
            // Identical/minor edits keep the existing open interval.
        }
        if (current != null) {
            timeline.add(current);
        }
        if (timeline.isEmpty()) {
            return;
        }

        if (kind == 'W' && timeline.stream().anyMatch(e -> "building".equals(e.type()))) {
            stats.incrementBuildingsExpected();
        }

        int maxEntries = config.getImportConfiguration().getHistoryMaxEntries();
        if (maxEntries > 0 && timeline.size() > maxEntries) {
            timeline = new ArrayList<>(timeline.subList(timeline.size() - maxEntries, timeline.size()));
        }

        HistoryEntry last = timeline.getLast();
        PoiIndexRec rec = new PoiIndexRec();
        rec.kind = kind;
        rec.id = id;
        rec.osmType = EntityKey.fromKind((char) kind);
        rec.lat = last.lat();
        rec.lon = last.lon();
        rec.type = last.type();
        rec.subtype = last.subtype();
        rec.names = toNameData(last.names());
        rec.street = last.address() != null ? last.address().street() : null;
        rec.houseNumber = last.address() != null ? last.address().houseNumber() : null;
        rec.postcode = last.address() != null ? last.address().postcode() : null;
        rec.city = last.address() != null ? last.address().city() : null;
        rec.country = last.address() != null ? last.address().country() : null;
        rec.validFrom = last.validFrom();
        rec.validTo = last.validTo();
        rec.version = last.version();
        rec.timeline = timeline;
        indexWriter.put(buildVersionedKey(kind, id, 0, 0), encodePoiIndexRec(rec));
    }

    private List<Long> nodeVersionTimestamps(long nodeId, long fromExclusive, long toExclusive,
                                             RocksDB nodeVersionDb) {
        if (toExclusive <= fromExclusive) return List.of();
        byte[] start = new byte[16];
        ByteBuffer.wrap(start).putLong(nodeId).putLong(fromExclusive + 1);
        List<Long> result = new ArrayList<>();
        try {
            RocksIterator it = threadIterator(historicalNodeTimelineIterator, nodeVersionDb);
            it.seek(start);
            while (it.isValid()) {
                byte[] key = it.key();
                ByteBuffer bb = ByteBuffer.wrap(key);
                long id = bb.getLong(0);
                long timestamp = bb.getLong(8);
                if (id != nodeId || timestamp >= toExclusive) break;
                result.add(timestamp);
                it.next();
            }
        } catch (Exception ignored) {
        }
        return result;
    }

    private ResolvedPoiState buildHistoricalPoiState(PoiVersionRec version, long timestamp, RocksDB nodeVersionDb) {
        PoiIndexRec rec = version.rec;
        if (rec == null) return null;
        if (version.nodeIds == null) {
            return new ResolvedPoiState((float) version.lat, (float) version.lon,
                    rec.type != null ? rec.type : "unknown",
                    rec.subtype != null ? rec.subtype : "",
                    toHistoryNames(rec.names), toHistoryAddress(rec),
                    null);
        }
        ResolvedGeometry geometry = resolveWayGeometryAt(version.nodeIds, timestamp, nodeVersionDb);
        if (geometry == null) return null;
        return new ResolvedPoiState(geometry.lat, geometry.lon,
                rec.type != null ? rec.type : "unknown",
                rec.subtype != null ? rec.subtype : "",
                toHistoryNames(rec.names), toHistoryAddress(rec), geometry.geometry);
    }

    private boolean isSignificantPoiChange(HistoryEntry previous, HistoryEntry next) {
        if (!Objects.equals(previous.type(), next.type())
                || !Objects.equals(previous.subtype(), next.subtype())) {
            return true;
        }
        if (HistorySignificance.namesChanged(previous.names(), next.names())) {
            return true;
        }
        if (HistorySignificance.addressChanged(previous.address(), next.address())) {
            return true;
        }
        double geometryTolerance = config.getImportConfiguration().getHistoryGeometryTolerance();
        if (previous.boundary() != null || next.boundary() != null) {
            return HistorySignificance.geometryChanged(previous.boundary(), next.boundary(), geometryTolerance);
        }
        return HistorySignificance.nodeMoved(previous.lat(), previous.lon(), next.lat(), next.lon(),
                config.getImportConfiguration().getHistoryNodeMoveThresholdMeters());
    }

    private ResolvedGeometry resolveWayGeometryAt(long[] nodeIds, long timestamp, RocksDB nodeVersionDb) {
        List<Coordinate> coords = resolveCoordinatesAt(nodeIds, timestamp, nodeVersionDb);
        if (coords == null || coords.size() < 3) return null;
        if (!coords.getFirst().equals2D(coords.getLast())) {
            coords.add(new Coordinate(coords.getFirst()));
        }
        if (coords.size() < 4) return null;
        try {
            LinearRing shell = GEOMETRY_FACTORY.createLinearRing(coords.toArray(new Coordinate[0]));
            org.locationtech.jts.geom.Geometry geometry = GEOMETRY_FACTORY.createPolygon(shell);
            if (!geometry.isValid()) {
                geometry = geometry.buffer(0);
            }
            if (geometry == null || geometry.isEmpty() || !geometry.isValid()) return null;
            EncodedGeometry encoded = GeometryCodec.encode(geometry);
            if (encoded == null) return null;
            Coordinate center = geometry.getEnvelopeInternal().centre();
            return new ResolvedGeometry(encoded, (float) center.y, (float) center.x);
        } catch (Exception e) {
            return null;
        }
    }

    private List<Coordinate> resolveCoordinatesAt(long[] nodeIds, long timestamp, RocksDB nodeVersionDb) {
        List<Coordinate> coords = new ArrayList<>(nodeIds.length);
        for (long nodeId : nodeIds) {
            NodeVersionRec node = resolveNodeAt(nodeId, timestamp, nodeVersionDb);
            if (node == null || !node.visible) return null;
            coords.add(new Coordinate(node.lon, node.lat));
        }
        return coords.size() >= 2 ? coords : null;
    }

    /**
     * Returns this thread's iterator for a version database, creating and registering it on first
     * use. The iterator is closed when the historical pass finishes.
     */
    private RocksIterator threadIterator(ThreadLocal<RocksIterator> holder, RocksDB db) {
        RocksIterator it = holder.get();
        if (it == null) {
            it = db.newIterator();
            holder.set(it);
            openHistoricalIterators.add(it);
        }
        return it;
    }

    private NodeVersionRec resolveNodeAt(long nodeId, long timestamp, RocksDB nodeVersionDb) {
        byte[] key = new byte[16];
        ByteBuffer.wrap(key).putLong(nodeId).putLong(timestamp);
        try {
            RocksIterator it = threadIterator(historicalNodeIterator, nodeVersionDb);
            it.seekForPrev(key);
            if (!it.isValid()) return null;
            byte[] found = it.key();
            if (ByteBuffer.wrap(found).getLong(0) != nodeId) return null;
            return decodeNodeVersionRec(it.value(), ByteBuffer.wrap(found).getLong(8));
        } catch (Exception e) {
            return null;
        }
    }

    private WayVersionRec resolveWayAt(long wayId, long timestamp, RocksDB wayVersionDb) {
        byte[] key = new byte[16];
        ByteBuffer.wrap(key).putLong(wayId).putLong(timestamp);
        try {
            RocksIterator it = threadIterator(historicalWayIterator, wayVersionDb);
            it.seekForPrev(key);
            if (!it.isValid()) return null;
            byte[] found = it.key();
            if (ByteBuffer.wrap(found).getLong(0) != wayId) return null;
            return decodeWayVersionRec(it.value(), wayId, ByteBuffer.wrap(found).getLong(8));
        } catch (Exception e) {
            return null;
        }
    }

    private void processAdministrativeBoundariesHistorical(RocksDB relVersionDb,
                                                           RocksDB nodeVersionDb,
                                                           RocksDB wayVersionDb,
                                                           RocksDB gridIndexDb,
                                                           RocksDB boundariesDb,
                                                           ImportStatistics stats) throws Exception {
        // Building one boundary is independent of the others, and cost varies by orders of
        // magnitude (a country with thousands of versions vs a small municipality). Schedule
        // individual relations, largest first, so the expensive ones start early and cannot end
        // up alone in a late id-range while every other worker is idle.
        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        int workerCount = Math.min(requestedThreads, 6);
        List<long[]> tasks = boundaryRelationTasks(relVersionDb);
        if (tasks.isEmpty()) {
            return;
        }
        int numWorkers = Math.min(workerCount, tasks.size());
        AtomicInteger nextTask = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numWorkers);

        try (ExecutorService executor = createExecutorService(numWorkers)) {
            for (int t = 0; t < numWorkers; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    try (RocksBatchWriter boundariesWriter = new RocksBatchWriter(boundariesDb, 500, stats);
                         RocksIterator it = relVersionDb.newIterator()) {
                        int index;
                        while ((index = nextTask.getAndIncrement()) < tasks.size()) {
                            processBoundaryRelation(it, tasks.get(index)[0], nodeVersionDb, wayVersionDb,
                                    gridIndexDb, boundariesWriter, stats);
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                                Kind.READ, null, "boundary-worker", e);
                    } finally {
                        stats.decrementActiveThreads();
                        latch.countDown();
                    }
                });
            }
            try {
                latch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Relation-member enclaves (e.g. Berlin inside Brandenburg) can only be subtracted once
        // every boundary geometry exists in the database.
        applyEnclaveHoles(relVersionDb, boundariesDb, stats);
    }

    /**
     * Subtracts inner relation members from their parent boundary. OSM models many enclaves as
     * {@code type=relation role=inner} members rather than inner ways; those holes are invisible
     * to the way-only ring builder and must be applied after all boundaries have been stored.
     */
    private void applyEnclaveHoles(RocksDB relVersionDb, RocksDB boundariesDb,
                                   ImportStatistics stats) throws Exception {
        Map<Long, long[]> enclavesByHost = new HashMap<>();
        try (RocksIterator it = relVersionDb.newIterator()) {
            it.seekToFirst();
            long currentId = Long.MIN_VALUE;
            RelRec latest = null;
            while (it.isValid()) {
                byte[] key = it.key();
                ByteBuffer bb = ByteBuffer.wrap(key);
                long id = bb.getLong(0);
                long timestamp = bb.getLong(8);
                if (id != currentId) {
                    if (latest != null && latest.innerRelations != null
                            && latest.innerRelations.length > 0) {
                        enclavesByHost.put(currentId, latest.innerRelations);
                    }
                    currentId = id;
                    latest = null;
                }
                RelVersionRec version = decodeRelVersionRec(it.value(), id, timestamp);
                if (version.visible && version.candidate && version.rec != null) {
                    latest = version.rec;
                }
                it.next();
            }
            if (latest != null && latest.innerRelations != null && latest.innerRelations.length > 0) {
                enclavesByHost.put(currentId, latest.innerRelations);
            }
        }
        if (enclavesByHost.isEmpty()) {
            return;
        }

        try (RocksBatchWriter writer = new RocksBatchWriter(boundariesDb, 100, stats)) {
            // A few passes handle nested relation enclaves (state > district > city).
            for (int pass = 0; pass < 3; pass++) {
                boolean changed = false;
                for (Map.Entry<Long, long[]> entry : enclavesByHost.entrySet()) {
                    changed |= subtractEnclaves(entry.getKey(), entry.getValue(), boundariesDb, writer, stats);
                }
                writer.flush();
                if (!changed) {
                    break;
                }
            }
        }
    }

    private boolean subtractEnclaves(long hostId,
                                     long[] enclaveIds,
                                     RocksDB boundariesDb,
                                     RocksBatchWriter writer,
                                     ImportStatistics stats) throws Exception {
        byte[] hostData = boundariesDb.get(s2Helper.longToByteArray(hostId));
        if (hostData == null) {
            return false;
        }
        List<BoundaryVersionData> hostTimeline = decodeStoredBoundary(hostData);
        if (hostTimeline.isEmpty()) {
            return false;
        }

        List<List<BoundaryVersionData>> enclaveTimelines = new ArrayList<>();
        for (long enclaveId : enclaveIds) {
            byte[] data = boundariesDb.get(s2Helper.longToByteArray(enclaveId));
            if (data != null) {
                List<BoundaryVersionData> timeline = decodeStoredBoundary(data);
                if (!timeline.isEmpty()) {
                    enclaveTimelines.add(timeline);
                }
            }
        }
        if (enclaveTimelines.isEmpty()) {
            return false;
        }

        boolean changed = false;
        List<BoundaryVersionData> updated = new ArrayList<>(hostTimeline.size());
        for (BoundaryVersionData version : hostTimeline) {
            org.locationtech.jts.geom.Geometry geometry = version.geometry();
            if (geometry != null) {
                try {
                    geometry = org.locationtech.jts.geom.util.GeometryFixer.fix(geometry);
                } catch (Exception ignored) {
                    // keep the original; difference below is still attempted
                }
            }
            List<org.locationtech.jts.geom.Geometry> holes = new ArrayList<>();
            for (List<BoundaryVersionData> enclaveTimeline : enclaveTimelines) {
                org.locationtech.jts.geom.Geometry hole = geometryActiveAt(enclaveTimeline, version.validFrom());
                if (hole != null && !hole.isEmpty()) {
                    try {
                        hole = org.locationtech.jts.geom.util.GeometryFixer.fix(hole);
                    } catch (Exception ignored) {
                        // use the original enclave geometry
                    }
                    holes.add(hole);
                }
            }
            if (!holes.isEmpty() && geometry != null) {
                try {
                    org.locationtech.jts.geom.Geometry union = holes.size() == 1
                            ? holes.getFirst()
                            : UnaryUnionOp.union(GEOMETRY_FACTORY.createGeometryCollection(
                                    holes.toArray(new org.locationtech.jts.geom.Geometry[0])));
                    org.locationtech.jts.geom.Geometry reduced;
                    try {
                        reduced = geometry.difference(union);
                    } catch (org.locationtech.jts.geom.TopologyException first) {
                        // Floating-point non-noded intersections are a known overlay robustness
                        // case. Retry on a fixed 1e-7 degree grid (OSM coordinate precision).
                        try {
                            reduced = org.locationtech.jts.operation.overlayng.OverlayNG.overlay(
                                    geometry, union,
                                    org.locationtech.jts.operation.overlayng.OverlayNG.DIFFERENCE,
                                    new org.locationtech.jts.geom.PrecisionModel(10_000_000));
                        } catch (Exception second) {
                            reduced = org.locationtech.jts.geom.util.GeometryFixer.fix(geometry)
                                    .difference(org.locationtech.jts.geom.util.GeometryFixer.fix(union));
                        }
                    }
                    org.locationtech.jts.geom.Geometry polygonal = polygonalPart(reduced);
                    if (polygonal != null && !polygonal.isEmpty()) {
                        // Clean the result so the stored geometry is valid for GEOS consumers too.
                        try {
                            polygonal = org.locationtech.jts.geom.util.GeometryFixer.fix(polygonal);
                        } catch (Exception ignored) {
                            polygonal = polygonal.buffer(0);
                        }
                        if (polygonal != null && !polygonal.isEmpty()) {
                            geometry = polygonal;
                            changed = true;
                        }
                    }
                } catch (Exception e) {
                    stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                            Kind.GEOMETRY, hostId, "subtract-relation-enclave", e);
                }
            }
            updated.add(new BoundaryVersionData(version.validFrom(), version.validTo(), version.version(),
                    version.level(), version.name(), version.code(), geometry));
        }

        if (changed) {
            // Drop the inscribed rectangle: it is computed from the outer shape and could sit
            // inside a new hole, which would make point containment return true there.
            writer.put(s2Helper.longToByteArray(hostId), serializeBoundary(hostId, updated, false));
        }
        return changed;
    }

    private List<BoundaryVersionData> decodeStoredBoundary(byte[] data) {
        Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
        List<BoundaryVersionData> timeline = new ArrayList<>(1 + boundary.historyLength());
        BoundaryVersion reusable = new BoundaryVersion();
        for (int i = 0; i < boundary.historyLength(); i++) {
            boundary.history(reusable, i);
            timeline.add(new BoundaryVersionData(reusable.validFrom(), reusable.validTo(),
                    reusable.version(), reusable.level(), reusable.name(), reusable.code(),
                    decodeFlatbufferGeometry(reusable.geometry())));
        }
        timeline.add(new BoundaryVersionData(boundary.validFrom(), boundary.validTo(),
                boundary.version(), boundary.level(), boundary.name(), boundary.code(),
                decodeFlatbufferGeometry(boundary.geometry())));
        return timeline;
    }

    private org.locationtech.jts.geom.Geometry decodeFlatbufferGeometry(
            com.dedicatedcode.paikka.flatbuffers.Geometry geometry) {
        if (geometry == null || geometry.dataLength() == 0) {
            return null;
        }
        byte[] data = new byte[geometry.dataLength()];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) geometry.data(i);
        }
        return GeometryCodec.decode((byte) geometry.format(), data);
    }

    private org.locationtech.jts.geom.Geometry geometryActiveAt(List<BoundaryVersionData> timeline,
                                                                long epochSeconds) {
        BoundaryVersionData selected = null;
        for (BoundaryVersionData version : timeline) {
            if (version.validFrom() <= epochSeconds) {
                selected = version;
            } else {
                break;
            }
        }
        if (selected == null) {
            selected = timeline.getFirst();
        }
        if (selected.validTo() != 0 && epochSeconds >= selected.validTo()) {
            return null;
        }
        return selected.geometry();
    }

    private void processBoundaryRelation(RocksIterator it,
                                         long osmId,
                                         RocksDB nodeVersionDb,
                                         RocksDB wayVersionDb,
                                         RocksDB gridIndexDb,
                                         RocksBatchWriter boundariesWriter,
                                         ImportStatistics stats) throws Exception {
        it.seek(entityVersionKeyStart(osmId));
        List<RelVersionRec> versions = new ArrayList<>();
        while (it.isValid()) {
            byte[] key = it.key();
            long id = ByteBuffer.wrap(key).getLong(0);
            if (id != osmId) {
                break;
            }
            versions.add(decodeRelVersionRec(it.value(), id, ByteBuffer.wrap(key).getLong(8)));
            it.next();
        }
        if (!versions.isEmpty()) {
            processBoundaryGroup(osmId, versions, nodeVersionDb, wayVersionDb,
                    gridIndexDb, boundariesWriter, stats);
        }
    }

    /**
     * Returns one task per relation, ordered by descending version count. Version count is a good
     * proxy for build cost, and longest-processing-time-first scheduling keeps the tail short.
     */
    private List<long[]> boundaryRelationTasks(RocksDB relVersionDb) throws Exception {
        List<long[]> tasks = new ArrayList<>();
        try (RocksIterator it = relVersionDb.newIterator()) {
            it.seekToFirst();
            long currentId = Long.MIN_VALUE;
            long count = 0;
            while (it.isValid()) {
                long id = ByteBuffer.wrap(it.key()).getLong(0);
                if (id != currentId) {
                    if (currentId != Long.MIN_VALUE) {
                        tasks.add(new long[]{currentId, count});
                    }
                    currentId = id;
                    count = 0;
                }
                count++;
                it.next();
            }
            if (currentId != Long.MIN_VALUE) {
                tasks.add(new long[]{currentId, count});
            }
        }
        tasks.sort((a, b) -> Long.compare(b[1], a[1]));
        return tasks;
    }

    private static byte[] entityVersionKeyStart(long id) {
        byte[] key = new byte[16];
        ByteBuffer.wrap(key).putLong(id).putLong(0L);
        return key;
    }

    private void processBoundaryGroup(long osmId,
                                      List<RelVersionRec> versions,
                                      RocksDB nodeVersionDb,
                                      RocksDB wayVersionDb,
                                      RocksDB gridIndexDb,
                                      RocksBatchWriter boundariesWriter,
                                      ImportStatistics stats) throws Exception {
        List<BoundaryVersionData> timeline = buildBoundaryTimeline(osmId, versions, nodeVersionDb, wayVersionDb, stats);
        storeBoundaryTimeline(osmId, timeline, boundariesWriter, gridIndexDb, stats);
        stats.incrementBoundariesProcessed();
    }

    private List<BoundaryVersionData> buildBoundaryTimeline(long osmId,
                                                            List<RelVersionRec> versions,
                                                            RocksDB nodeVersionDb,
                                                            RocksDB wayVersionDb,
                                                            ImportStatistics stats) {
        versions.sort(Comparator.comparingLong((RelVersionRec v) -> v.timestamp)
                .thenComparingInt(v -> v.version));

        BoundaryBuildContext context = new BoundaryBuildContext(osmId, nodeVersionDb, wayVersionDb, stats);
        for (RelVersionRec version : versions) {
            if (version.visible && version.candidate && version.rec != null) {
                context.ensureWays(version.rec);
            }
        }

        Map<Long, BoundaryEvent> events = buildBoundaryEvents(versions, context);

        int latestLevel = latestBoundaryLevel(versions);
        if (latestLevel <= 6) {
            // Country/state/region/county geometry is stable at hierarchy scale. Building and
            // storing thousands of near-identical historical states dominated this phase, so
            // large units are assembled once from their final state. Municipalities and
            // districts (level >= 7) keep full per-version history.
            return buildLatestOnlyBoundaryTimeline(osmId, context, events, latestLevel, stats);
        }

        List<BoundaryVersionData> timeline = new ArrayList<>();
        BoundaryVersionData current = null;
        BoundaryGeometryState state = new BoundaryGeometryState();
        double tolerance = config.getImportConfiguration().getHistoryGeometryTolerance();

        for (Map.Entry<Long, BoundaryEvent> eventEntry : events.entrySet()) {
            long timestamp = eventEntry.getKey();
            BoundaryEvent event = eventEntry.getValue();
            RelVersionRec version = event.relationVersion;

            if (!version.visible || !version.candidate || version.rec == null) {
                if (current != null) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = null;
                }
                state.clear();
                continue;
            }

            boolean geometryDirty = false;
            if (state.relationVersion != version.rec) {
                geometryDirty |= state.applyRelationVersion(version, timestamp, context);
            }
            geometryDirty |= state.applyWayChanges(event.changedOuterWays, timestamp, context, true);
            geometryDirty |= state.applyWayChanges(event.changedInnerWays, timestamp, context, false);

            if (!geometryDirty && current != null && state.geometry != null) {
                BoundaryVersionData next = new BoundaryVersionData(timestamp, 0L, version.version,
                        version.rec.level, version.rec.name, version.rec.code, state.geometry);
                if (boundaryChanged(current, next, tolerance)) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = next;
                }
            } else {
                org.locationtech.jts.geom.Geometry geometry = state.buildGeometry(context, timestamp);
                if (geometry == null || geometry.isEmpty()) {
                    if (current != null) {
                        timeline.add(current.withValidity(current.validFrom(), timestamp));
                        current = null;
                    }
                    state.geometry = null;
                    continue;
                }
                if (!geometry.isValid()) {
                    try {
                        geometry = geometry.buffer(0);
                    } catch (Exception ignored) {
                        geometry = null;
                    }
                }
                if (geometry == null || geometry.isEmpty() || !geometry.isValid()) {
                    continue;
                }
                geometry = geometrySimplificationService.simplifyByAdminLevel(geometry, version.rec.level);
                if (geometry == null || geometry.isEmpty()) continue;
                if (!geometry.isValid()) {
                    try {
                        geometry = geometry.buffer(0);
                    } catch (Exception ignored) {
                        geometry = null;
                    }
                }
                if (geometry == null || geometry.isEmpty()) continue;
                state.geometry = geometry;

                BoundaryVersionData next = new BoundaryVersionData(timestamp, 0L, version.version,
                        version.rec.level, version.rec.name, version.rec.code, geometry);
                if (current == null) {
                    current = next;
                } else if (boundaryChanged(current, next, tolerance)) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = next;
                }
            }
        }
        if (current != null) {
            timeline.add(current);
        }

        int maxEntries = config.getImportConfiguration().getHistoryMaxEntries();
        if (maxEntries > 0 && timeline.size() > maxEntries) {
            timeline = new ArrayList<>(timeline.subList(timeline.size() - maxEntries, timeline.size()));
        }
        return timeline;
    }

    private int latestBoundaryLevel(List<RelVersionRec> versions) {
        int level = Integer.MAX_VALUE;
        for (RelVersionRec version : versions) {
            if (version.visible && version.candidate && version.rec != null) {
                level = version.rec.level;
            }
        }
        return level;
    }

    /**
     * Builds a single state for a large administrative unit from its final members. This avoids
     * assembling (and indexing) thousands of nearly identical historical states; the hierarchy
     * resolves these levels from their latest geometry anyway.
     */
    private List<BoundaryVersionData> buildLatestOnlyBoundaryTimeline(long osmId,
                                                                      BoundaryBuildContext context,
                                                                      Map<Long, BoundaryEvent> events,
                                                                      int level,
                                                                      ImportStatistics stats) {
        BoundaryGeometryState state = new BoundaryGeometryState();
        long firstTimestamp = -1;
        long lastTimestamp = -1;
        RelVersionRec lastVisible = null;

        for (Map.Entry<Long, BoundaryEvent> eventEntry : events.entrySet()) {
            long timestamp = eventEntry.getKey();
            BoundaryEvent event = eventEntry.getValue();
            RelVersionRec version = event.relationVersion;
            if (!version.visible || !version.candidate || version.rec == null) {
                state.clear();
                lastVisible = null;
                firstTimestamp = -1;
                continue;
            }
            if (firstTimestamp < 0) {
                firstTimestamp = timestamp;
            }
            if (state.relationVersion != version.rec) {
                state.applyRelationVersion(version, timestamp, context);
            }
            state.applyWayChanges(event.changedOuterWays, timestamp, context, true);
            state.applyWayChanges(event.changedInnerWays, timestamp, context, false);
            // Only the final state is needed, so historical coordinate lists must not accumulate.
            context.clearCoordinateCache();
            lastTimestamp = timestamp;
            lastVisible = version;
        }

        if (lastVisible == null || state.relationVersion == null || lastTimestamp < 0) {
            return List.of();
        }
        org.locationtech.jts.geom.Geometry geometry = state.buildGeometry(context, lastTimestamp);
        geometry = prepareBoundaryGeometry(geometry, level);
        if (geometry == null) {
            return List.of();
        }
        long validFrom = firstTimestamp >= 0 ? firstTimestamp : lastTimestamp;
        return List.of(new BoundaryVersionData(validFrom, 0L, lastVisible.version, level,
                lastVisible.rec.name, lastVisible.rec.code, geometry));
    }

    private org.locationtech.jts.geom.Geometry prepareBoundaryGeometry(
            org.locationtech.jts.geom.Geometry geometry, int level) {
        if (geometry == null || geometry.isEmpty()) {
            return null;
        }
        if (!geometry.isValid()) {
            try {
                geometry = geometry.buffer(0);
            } catch (Exception e) {
                return null;
            }
        }
        if (geometry == null || geometry.isEmpty()) {
            return null;
        }
        geometry = geometrySimplificationService.simplifyByAdminLevel(geometry, level);
        if (geometry == null || geometry.isEmpty()) {
            return null;
        }
        // Douglas-Peucker can introduce ring self-intersections that JTS tolerates but GEOS
        // (and external consumers of the API) reject. These are large static boundaries, so
        // cleaning once per boundary is cheap.
        try {
            geometry = org.locationtech.jts.geom.util.GeometryFixer.fix(geometry);
        } catch (Exception e) {
            try {
                geometry = geometry.buffer(0);
            } catch (Exception ignored) {
                return null;
            }
        }
        return geometry == null || geometry.isEmpty() ? null : geometry;
    }

    private Map<Long, BoundaryEvent> buildBoundaryEvents(List<RelVersionRec> versions,
                                                         BoundaryBuildContext context) {
        Map<Long, BoundaryEvent> events = new TreeMap<>();
        for (int i = 0; i < versions.size(); i++) {
            RelVersionRec version = versions.get(i);
            long nextTimestamp = i + 1 < versions.size() ? versions.get(i + 1).timestamp : Long.MAX_VALUE;
            BoundaryEvent relationEvent = events.computeIfAbsent(version.timestamp,
                    _ -> new BoundaryEvent(version));
            relationEvent.relationVersion = version;
            if (!version.visible || !version.candidate || version.rec == null) {
                continue;
            }
            for (long wayId : version.rec.outer) {
                for (long wayTimestamp : context.geometryChangeTimestamps(wayId, version.timestamp, nextTimestamp)) {
                    events.computeIfAbsent(wayTimestamp, _ -> new BoundaryEvent(version))
                            .changedOuterWays.add(wayId);
                }
            }
            for (long wayId : version.rec.inner) {
                for (long wayTimestamp : context.geometryChangeTimestamps(wayId, version.timestamp, nextTimestamp)) {
                    events.computeIfAbsent(wayTimestamp, _ -> new BoundaryEvent(version))
                            .changedInnerWays.add(wayId);
                }
            }
        }
        return events;
    }

    private boolean boundaryChanged(BoundaryVersionData previous, BoundaryVersionData next, double tolerance) {
        if (previous.level() != next.level()
                || !Objects.equals(previous.name(), next.name())
                || !Objects.equals(previous.code(), next.code())) {
            return true;
        }
        return HistorySignificance.geometryChanged(previous.geometry(), next.geometry(), tolerance);
    }

    private boolean sameWayGeometry(WayVersionRec previous, WayVersionRec next) {
        if (previous == next) return true;
        if (previous == null || next == null) return false;
        return previous.visible == next.visible && Arrays.equals(previous.nodeIds, next.nodeIds);
    }

    private Set<Long> toSet(long[] ids) {
        Set<Long> result = new HashSet<>(Math.max(16, ids.length * 2));
        for (long id : ids) result.add(id);
        return result;
    }

    private void storeBoundaryTimeline(long osmId,
                                       List<BoundaryVersionData> timeline,
                                       RocksBatchWriter boundariesWriter,
                                       RocksDB gridIndexDb,
                                       ImportStatistics stats) throws Exception {
        if (timeline.isEmpty()) return;
        byte[] serialized = serializeBoundary(osmId, timeline, true);
        ArrayList<S2CellId> gridCells = boundaryGridCells(timeline, osmId, stats);
        if (gridCells != null && !gridCells.isEmpty()) {
            batchUpdateGridIndex(gridIndexDb, gridCells, osmId);
        }
        boundariesWriter.put(s2Helper.longToByteArray(osmId), serialized);
    }

    private byte[] serializeBoundary(long osmId, List<BoundaryVersionData> timeline, boolean computeMir) {
        BoundaryVersionData last = timeline.getLast();
        FlatBufferBuilder fbb = new FlatBufferBuilder(Math.max(1024, timeline.size() * 2048));

        int[] historyOffsets = new int[Math.max(0, timeline.size() - 1)];
        for (int i = 0; i < historyOffsets.length; i++) {
            historyOffsets[i] = serializeBoundaryVersion(fbb, timeline.get(i));
        }
        int historyVector = Boundary.createHistoryVector(fbb, historyOffsets);

        BoundaryBoxes boxes = boundaryBoxes(last.geometry(), computeMir);
        int nameOffset = fbb.createString(last.name() != null ? last.name() : "Unknown");
        int codeOffset = fbb.createString(last.code() != null ? last.code() : "");
        EncodedGeometry encoded = GeometryCodec.encode(last.geometry());
        int geomDataOffset = Geometry.createDataVector(fbb, encoded.data());
        int geomOffset = Geometry.createGeometry(fbb, geomDataOffset, encoded.format());

        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, osmId);
        Boundary.addLevel(fbb, last.level());
        Boundary.addName(fbb, nameOffset);
        Boundary.addCode(fbb, codeOffset);
        Boundary.addMinX(fbb, boxes.mbr().getMinX());
        Boundary.addMinY(fbb, boxes.mbr().getMinY());
        Boundary.addMaxX(fbb, boxes.mbr().getMaxX());
        Boundary.addMaxY(fbb, boxes.mbr().getMaxY());
        if (boxes.hasMir()) {
            Boundary.addMirMinX(fbb, boxes.mirMinX());
            Boundary.addMirMinY(fbb, boxes.mirMinY());
            Boundary.addMirMaxX(fbb, boxes.mirMaxX());
            Boundary.addMirMaxY(fbb, boxes.mirMaxY());
        }
        Boundary.addGeometry(fbb, geomOffset);
        Boundary.addValidFrom(fbb, last.validFrom());
        Boundary.addValidTo(fbb, last.validTo());
        Boundary.addVersion(fbb, last.version());
        Boundary.addHistory(fbb, historyVector);
        int root = Boundary.endBoundary(fbb);
        fbb.finish(root);
        return fbb.sizedByteArray();
    }

    private int serializeBoundaryVersion(FlatBufferBuilder fbb, BoundaryVersionData version) {
        BoundaryBoxes boxes = boundaryBoxes(version.geometry(), false);
        EncodedGeometry encoded = GeometryCodec.encode(version.geometry());
        int geomDataOffset = Geometry.createDataVector(fbb, encoded.data());
        int geomOffset = Geometry.createGeometry(fbb, geomDataOffset, encoded.format());
        int nameOffset = fbb.createString(version.name() != null ? version.name() : "Unknown");
        int codeOffset = fbb.createString(version.code() != null ? version.code() : "");
        BoundaryVersion.startBoundaryVersion(fbb);
        BoundaryVersion.addValidFrom(fbb, version.validFrom());
        BoundaryVersion.addValidTo(fbb, version.validTo());
        BoundaryVersion.addVersion(fbb, version.version());
        BoundaryVersion.addLevel(fbb, version.level());
        BoundaryVersion.addName(fbb, nameOffset);
        BoundaryVersion.addCode(fbb, codeOffset);
        BoundaryVersion.addMinX(fbb, boxes.mbr().getMinX());
        BoundaryVersion.addMinY(fbb, boxes.mbr().getMinY());
        BoundaryVersion.addMaxX(fbb, boxes.mbr().getMaxX());
        BoundaryVersion.addMaxY(fbb, boxes.mbr().getMaxY());
        if (boxes.hasMir()) {
            BoundaryVersion.addMirMinX(fbb, boxes.mirMinX());
            BoundaryVersion.addMirMinY(fbb, boxes.mirMinY());
            BoundaryVersion.addMirMaxX(fbb, boxes.mirMaxX());
            BoundaryVersion.addMirMaxY(fbb, boxes.mirMaxY());
        }
        BoundaryVersion.addGeometry(fbb, geomOffset);
        return BoundaryVersion.endBoundaryVersion(fbb);
    }

    private BoundaryBoxes boundaryBoxes(org.locationtech.jts.geom.Geometry geometry, boolean computeMir) {
        Envelope mbr = geometry.getEnvelopeInternal();
        boolean antimeridianCrossing = mbr.getWidth() > 180;
        double mirMinX = 0, mirMinY = 0, mirMaxX = 0, mirMaxY = 0;
        boolean hasMir = false;
        if (computeMir && !antimeridianCrossing) {
            try {
                MaximumInscribedCircle mic = new MaximumInscribedCircle(geometry, 0.00001);
                double radius = mic.getRadiusLine().getLength();
                if (radius > 0) {
                    Coordinate center = mic.getCenter().getCoordinate();
                    double offset = radius / Math.sqrt(2);
                    mirMinX = center.x - offset;
                    mirMinY = center.y - offset;
                    mirMaxX = center.x + offset;
                    mirMaxY = center.y + offset;
                    hasMir = true;
                }
            } catch (Exception ignored) {
            }
        }
        return new BoundaryBoxes(mbr, mirMinX, mirMinY, mirMaxX, mirMaxY, hasMir);
    }

    private void updateBoundaryGrid(org.locationtech.jts.geom.Geometry geometry, long osmId, RocksDB gridIndexDb) throws Exception {
        ArrayList<S2CellId> covering = gridCells(boundaryGridCovering(geometry, osmId, null));
        if (covering != null && !covering.isEmpty()) {
            batchUpdateGridIndex(gridIndexDb, covering, osmId);
        }
    }

    /**
     * The grid index maps cell -> boundary id and is not versioned; the boundary record itself
     * resolves the active version. Therefore the correct index entry is the union of every
     * retained historical geometry, not one write per timeline state.
     */
    private ArrayList<S2CellId> boundaryGridCells(List<BoundaryVersionData> timeline,
                                                  long osmId,
                                                  ImportStatistics stats) {
        Map<org.locationtech.jts.geom.Geometry, List<S2CellId>> cache = new IdentityHashMap<>();
        List<S2CellId> allCells = new ArrayList<>();
        for (BoundaryVersionData version : timeline) {
            org.locationtech.jts.geom.Geometry geometry = version.geometry();
            List<S2CellId> part = cache.get(geometry);
            if (part == null) {
                part = boundaryGridCovering(geometry, osmId, stats);
                if (part == null) {
                    part = List.of();
                }
                cache.put(geometry, part);
            }
            allCells.addAll(part);
        }
        return gridCells(allCells);
    }

    private ArrayList<S2CellId> gridCells(List<S2CellId> cells) {
        if (cells == null || cells.isEmpty()) return null;
        S2CellUnion union = new S2CellUnion();
        union.initFromCellIds(new ArrayList<>(cells));
        ArrayList<S2CellId> result = new ArrayList<>();
        union.denormalize(S2Helper.GRID_LEVEL, 1, result);
        return result;
    }

    private List<S2CellId> boundaryGridCovering(org.locationtech.jts.geom.Geometry geometry,
                                                long osmId,
                                                ImportStatistics stats) {
        if (geometry == null || geometry.isEmpty()) {
            return null;
        }
        Envelope envelope = geometry.getEnvelopeInternal();
        if (!Double.isFinite(envelope.getMinX()) || !Double.isFinite(envelope.getMinY())
                || !Double.isFinite(envelope.getMaxX()) || !Double.isFinite(envelope.getMaxY())
                || envelope.getWidth() > 360.001 || envelope.getHeight() > 180.001) {
            recordBoundaryGridError(osmId, stats, "boundary-grid-invalid-envelope",
                    "invalid envelope " + envelope);
            return null;
        }
        double area = geometry.getArea();
        if (!Double.isFinite(area) || area <= 0) {
            recordBoundaryGridError(osmId, stats, "boundary-grid-invalid-area",
                    "area=" + area + " envelope=" + envelope);
            return null;
        }

        // Prefer a covering of the actual polygon: it keeps the candidate lists at a cell small
        // (only boundaries that really cover it). If S2 conversion cannot represent the geometry,
        // fall back to the envelope, which is conservative and can never miss a cell.
        List<S2Polygon> s2Polygons = S2Geometry.toS2Polygons(geometry);
        if (!s2Polygons.isEmpty()) {
            List<S2CellId> covering = boundaryGridCovering(s2Polygons, S2Helper.GRID_LEVEL);
            if (covering != null) return covering;

            int fallbackLevel = Math.min(S2Helper.GRID_LEVEL, 10);
            covering = boundaryGridCovering(s2Polygons, fallbackLevel);
            if (covering != null) {
                return covering;
            }
        }

        S2LatLngRect bounds = S2LatLngRect.fromPointPair(
                S2LatLng.fromDegrees(envelope.getMinY(), envelope.getMinX()),
                S2LatLng.fromDegrees(envelope.getMaxY(), envelope.getMaxX()));
        List<S2CellId> covering = boundaryGridCovering(bounds, S2Helper.GRID_LEVEL);
        if (covering != null) {
            return covering;
        }

        int fallbackLevel = Math.min(S2Helper.GRID_LEVEL, 10);
        covering = boundaryGridCovering(bounds, fallbackLevel);
        if (covering == null) {
            recordBoundaryGridError(osmId, stats, "boundary-grid-too-large",
                    "covering exceeds " + MAX_BOUNDARY_GRID_CELLS + " level-12 cells, area=" + area
                            + " envelope=" + envelope);
        }
        return covering;
    }

    private List<S2CellId> boundaryGridCovering(S2LatLngRect bounds, int maxLevel) {
        S2RegionCoverer coverer = S2RegionCoverer.builder()
                .setMinLevel(0)
                .setMaxLevel(maxLevel)
                .setMaxCells(BOUNDARY_GRID_COVERER_MAX_CELLS)
                .build();
        ArrayList<S2CellId> covering = new ArrayList<>();
        coverer.getCovering(bounds, covering);

        long estimatedCells = 0;
        for (S2CellId cell : covering) {
            int level = Math.min(cell.level(), S2Helper.GRID_LEVEL);
            estimatedCells += 1L << (2 * (S2Helper.GRID_LEVEL - level));
            if (estimatedCells > MAX_BOUNDARY_GRID_CELLS) {
                return null;
            }
        }
        return covering;
    }

    private List<S2CellId> boundaryGridCovering(List<S2Polygon> polygons, int maxLevel) {
        // minLevel=0 lets maxCells bound the coverer's work. The result is expanded back to
        // GRID_LEVEL afterwards, so a pathological geometry cannot make the coverer allocate
        // millions of cells before it can be rejected.
        S2RegionCoverer coverer = S2RegionCoverer.builder()
                .setMinLevel(0)
                .setMaxLevel(maxLevel)
                .setMaxCells(BOUNDARY_GRID_COVERER_MAX_CELLS)
                .build();
        List<S2CellId> covering = new ArrayList<>();
        for (S2Polygon polygon : polygons) {
            ArrayList<S2CellId> partList = new ArrayList<>();
            coverer.getCovering(polygon, partList);

            long estimatedCells = 0;
            for (S2CellId cell : partList) {
                int level = Math.min(cell.level(), S2Helper.GRID_LEVEL);
                estimatedCells += 1L << (2 * (S2Helper.GRID_LEVEL - level));
                if (estimatedCells > MAX_BOUNDARY_GRID_CELLS) {
                    return null;
                }
            }
            covering.addAll(partList);
        }
        return covering;
    }

    private void recordBoundaryGridError(long osmId, ImportStatistics stats, String operation, String message) {
        if (stats != null) {
            stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES, Kind.GEOMETRY,
                    osmId, operation, new IllegalStateException(message));
        } else {
            System.err.printf("Skipping boundary grid for %d: %s%n", osmId, message);
        }
    }

    private void processBuildingBoundariesHistorical(RocksDB poiIndexDb,
                                                      RocksDB appendBuildingDb,
                                                      ImportStatistics stats) {
        AtomicReference<Map<Long, List<BuildingData>>> shardBufferRef = new AtomicReference<>(new ConcurrentHashMap<>());
        Runnable flushTask = () -> {
            try {
                Map<Long, List<BuildingData>> bufferToFlush = shardBufferRef.getAndSet(new ConcurrentHashMap<>());
                if (!bufferToFlush.isEmpty()) {
                    writeBuildingShardBatchAppendOnly(bufferToFlush, appendBuildingDb, stats);
                }
            } catch (Exception e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.STORE, null, "flush-history-building-append-batch", e);
            }
        };
        try (PeriodicFlusher _ = PeriodicFlusher.start("history-building-shard-flush", 5, 5, flushTask);
             RocksIterator it = poiIndexDb.newIterator()) {
            stats.incrementActiveThreads();
            // POI index keys are ordered N... then W...; skip node records entirely.
            it.seek(new byte[]{'W'});
            while (it.isValid()) {
                byte[] key = it.key();
                if (key[0] == 'W') {
                    long wayId = bytesToLong(key, 1);
                    PoiIndexRec rec = decodePoiIndexRec(it.value());
                    List<HistoryEntry> buildingTimeline = new ArrayList<>();
                    if (rec.timeline != null) {
                        double geometryTolerance = config.getImportConfiguration().getHistoryGeometryTolerance();
                        HistoryEntry previous = null;
                        for (HistoryEntry entry : rec.timeline) {
                            if (!"building".equals(entry.type()) || entry.boundary() == null
                                    || entry.boundary().isEmpty()) {
                                continue;
                            }
                            if (previous == null) {
                                buildingTimeline.add(entry);
                                previous = entry;
                            } else if (!Objects.equals(previous.subtype(), entry.subtype())
                                    || HistorySignificance.geometryChanged(previous.boundary(), entry.boundary(),
                                    geometryTolerance)) {
                                buildingTimeline.add(entry);
                                previous = entry;
                            } else {
                                HistoryEntry merged = previous.withValidity(previous.validFrom(), entry.validTo());
                                buildingTimeline.set(buildingTimeline.size() - 1, merged);
                                previous = merged;
                            }
                        }
                    }
                    if (!buildingTimeline.isEmpty()) {
                        Set<Long> shardIds = new LinkedHashSet<>();
                        for (HistoryEntry entry : buildingTimeline) {
                            shardIds.add(s2Helper.getShardId(entry.lat(), entry.lon()));
                        }
                        HistoryEntry last = buildingTimeline.getLast();
                        BuildingData data = new BuildingData(wayId, last.subtype(), null, last.boundary(),
                                s2Helper.getShardId(last.lat(), last.lon()), buildingTimeline, shardIds);
                        Map<Long, List<BuildingData>> buffer = shardBufferRef.get();
                        for (long shardId : shardIds) {
                            buffer.computeIfAbsent(shardId, _ -> new CopyOnWriteArrayList<>()).add(data);
                        }
                        stats.incrementBuildingsProcessed();
                    }
                }
                it.next();
            }
            flushTask.run();
        } finally {
            stats.decrementActiveThreads();
        }
    }

    private void pass2PoiShardingHistorical(RocksDB appendDb,
                                            RocksDB boundariesDb,
                                            RocksDB poiIndexDb,
                                            RocksDB gridIndexDb,
                                            ImportStatistics stats) {
        AtomicReference<Map<Long, List<PoiData>>> shardBufferRef = new AtomicReference<>(new ConcurrentHashMap<>());
        Object flushLock = new Object();
        Runnable flushTask = () -> {
            try {
                Map<Long, List<PoiData>> bufferToFlush;
                synchronized (flushLock) {
                    bufferToFlush = shardBufferRef.getAndSet(new ConcurrentHashMap<>());
                }
                if (!bufferToFlush.isEmpty()) {
                    writeShardBatchAppendOnly(bufferToFlush, appendDb, stats);
                }
            } catch (Exception e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.STORE, null, "flush-history-append-batch", e);
            }
        };

        // Boundaries are shared across threads: the raw timeline cache is large enough for a
        // country-wide hierarchy, and the decoded S2 cache is weighted so heavy country polygons
        // cannot exhaust the heap.
        com.github.benmanes.caffeine.cache.Cache<Long, HierarchyCache.CachedBoundary> boundaryCache =
                HierarchyCache.newBoundaryCache(10_000);
        com.github.benmanes.caffeine.cache.Cache<HierarchyCache.BoundaryVersionKey, List<com.google.common.geometry.S2Polygon>> decodedCache =
                HierarchyCache.newDecodedCache(2_000_000L);

        int numReaders = Math.max(1, config.getImportConfiguration().getThreads());
        int numChunks = numReaders * 8;
        int localBufferSize = 250;

        try (PeriodicFlusher _ = PeriodicFlusher.start("history-shard-buffer-flush", 5, 5, flushTask)) {
            long totalRecords = 0;
            try (RocksIterator it = poiIndexDb.newIterator()) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    totalRecords++;
                }
            }
            stats.setPoiIndexTotal(totalRecords);
            numReaders = (int) Math.min(numReaders, Math.max(1, totalRecords));
            numChunks = (int) Math.min(numChunks, Math.max(1, totalRecords));

            long step = Math.max(1, totalRecords / numChunks);
            List<byte[]> splitKeys = new ArrayList<>();
            try (RocksIterator it = poiIndexDb.newIterator()) {
                long i = 0;
                for (it.seekToFirst(); it.isValid() && splitKeys.size() < numChunks; it.next(), i++) {
                    if (i % step == 0) splitKeys.add(it.key().clone());
                }
            }
            splitKeys.add(null);

            int chunkCount = Math.max(1, splitKeys.size() - 1);
            AtomicInteger nextChunk = new AtomicInteger(0);
            CountDownLatch latch = new CountDownLatch(numReaders);
            try (ExecutorService executor = createExecutorService(numReaders)) {
                for (int t = 0; t < numReaders; t++) {
                    executor.submit(() -> {
                        stats.incrementActiveThreads();
                        HierarchyCache hierarchyCache = new HierarchyCache(boundariesDb, gridIndexDb, s2Helper,
                                boundaryCache, decodedCache);
                        Map<Long, List<PoiData>> localBuffer = new HashMap<>();
                        try (RocksIterator it = poiIndexDb.newIterator()) {
                            int chunk;
                            while ((chunk = nextChunk.getAndIncrement()) < chunkCount) {
                                byte[] startKey = splitKeys.get(chunk);
                                byte[] endKey = (chunk + 1 < splitKeys.size()) ? splitKeys.get(chunk + 1) : null;
                                processHistoricalPoiChunk(it, startKey, endKey, hierarchyCache,
                                        localBuffer, localBufferSize, shardBufferRef, flushLock, stats);
                            }
                        } catch (Exception e) {
                            stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.READ, null,
                                    "poi-history-reader", e);
                        } finally {
                            stats.decrementActiveThreads();
                            latch.countDown();
                        }
                    });
                }
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            stats.setPoiIndexRecReadDone();
            flushTask.run();
        }
    }

    private void processHistoricalPoiChunk(RocksIterator it,
                                           byte[] startKey,
                                           byte[] endKey,
                                           HierarchyCache hierarchyCache,
                                           Map<Long, List<PoiData>> localBuffer,
                                           int localBufferSize,
                                           AtomicReference<Map<Long, List<PoiData>>> shardBufferRef,
                                           Object flushLock,
                                           ImportStatistics stats) {
        if (startKey == null) {
            it.seekToFirst();
        } else {
            it.seek(startKey);
        }
        int localCount = 0;
        while (it.isValid()) {
            byte[] key = it.key();
            if (endKey != null && Arrays.compareUnsigned(key, endKey) >= 0) {
                break;
            }
            byte kind = key[0];
            long id = bytesToLong(key, 1);
            stats.incrementPoiIndexRecRead();
            PoiIndexRec rec = decodePoiIndexRec(it.value());
            rec.kind = kind;
            rec.id = id;
            if (rec.timeline != null && !rec.timeline.isEmpty()) {
                List<HistoryEntry> resolvedTimeline = new ArrayList<>(rec.timeline.size());
                for (HistoryEntry entry : rec.timeline) {
                    List<HierarchyCache.SimpleHierarchyItem> hierarchy =
                            (Float.isFinite(entry.lat()) && Float.isFinite(entry.lon()))
                                    ? hierarchyCache.resolve(entry.lon(), entry.lat(), entry.validFrom())
                                    : List.of();
                    resolvedTimeline.add(new HistoryEntry(entry.validFrom(), entry.validTo(), entry.version(),
                            entry.lat(), entry.lon(), entry.type(), entry.subtype(), entry.names(),
                            entry.address(), toHistoryHierarchy(hierarchy), entry.boundary()));
                }
                HistoryEntry last = resolvedTimeline.getLast();
                PoiData data = new PoiData(id, last.lat(), last.lon(), last.type(), last.subtype(),
                        toNameData(last.names()), toAddressData(last.address()), toSimpleHierarchy(last.hierarchy()),
                        last.boundary(), rec.osmType, resolvedTimeline);
                Set<Long> shardIds = new LinkedHashSet<>();
                for (HistoryEntry entry : resolvedTimeline) {
                    if (Float.isFinite(entry.lat()) && Float.isFinite(entry.lon())) {
                        shardIds.add(s2Helper.getShardId(entry.lat(), entry.lon()));
                    }
                }
                if (!shardIds.isEmpty()) {
                    for (long shardId : shardIds) {
                        localBuffer.computeIfAbsent(shardId, _ -> new ArrayList<>()).add(data);
                    }
                    localCount++;
                }
            }
            stats.incrementPoisProcessed(1);
            if (localCount >= localBufferSize) {
                mergeShardBuffer(localBuffer, shardBufferRef, flushLock);
                localCount = 0;
            }
            it.next();
        }
        mergeShardBuffer(localBuffer, shardBufferRef, flushLock);
    }

    private static void mergeShardBuffer(Map<Long, List<PoiData>> localBuffer,
                                         AtomicReference<Map<Long, List<PoiData>>> shardBufferRef,
                                         Object flushLock) {
        if (localBuffer.isEmpty()) return;
        synchronized (flushLock) {
            Map<Long, List<PoiData>> current = shardBufferRef.get();
            localBuffer.forEach((shardId, pois) ->
                    current.computeIfAbsent(shardId, _ -> new ArrayList<>()).addAll(pois));
        }
        localBuffer.clear();
    }

    private void writeMetadataFile(List<Path> pbfFiles, Path dataDirectory) throws IOException {
        Path metadataPath = dataDirectory.resolve("paikka_metadata.json");
        Instant now = Instant.now();
        String importTimestamp = DateTimeFormatter.ISO_INSTANT.format(now);
        String dataVersion = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(now);
        ObjectMapper objectMapper = new ObjectMapper();
        PaikkaMetadata metadata = new PaikkaMetadata(importTimestamp, dataVersion, pbfFiles.stream().map(path -> path.getFileName().toString()).toList(), S2Helper.GRID_LEVEL, version, GeometryCodec.FORMAT_NAME,
                config.getImportConfiguration().isHistoryEnabled(), config.getImportConfiguration().isHistoryEnabled() ? 1 : 0);

        objectMapper.writeValue(metadataPath.toFile(), metadata);
        System.out.println("\n\033[1;32mMetadata file written to: " + metadataPath + "\033[0m");
    }

    private void indexBoundaryMemberWays(Path pbfFile,
                                         RocksDB neededBoundaryWaysDb,
                                         RocksDB wayIndexDb,
                                         RocksDB neededNodesDb,
                                         ImportStatistics stats) throws Exception {
        stats.resetBoundaryPhaseEntitiesRead();
        final byte[] ONE = new byte[]{1};
        try (RocksBatchWriter wayWriter = new RocksBatchWriter(wayIndexDb, 10_000, stats);
             RocksBatchWriter neededWriter = new RocksBatchWriter(neededNodesDb, 500_000, stats)) {

            withPbfIterator(pbfFile, iterator -> {

                while (iterator.hasNext()) {
                    EntityContainer container = iterator.next();
                    stats.incrementBoundaryPhaseEntitiesRead();
                    if (container.getType() != EntityType.Way) continue;

                    OsmWay way = (OsmWay) container.getEntity();
                    byte[] wayKey = s2Helper.longToByteArray(way.getId());

                    // Only process ways that are needed AND not already indexed
                    if (neededBoundaryWaysDb.get(wayKey) == null) continue;
                    if (wayIndexDb.get(wayKey) != null) { continue; }
                    int n = way.getNumberOfNodes();
                    long[] nodeIds = new long[n];
                    for (int j = 0; j < n; j++) {
                        long nid = way.getNodeId(j);
                        nodeIds[j] = nid;
                        neededWriter.put(s2Helper.longToByteArray(nid), ONE);
                    }
                    wayWriter.put(wayKey, s2Helper.longArrayToByteArray(nodeIds));
                    stats.incrementBoundaryWaysProcessed();
                }
            });

            wayWriter.flush();
            neededWriter.flush();
        }
    }

    private void pass1DiscoveryAndIndexing(Path pbfFile, RocksDB wayIndexDb, RocksDB boundaryWayIndexDb, RocksDB neededNodesDb, RocksDB relIndexDb, RocksDB poiIndexDb, ImportStatistics stats) throws Exception {

        final byte[] ONE = new byte[]{1};
        try (RocksBatchWriter wayWriter = new RocksBatchWriter(wayIndexDb, 10_000, stats);
             RocksBatchWriter boundaryWayWriter = new RocksBatchWriter(boundaryWayIndexDb, 10_000, stats);
             RocksBatchWriter neededWriter = new RocksBatchWriter(neededNodesDb, 500_000, stats);
             RocksBatchWriter relWriter = new RocksBatchWriter(relIndexDb, 2_000, stats);
             RocksBatchWriter poiWriter = new RocksBatchWriter(poiIndexDb, 20_000, stats)) {

            withPbfIterator(pbfFile, iterator -> {
                while (iterator.hasNext()) {
                    EntityContainer container = iterator.next();
                    stats.incrementEntitiesRead();
                    EntityType type = container.getType();
                    try {
                        if (type == EntityType.Node) {
                            OsmNode node = (OsmNode) container.getEntity();
                            boolean isAddressNode = hasAddressTags(node);

                            if (isPoi(node) || isAddressNode) {
                                PoiIndexRec rec = buildPoiIndexRecFromEntity(node);
                                rec.lat = node.getLatitude();
                                rec.lon = node.getLongitude();
                                byte[] key = buildPoiKey((byte) 'N', node.getId());
                                poiWriter.put(key, encodePoiIndexRec(rec));
                                neededWriter.put(s2Helper.longToByteArray(node.getId()), ONE);
                                stats.incrementNodesFound();
                                if (isAddressNode) {
                                    stats.incrementAddressNodesFound();
                                }
                            }

                        } else if (type == EntityType.Way) {
                            OsmWay way = (OsmWay) container.getEntity();
                            boolean isPoi = isPoi(way);
                            boolean isAdmin = isAdministrativeBoundaryWay(way);

                            if (isPoi || isAdmin) {
                                stats.incrementWaysProcessed();
                                int n = way.getNumberOfNodes();
                                long[] nodeIds = new long[n];
                                for (int j = 0; j < n; j++) {
                                    long nid = way.getNodeId(j);
                                    nodeIds[j] = nid;
                                    neededWriter.put(s2Helper.longToByteArray(nid), ONE);
                                }
                                wayWriter.put(s2Helper.longToByteArray(way.getId()),
                                              s2Helper.longArrayToByteArray(nodeIds));

                                if (isPoi) {
                                    PoiIndexRec rec = buildPoiIndexRecFromEntity(way);
                                    byte[] key = buildPoiKey((byte) 'W', way.getId());
                                    poiWriter.put(key, encodePoiIndexRec(rec));
                                    if ("building".equals(rec.type)) {
                                        stats.incrementBuildingsFound();
                                    }
                                }
                            }
                        } else if (type == EntityType.Relation) {
                            OsmRelation relation = (OsmRelation) container.getEntity();
                            if (isAdministrativeBoundary(relation)) {
                                stats.incrementRelationsFound();
                                RelRec rec = buildRelRec(relation);
                                relWriter.put(s2Helper.longToByteArray(relation.getId()), encodeRelRec(rec));
                                for (long wid : rec.outer) {
                                    boundaryWayWriter.put(s2Helper.longToByteArray(wid), ONE);
                                }
                                for (long wid : rec.inner) {
                                    boundaryWayWriter.put(s2Helper.longToByteArray(wid), ONE);
                                }

                            }
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.SCAN_PBF_STRUCTURE, Kind.STORE, safeEntityId(container), "pass1-indexing", e);
                    }
                }
            });

            wayWriter.flush();
            neededWriter.flush();
            relWriter.flush();
            poiWriter.flush();
        }
    }

    private void pass2PoiShardingFromIndex(RocksDB nodeCache,
                                           RocksDB wayIndexDb,
                                           RocksDB appendDb,
                                           RocksDB boundariesDb,
                                           RocksDB poiIndexDb,
                                           RocksDB gridIndexDb,
                                           ImportStatistics stats) throws Exception {
        AtomicReference<Map<Long, List<PoiData>>> shardBufferRef = new AtomicReference<>(new ConcurrentHashMap<>());
        Runnable flushTask = () -> {
            try {
                Map<Long, List<PoiData>> bufferToFlush = shardBufferRef.getAndSet(new ConcurrentHashMap<>());
                if (!bufferToFlush.isEmpty()) {
                    writeShardBatchAppendOnly(bufferToFlush, appendDb, stats);
                }
            } catch (Exception e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.STORE, null, "flush-append-batch", e);
            }
        };

        try (PeriodicFlusher _ = PeriodicFlusher.start("shard-buffer-flush", 5, 5, flushTask)) {
            int numReaders = Math.max(1, config.getImportConfiguration().getThreads());
            int chunkSize = config.getImportConfiguration().getChunkSize();
            int localPoiBufferSize = 10_000;

            int queueBatches = Math.max(2, numReaders * 2);
            BlockingQueue<List<PoiQueueItem>> queue = new LinkedBlockingQueue<>(queueBatches);
            stats.setQueueCapacity((long) queueBatches * POI_EMIT_BATCH_SIZE);
            stats.resetQueueItems();

            CountDownLatch latch = new CountDownLatch(numReaders);

            try (ExecutorService executor = createExecutorService(numReaders); ReadOptions ro = new ReadOptions().setReadaheadSize(8 * 1024 * 1024)) {
                com.github.benmanes.caffeine.cache.Cache<Long, HierarchyCache.CachedBoundary> globalBoundaryCache =
                        HierarchyCache.newBoundaryCache(10_000);
                com.github.benmanes.caffeine.cache.Cache<HierarchyCache.BoundaryVersionKey, List<com.google.common.geometry.S2Polygon>> globalDecodedCache =
                        HierarchyCache.newDecodedCache(2_000_000L);
                ThreadLocal<HierarchyCache> hierarchyCacheThreadLocal = ThreadLocal.withInitial(() ->
                        new HierarchyCache(boundariesDb, gridIndexDb, s2Helper,
                                globalBoundaryCache, globalDecodedCache));

                stats.setCurrentPhase(6, "1.5: Preparing POI Sharding");
                long total = 0;
                try (RocksIterator it = poiIndexDb.newIterator(ro)) {
                    for (it.seekToFirst(); it.isValid(); it.next()) {
                        total++;
                        stats.incrementPoiIndexEntriesScanned();
                    }
                }
                stats.setPoiIndexTotal(total);

                stats.setCurrentPhase(7, "2.1: Processing POIs & Sharding");
                long step = Math.max(1, total / numReaders);
                List<byte[]> splitKeys = new ArrayList<>();
                try (RocksIterator it = poiIndexDb.newIterator(ro)) {
                    long i = 0;
                    for (it.seekToFirst(); it.isValid() && splitKeys.size() < numReaders; it.next(), i++) {
                        if (i % step == 0) splitKeys.add(it.key().clone());
                    }
                }
                splitKeys.add(null);
                List<Thread> readerThreads = new ArrayList<>(numReaders);
                for (int t = 0; t < numReaders; t++) {
                    final byte[] startKey = splitKeys.get(t);
                    final byte[] endKey = (t + 1 < splitKeys.size()) ? splitKeys.get(t + 1) : null;
                    Thread readerThread = Thread.ofVirtual().name("PoiReader-" + t).start(() -> {
                        List<PoiQueueItem> chunk = new ArrayList<>(chunkSize);

                        try (RocksIterator it = poiIndexDb.newIterator(ro)) {
                            it.seek(startKey);
                            while (it.isValid()) {
                                byte[] key = it.key();
                                if (endKey != null && Arrays.compareUnsigned(key, endKey) >= 0) {
                                    break;
                                }
                                byte[] value = it.value();
                                byte kind = key[0];
                                long id = bytesToLong(key, 1);
                                PoiIndexRec rec = decodePoiIndexRec(value);
                                stats.incrementPoiIndexRecRead();
                                rec.kind = kind;
                                rec.id = id;

                                byte[] cacheWayNodes = null;
                                if (Double.isNaN(rec.lat) && kind == 'W') {
                                    cacheWayNodes = resolveWayCenter(rec, nodeCache, wayIndexDb, stats);
                                }

                                if (!Double.isNaN(rec.lat) && !Double.isNaN(rec.lon)) {
                                    PoiQueueItem item = new PoiQueueItem(rec, S2CellId.fromLatLng(S2LatLng.fromDegrees(rec.lat, rec.lon)).id(), cacheWayNodes);
                                    chunk.add(item);
                                }

                                if (chunk.size() >= chunkSize) {
                                    sortAndEmitChunk(chunk, queue, stats);
                                    chunk.clear();
                                }

                                it.next();
                            }

                            // Emit remaining items
                            if (!chunk.isEmpty()) {
                                sortAndEmitChunk(chunk, queue, stats);
                                chunk.clear();
                            }

                        } catch (Exception e) {
                            stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.READ, null, "poi-reader", e);
                        }
                    });
                    readerThreads.add(readerThread);

                }

                for (int i = 0; i < numReaders; i++) {
                    executor.submit(() -> {
                        stats.incrementActiveThreads();
                        final GeometryFactory geometryFactory = new GeometryFactory();
                        final HierarchyCache hierarchyCache = hierarchyCacheThreadLocal.get();
                        final Map<Long, List<PoiData>> localShardBuffer = new HashMap<>();
                        int localPoiCount = 0;
                        try {
                            while (true) {
                                List<PoiQueueItem> batch = queue.take();
                                stats.addQueueItems(-batch.size());
                                if (batch.isEmpty()) break;
                                int localCount = batch.size();
                                for (PoiQueueItem item : batch) {
                                    try {
                                        PoiIndexRec rec = item.rec;
                                        double lat = rec.lat;
                                        double lon = rec.lon;
                                        EncodedGeometry boundary = null;

                                        if (rec.kind == 'W' && !"building".equals(rec.type)) {
                                            List<Coordinate> coords = buildCoordinatesFromWay(nodeCache, item.cachedWayNodes);
                                            if (coords != null && coords.size() >= 3) {
                                                if (!coords.getFirst().equals2D(coords.getLast())) {
                                                    coords.add(new Coordinate(coords.getFirst()));
                                                }
                                                if (coords.size() >= 4) {
                                                    LinearRing shell = geometryFactory.createLinearRing(coords.toArray(new Coordinate[0]));
                                                    Polygon poly = geometryFactory.createPolygon(shell);
                                                    if (poly.isValid()) {
                                                        boundary = GeometryCodec.encode(poly);
                                                    }
                                                }
                                            }
                                        }

                                        List<HierarchyCache.SimpleHierarchyItem> hierarchy = hierarchyCache.resolve(lon, lat);

                                        PoiData poiData = createPoiDataFromIndex(rec, lat, lon, hierarchy, boundary);
                                        localShardBuffer.computeIfAbsent(s2Helper.getShardId(lat, lon), _ -> new ArrayList<>()).add(poiData);
                                    } catch (Exception e) {
                                        stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.READ, null, "poi-reader", e);
                                    }
                                    localPoiCount++;
                                }
                                stats.incrementPoisProcessed(localCount);
                                if (localPoiCount > localPoiBufferSize) {
                                    Map<Long, List<PoiData>> currentActiveBuffer = shardBufferRef.get();
                                    localShardBuffer.forEach((shardId, poiList) -> currentActiveBuffer.computeIfAbsent(shardId, _ -> new CopyOnWriteArrayList<>()).addAll(poiList));
                                    localShardBuffer.clear();
                                    localPoiCount = 0;
                                }
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            Map<Long, List<PoiData>> currentActiveBuffer = shardBufferRef.get();
                            localShardBuffer.forEach((shardId, poiList) -> currentActiveBuffer.computeIfAbsent(shardId, _ -> new CopyOnWriteArrayList<>()).addAll(poiList));
                            localShardBuffer.clear();
                            hierarchyCacheThreadLocal.remove();
                            stats.decrementActiveThreads();
                            latch.countDown();
                        }
                    });
                }
                for (Thread reader : readerThreads) {
                    try {
                        reader.join();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
                for (int i = 0; i < numReaders; i++) {
                    try {
                        queue.put(Collections.emptyList());
                        stats.setPoiIndexRecReadDone();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                latch.await();
            }
            flushTask.run();
        }
    }

    private void sortAndEmitChunk(List<PoiQueueItem> chunk, BlockingQueue<List<PoiQueueItem>> queue, ImportStatistics stats) throws InterruptedException {
        chunk.sort((a, b) -> Long.compareUnsigned(a.s2SortKey, b.s2SortKey));

        List<PoiQueueItem> buf = new ArrayList<>(POI_EMIT_BATCH_SIZE);
        for (PoiQueueItem item : chunk) {
            buf.add(item);
            if (buf.size() >= POI_EMIT_BATCH_SIZE) {
                queue.put(new ArrayList<>(buf));
                stats.addQueueItems(buf.size());
                buf.clear();
            }
        }
        if (!buf.isEmpty()) {
            queue.put(new ArrayList<>(buf));
            stats.addQueueItems(buf.size());
            buf.clear();
        }
    }

    private byte[] resolveWayCenter(PoiIndexRec rec, RocksDB nodeCache, RocksDB wayIndexDb, ImportStatistics stats) {
        try {
            byte[] wayNodes = wayIndexDb.get(s2Helper.longToByteArray(rec.id));
            if (wayNodes == null) return null;
            long[] nids = s2Helper.byteArrayToLongArray(wayNodes);
            if (nids.length == 0) return null;

            List<byte[]> keys = new ArrayList<>(nids.length);
            for (long nid : nids) keys.add(s2Helper.longToByteArray(nid));
            List<byte[]> values = nodeCache.multiGetAsList(keys);

            double minX = Double.MAX_VALUE, maxX = -Double.MAX_VALUE;
            double minY = Double.MAX_VALUE, maxY = -Double.MAX_VALUE;
            int found = 0;

            for (byte[] v : values) {
                if (v != null && v.length == 16) {
                    ByteBuffer bb = ByteBuffer.wrap(v);
                    double lat = bb.getDouble(0);
                    double lon = bb.getDouble(8);
                    if (lat < minY) minY = lat;
                    if (lat > maxY) maxY = lat;
                    if (lon < minX) minX = lon;
                    if (lon > maxX) maxX = lon;
                    found++;
                }
            }

            if (found > 0) {
                rec.lat = (minY + maxY) / 2.0;
                rec.lon = (minX + maxX) / 2.0;
            }
            return wayNodes;
        } catch (Exception e) {
            stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.READ, rec.id, "resolve-way-center", e);
        }
        return null;
    }

    private void cacheNeededNodeCoordinates(Path pbfFile, RocksDB neededNodesDb, RocksDB nodeCache, ImportStatistics stats) throws Exception {
        final int BATCH_SIZE = 50_000;

        int numProcessors = Math.max(1, config.getImportConfiguration().getThreads());
        // Small in-flight buffer so the PBF reader gets throttled instead of queuing millions of nodes on the heap.
        int queueBatches = Math.max(2, numProcessors * 2);
        BlockingQueue<List<OsmNode>> nodeBatchQueue = new LinkedBlockingQueue<>(queueBatches);
        stats.setQueueCapacity((long) queueBatches * BATCH_SIZE);
        stats.resetQueueItems();
        CountDownLatch latch = new CountDownLatch(numProcessors);

        try (ExecutorService executor = createExecutorService(numProcessors)) {
            Thread reader = Thread.ofVirtual().start(() -> {
                List<OsmNode> buf = new ArrayList<>(BATCH_SIZE);
                try {
                    withPbfIterator(pbfFile, iterator -> {
                        while (iterator.hasNext()) {
                            EntityContainer c = iterator.next();
                            if (c.getType() == EntityType.Node) {
                                buf.add((OsmNode) c.getEntity());
                                if (buf.size() >= BATCH_SIZE) {
                                    nodeBatchQueue.put(new ArrayList<>(buf));
                                    stats.addQueueItems(buf.size());
                                    buf.clear();
                                }
                            }
                        }
                        if (!buf.isEmpty()) {
                            nodeBatchQueue.put(new ArrayList<>(buf));
                            stats.addQueueItems(buf.size());
                        }
                    });
                } catch (Exception e) {
                    stats.recordError(ImportStatistics.Stage.CACHING_NODE_COORDINATES, Kind.READ, null, "node-cache-reader", e);
                } finally {
                    for (int i = 0; i < numProcessors; i++) {
                        try {
                            nodeBatchQueue.put(Collections.emptyList());
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            });

            for (int i = 0; i < numProcessors; i++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    final ThreadLocal<RocksBatchWriter> nodeWriterLocal = ThreadLocal.withInitial(() -> new RocksBatchWriter(nodeCache, 50_000, stats));
                    final ThreadLocal<ByteBuffer> valueBufferLocal = ThreadLocal.withInitial(() -> ByteBuffer.allocate(16));
                    final ThreadLocal<List<byte[]>> keysListLocal = ThreadLocal.withInitial(ArrayList::new);

                    try {
                        while (true) {
                            List<OsmNode> nodes = nodeBatchQueue.take();
                            stats.addQueueItems(-nodes.size());
                            if (nodes.isEmpty()) break;

                            List<byte[]> keys = keysListLocal.get();
                            keys.clear();
                            for (OsmNode n : nodes) {
                                keys.add(s2Helper.longToByteArray(n.getId()));
                            }

                            List<byte[]> presence = neededNodesDb.multiGetAsList(keys);

                            RocksBatchWriter nodeWriter = nodeWriterLocal.get();
                            ByteBuffer valueBuffer = valueBufferLocal.get();

                            for (int idx = 0; idx < nodes.size(); idx++) {
                                if (presence.get(idx) != null) {
                                    OsmNode n = nodes.get(idx);
                                    valueBuffer.clear();
                                    valueBuffer.putDouble(n.getLatitude());
                                    valueBuffer.putDouble(n.getLongitude());
                                    nodeWriter.put(keys.get(idx), valueBuffer.array());
                                    stats.incrementNodesCached();
                                }
                            }
                        }
                        nodeWriterLocal.get().flush();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (RocksDBException e) {
                        throw new RuntimeException(e);
                    } finally {
                        try {
                            nodeWriterLocal.get().close();
                        } catch (Exception e) {
                            stats.recordError(ImportStatistics.Stage.CACHING_NODE_COORDINATES, Kind.STORE, null, "node-cache-writer-close", e);
                        }
                        nodeWriterLocal.remove();
                        valueBufferLocal.remove();
                        keysListLocal.remove();
                        stats.decrementActiveThreads();
                        latch.countDown();
                    }
                });
            }

            latch.await();
            reader.join();
        }
    }

    private void processAdministrativeBoundariesFromIndex(RocksDB relIndexDb, RocksDB nodeCache, RocksDB wayIndexDb, RocksDB gridsIndexDb, RocksDB boundariesDb, ImportStatistics stats) throws Exception {
        int maxConcurrentGeometries = 100;
        Semaphore semaphore = new Semaphore(maxConcurrentGeometries);

        int numThreads = Math.max(1, config.getImportConfiguration().getThreads());
        ExecutorService executor = createExecutorService(numThreads);
        ExecutorCompletionService<BoundaryResultLite> ecs = new ExecutorCompletionService<>(executor);
        AtomicInteger submitted = new AtomicInteger(0);
        AtomicLong collected = new AtomicLong(0);

        try (RocksBatchWriter boundariesWriter = new RocksBatchWriter(boundariesDb, 500, stats)) {
            try (RocksIterator it = relIndexDb.newIterator()) {
                it.seekToFirst();
                while (it.isValid()) {
                    byte[] key = it.key();
                    byte[] val = it.value();
                    long relId = s2Helper.byteArrayToLong(key);
                    RelRec rec = decodeRelRec(val, relId);

                    semaphore.acquire();
                    ecs.submit(() -> {
                        try {
                            stats.incrementActiveThreads();
                            org.locationtech.jts.geom.Geometry geometry = buildGeometryFromRelRec(rec, nodeCache, wayIndexDb, stats);
                            if (geometry == null) return null;

                            if (!geometry.isValid()) {
                                try {
                                    geometry = geometry.buffer(0);
                                } catch (Exception e) {
                                    return null;
                                }
                            }
                            if (geometry == null || geometry.isEmpty() || !geometry.isValid()) return null;

                            org.locationtech.jts.geom.Geometry simplified = geometrySimplificationService.simplifyByAdminLevel(geometry, rec.level);
                            if (simplified == null || simplified.isEmpty()) {
                                simplified = geometry;
                            }
                            try {
                                simplified = org.locationtech.jts.geom.util.GeometryFixer.fix(simplified);
                            } catch (Exception e) {
                                try {
                                    simplified = simplified.buffer(0);
                                } catch (Exception ignored) {
                                    simplified = geometry;
                                }
                            }
                            if (simplified == null || simplified.isEmpty() || !simplified.isValid()) {
                                simplified = geometry;
                            }

                            return new BoundaryResultLite(rec.osmId, rec.level, rec.name, rec.code, simplified);
                        } finally {
                            semaphore.release();
                            stats.decrementActiveThreads();
                        }
                    });

                    submitted.incrementAndGet();

                    for (Future<BoundaryResultLite> f; (f = ecs.poll()) != null; ) {
                        collected.incrementAndGet();
                        try {
                            BoundaryResultLite r = f.get();
                            if (r != null) {
                                storeBoundary(r.osmId(), r.level(), r.name(), r.code(), r.geometry(), boundariesWriter, gridsIndexDb);
                                stats.incrementBoundariesProcessed();
                            }
                        } catch (Exception e) {
                            stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES, Kind.CONCURRENCY, null, "boundary-future-poll", e);
                        }
                    }
                    it.next();
                }
            }
            long remaining = submitted.get() - collected.get();
            for (int i = 0; i < remaining; i++) {
                try {
                    Future<BoundaryResultLite> f = ecs.take();
                    BoundaryResultLite r = f.get();
                    if (r != null) {
                        storeBoundary(r.osmId(), r.level(), r.name(), r.code(), r.geometry(), boundariesWriter, gridsIndexDb);
                        stats.incrementBoundariesProcessed();
                    }
                } catch (Exception e) {
                    stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES, Kind.CONCURRENCY, null, "boundary-future-take", e);
                }
            }
            boundariesWriter.flush();

        } finally {
            executor.shutdown();
            executor.awaitTermination(30, TimeUnit.MINUTES);
        }
    }

    private void processBuildingBoundariesFromIndex(RocksDB poiIndexDb, RocksDB nodeCache, RocksDB wayIndexDb, RocksDB ignoredBuildingGridIndexDb, RocksDB appendBuildingDb, ImportStatistics stats) throws Exception {
        int maxInFlight = 100;
        Semaphore semaphore = new Semaphore(maxInFlight);
        int batchSize = 1000;
        int numThreads = Math.max(1, config.getImportConfiguration().getThreads());
        ExecutorService executor = createExecutorService(numThreads);
        ExecutorCompletionService<List<BuildingData>> ecs = new ExecutorCompletionService<>(executor);

        AtomicInteger submitted = new AtomicInteger(0);
        AtomicLong collected = new AtomicLong(0);

        AtomicReference<Map<Long, List<BuildingData>>> shardBufferRef = new AtomicReference<>(new ConcurrentHashMap<>());
        Runnable flushTask = () -> {
            try {
                Map<Long, List<BuildingData>> bufferToFlush = shardBufferRef.getAndSet(new ConcurrentHashMap<>());
                if (!bufferToFlush.isEmpty()) {
                    writeBuildingShardBatchAppendOnly(bufferToFlush, appendBuildingDb, stats);
                }
            } catch (Exception e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.STORE, null, "flush-building-append-batch", e);
            }
        };

        try (PeriodicFlusher _ = PeriodicFlusher.start("building-shard-flush", 5, 5, flushTask);
             RocksIterator it = poiIndexDb.newIterator()) {

            it.seekToFirst();
            List<Long> currentBatchIds = new ArrayList<>(batchSize);
            List<PoiIndexRec> currentBatchRecs = new ArrayList<>(batchSize);

            while (it.isValid()) {
                byte[] key = it.key();
                if (key[0] == 'W') { // Buildings must be ways
                    byte[] val = it.value();
                    final PoiIndexRec rec = decodePoiIndexRec(val);
                    if ("building".equals(rec.type)) {
                        final long wayId = bytesToLong(key, 1);
                        currentBatchIds.add(wayId);
                        currentBatchRecs.add(rec);

                        if (currentBatchIds.size() >= batchSize) {
                            semaphore.acquire();
                            List<Long> idsToProcess = new ArrayList<>(currentBatchIds);
                            List<PoiIndexRec> recsToProcess = new ArrayList<>(currentBatchRecs);
                            ecs.submit(() -> {
                                try {
                                    stats.incrementActiveThreads();

                                    List<BuildingData> results = new ArrayList<>();
                                    for (int i = 0; i < idsToProcess.size(); i++) {
                                        long wayIdInner = idsToProcess.get(i);
                                        PoiIndexRec recInner = recsToProcess.get(i);
                                        try {
                                            org.locationtech.jts.geom.Geometry geometry = buildGeometryFromWay(wayIdInner, nodeCache, wayIndexDb, stats);

                                            if (geometry == null) continue;
                                            if (!geometry.isValid()) {
                                                try {
                                                    geometry = geometry.buffer(0);
                                                } catch (Exception e) {
                                                    continue;
                                                }
                                            }
                                            if (geometry == null || geometry.isEmpty() || !geometry.isValid()) continue;
                                            EncodedGeometry encoded = GeometryCodec.encode(geometry);
                                            Coordinate center = geometry.getEnvelopeInternal().centre();
                                            long shardId = s2Helper.getShardId(center.getY(), center.getX());
                                            results.add(new BuildingData(wayIdInner, recInner.subtype, null, encoded, shardId));
                                        } catch (Exception e) {
                                            stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.GEOMETRY, wayIdInner, "build-building-geometry-batch", e);
                                        }
                                    }
                                    return results;
                                } finally {
                                    semaphore.release();
                                    stats.decrementActiveThreads();
                                }
                            });
                            submitted.incrementAndGet();
                            currentBatchIds.clear();
                            currentBatchRecs.clear();

                            Future<List<BuildingData>> f;
                            while ((f = ecs.poll()) != null) {
                                collected.incrementAndGet();
                                try {
                                    List<BuildingData> batchResults = f.get();
                                    Map<Long, List<BuildingData>> currentActiveBuffer = shardBufferRef.get();
                                    for (BuildingData r : batchResults) {
                                        List<BuildingData> shardList = currentActiveBuffer.computeIfAbsent(r.shardId, _ -> new ArrayList<>());
                                        synchronized (shardList) {
                                            shardList.add(r);
                                        }
                                        stats.incrementBuildingsProcessed();
                                    }
                                } catch (Exception e) {
                                    stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.CONCURRENCY, null, "building-future-poll", e);
                                }
                            }
                        }
                    }
                }
                it.next();
            }

            if (!currentBatchIds.isEmpty()) {
                semaphore.acquire();
                List<Long> idsToProcess = new ArrayList<>(currentBatchIds);
                List<PoiIndexRec> recsToProcess = new ArrayList<>(currentBatchRecs);
                ecs.submit(() -> {
                    try {
                        stats.incrementActiveThreads();
                        List<BuildingData> results = new ArrayList<>();
                        for (int i = 0; i < idsToProcess.size(); i++) {
                            long wayIdInner = idsToProcess.get(i);
                            PoiIndexRec recInner = recsToProcess.get(i);
                            try {
                                org.locationtech.jts.geom.Geometry geometry = buildGeometryFromWay(wayIdInner, nodeCache, wayIndexDb, stats);
                                if (geometry == null) continue;
                                if (!geometry.isValid()) {
                                    try {
                                        geometry = geometry.buffer(0);
                                    } catch (Exception e) {
                                        continue;
                                    }
                                }
                                if (geometry == null || geometry.isEmpty() || !geometry.isValid()) continue;
                                EncodedGeometry encoded = GeometryCodec.encode(geometry);
                                Coordinate center = geometry.getEnvelopeInternal().centre();
                                long shardId = s2Helper.getShardId(center.getY(), center.getX());
                                results.add(new BuildingData(wayIdInner, recInner.subtype, null, encoded, shardId));
                            } catch (Exception e) {
                                stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.GEOMETRY, wayIdInner, "build-building-geometry-batch", e);
                            }
                        }
                        return results;
                    } finally {
                        semaphore.release();
                        stats.decrementActiveThreads();
                    }
                });
                submitted.incrementAndGet();
            }

            long remaining = submitted.get() - collected.get();
            for (int i = 0; i < remaining; i++) {
                try {
                    Future<List<BuildingData>> f = ecs.take();
                    List<BuildingData> batchResults = f.get();
                    Map<Long, List<BuildingData>> currentActiveBuffer = shardBufferRef.get();
                    for (BuildingData r : batchResults) {
                        List<BuildingData> shardList = currentActiveBuffer.computeIfAbsent(r.shardId, _ -> new ArrayList<>());
                        synchronized (shardList) {
                            shardList.add(r);
                        }
                        stats.incrementBuildingsProcessed();
                    }
                } catch (Exception e) {
                    stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.CONCURRENCY, null, "building-future-take", e);
                }
            }
            flushTask.run();
        } finally {
            executor.shutdown();
            executor.awaitTermination(30, TimeUnit.MINUTES);
        }
    }

    private PoiData createPoiDataFromIndex(PoiIndexRec rec, double lat, double lon, List<HierarchyCache.SimpleHierarchyItem> hierarchy, EncodedGeometry boundary) {
        AddressData addr = null;
        if (rec.street != null || rec.houseNumber != null || rec.postcode != null || rec.city != null || rec.country != null) {
            String city = rec.city, country = rec.country;
            if (city == null || country == null) {
                List<HierarchyCache.SimpleHierarchyItem> sorted = new ArrayList<>(hierarchy);
                sorted.sort(Comparator.comparingInt(HierarchyCache.SimpleHierarchyItem::level).reversed());
                for (HierarchyCache.SimpleHierarchyItem item : sorted) {
                    if (city == null && item.level() >= 6 && item.level() <= 10) city = item.name();
                    if (country == null && item.level() == 2) country = item.code();
                    if (city != null && country != null) break;
                }
            }
            addr = new AddressData(rec.street, rec.houseNumber, rec.postcode, city, country);
        }
        return new PoiData(rec.id, lat, lon, rec.type != null ? rec.type : "unknown", rec.subtype != null ? rec.subtype : "", rec.names != null ? rec.names : List.of(), addr, hierarchy, boundary,
                EntityKey.fromKind((char) rec.kind), List.of());
    }

    private String intern(String s) {
        if (s == null) return null;
        return tagCache.computeIfAbsent(s, k -> k);
    }

    private boolean hasAddressTags(OsmEntity entity) {
        for (int i = 0; i < entity.getNumberOfTags(); i++) {
            if (entity.getTag(i).getKey().startsWith("addr:")) {
                return true;
            }
        }
        return false;
    }

    private void writeShardBatchAppendOnly(Map<Long, List<PoiData>> shardBuffer, RocksDB appendDb, ImportStatistics stats) throws Exception {
        FlatBufferBuilder builder = new FlatBufferBuilder(1024 * 32);

        try (WriteBatch batch = new WriteBatch(); WriteOptions writeOptions = new WriteOptions()) {

            for (Iterator<Map.Entry<Long, List<PoiData>>> it = shardBuffer.entrySet().iterator(); it.hasNext(); ) {
                Map.Entry<Long, List<PoiData>> entry = it.next();
                List<PoiData> pois = entry.getValue();
                if (pois.isEmpty()) {
                    it.remove();
                    continue;
                }

                builder.clear();

                int[] poiOffsets = new int[pois.size()];
                for (int i = 0; i < pois.size(); i++) {
                    poiOffsets[i] = serializePoiData(builder, pois.get(i));
                }
                int poisVectorOffset = POIList.createPoisVector(builder, poiOffsets);
                int poiListOffset = POIList.createPOIList(builder, poisVectorOffset);
                builder.finish(poiListOffset);

                long seq = sequence.incrementAndGet();
                byte[] key = new byte[16];
                ByteBuffer.wrap(key).putLong(entry.getKey()).putLong(seq);

                batch.put(key, builder.sizedByteArray());
                it.remove();
            }

            try {
                appendDb.write(writeOptions, batch);
            } catch (RocksDBException e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.STORE, null, "rocks-write:append_po", e);
            }
            stats.incrementRocksDbWrites();
        }
    }

    private int serializePoiData(FlatBufferBuilder builder, PoiData poi) {
        HistoryEntry last = poi.timeline() != null && !poi.timeline().isEmpty() ? poi.timeline().getLast() : null;
        String type = last != null ? last.type() : poi.type();
        String subtype = last != null ? last.subtype() : poi.subtype();
        List<NameData> names = last != null ? toNameData(last.names()) : poi.names();
        AddressData addr = last != null ? toAddressData(last.address()) : poi.address();
        List<HierarchyCache.SimpleHierarchyItem> hierarchy = last != null
                ? toSimpleHierarchy(last.hierarchy()) : poi.hierarchy();
        EncodedGeometry boundary = last != null ? last.boundary() : poi.boundary();

        int typeOff = builder.createString(type != null ? type : "unknown");
        int subtypeOff = builder.createString(subtype != null ? subtype : "");
        int namesVecOff = POI.createNamesVector(builder, createNameOffsets(builder, names));
        int addressOff = createAddressOffset(builder, addr);
        int hierVecOff = POI.createHierarchyVector(builder, createHierarchyOffsets(builder, hierarchy));
        int boundaryOff = createGeometryOffset(builder, boundary);

        int historyCount = poi.timeline() != null ? Math.max(0, poi.timeline().size() - 1) : 0;
        int[] historyOffsets = new int[historyCount];
        for (int i = 0; i < historyCount; i++) {
            historyOffsets[i] = serializePoiVersion(builder, poi.timeline().get(i));
        }
        int historyVector = POI.createHistoryVector(builder, historyOffsets);

        POI.startPOI(builder);
        POI.addId(builder, poi.id());
        POI.addLat(builder, (float) poi.lat());
        POI.addLon(builder, (float) poi.lon());
        POI.addType(builder, typeOff);
        POI.addSubtype(builder, subtypeOff);
        POI.addNames(builder, namesVecOff);
        if (addressOff != 0) POI.addAddress(builder, addressOff);
        POI.addHierarchy(builder, hierVecOff);
        if (boundaryOff != 0) POI.addBoundary(builder, boundaryOff);
        POI.addOsmType(builder, poi.osmType());
        if (last != null) {
            POI.addValidFrom(builder, last.validFrom());
            POI.addValidTo(builder, last.validTo());
            POI.addVersion(builder, last.version());
        }
        POI.addHistory(builder, historyVector);
        return POI.endPOI(builder);
    }

    private int serializePoiVersion(FlatBufferBuilder builder, HistoryEntry entry) {
        int typeOff = builder.createString(entry.type() != null ? entry.type() : "unknown");
        int subtypeOff = builder.createString(entry.subtype() != null ? entry.subtype() : "");
        int namesVecOff = PoiVersion.createNamesVector(builder, createHistoryNameOffsets(builder, entry.names()));
        int addressOff = createHistoryAddressOffset(builder, entry.address());
        int hierVecOff = PoiVersion.createHierarchyVector(builder, createHistoryHierarchyOffsets(builder, entry.hierarchy()));
        int boundaryOff = createGeometryOffset(builder, entry.boundary());

        PoiVersion.startPoiVersion(builder);
        PoiVersion.addValidFrom(builder, entry.validFrom());
        PoiVersion.addValidTo(builder, entry.validTo());
        PoiVersion.addVersion(builder, entry.version());
        PoiVersion.addLat(builder, entry.lat());
        PoiVersion.addLon(builder, entry.lon());
        PoiVersion.addType(builder, typeOff);
        PoiVersion.addSubtype(builder, subtypeOff);
        PoiVersion.addNames(builder, namesVecOff);
        if (addressOff != 0) PoiVersion.addAddress(builder, addressOff);
        PoiVersion.addHierarchy(builder, hierVecOff);
        if (boundaryOff != 0) PoiVersion.addBoundary(builder, boundaryOff);
        return PoiVersion.endPoiVersion(builder);
    }

    private int[] createNameOffsets(FlatBufferBuilder builder, List<NameData> names) {
        if (names == null) return new int[0];
        int[] offsets = new int[names.size()];
        for (int i = 0; i < names.size(); i++) {
            NameData name = names.get(i);
            offsets[i] = Name.createName(builder,
                    builder.createString(name.lang() != null ? name.lang() : ""),
                    builder.createString(name.text() != null ? name.text() : ""));
        }
        return offsets;
    }

    private int[] createHistoryNameOffsets(FlatBufferBuilder builder, List<HistoryEntry.HistoryName> names) {
        if (names == null) return new int[0];
        int[] offsets = new int[names.size()];
        for (int i = 0; i < names.size(); i++) {
            HistoryEntry.HistoryName name = names.get(i);
            offsets[i] = Name.createName(builder,
                    builder.createString(name.lang() != null ? name.lang() : ""),
                    builder.createString(name.text() != null ? name.text() : ""));
        }
        return offsets;
    }

    private int createAddressOffset(FlatBufferBuilder builder, AddressData addr) {
        if (addr == null) return 0;
        return com.dedicatedcode.paikka.flatbuffers.Address.createAddress(builder,
                addr.street() != null ? builder.createString(addr.street()) : 0,
                addr.houseNumber() != null ? builder.createString(addr.houseNumber()) : 0,
                addr.postcode() != null ? builder.createString(addr.postcode()) : 0,
                addr.city() != null ? builder.createString(addr.city()) : 0,
                addr.country() != null ? builder.createString(addr.country()) : 0);
    }

    private int createHistoryAddressOffset(FlatBufferBuilder builder, HistoryEntry.HistoryAddress addr) {
        if (addr == null) return 0;
        return com.dedicatedcode.paikka.flatbuffers.Address.createAddress(builder,
                addr.street() != null ? builder.createString(addr.street()) : 0,
                addr.houseNumber() != null ? builder.createString(addr.houseNumber()) : 0,
                addr.postcode() != null ? builder.createString(addr.postcode()) : 0,
                addr.city() != null ? builder.createString(addr.city()) : 0,
                addr.country() != null ? builder.createString(addr.country()) : 0);
    }

    private int[] createHierarchyOffsets(FlatBufferBuilder builder, List<HierarchyCache.SimpleHierarchyItem> hierarchy) {
        if (hierarchy == null) return new int[0];
        int[] offsets = new int[hierarchy.size()];
        for (int i = 0; i < hierarchy.size(); i++) {
            HierarchyCache.SimpleHierarchyItem item = hierarchy.get(i);
            offsets[i] = com.dedicatedcode.paikka.flatbuffers.HierarchyItem.createHierarchyItem(builder,
                    item.level(),
                    builder.createString(item.type() != null ? item.type() : ""),
                    builder.createString(item.name() != null ? item.name() : ""),
                    item.osmId(),
                    builder.createString(item.code() != null ? item.code() : ""));
        }
        return offsets;
    }

    private int[] createHistoryHierarchyOffsets(FlatBufferBuilder builder, List<HistoryEntry.HistoryHierarchy> hierarchy) {
        if (hierarchy == null) return new int[0];
        int[] offsets = new int[hierarchy.size()];
        for (int i = 0; i < hierarchy.size(); i++) {
            HistoryEntry.HistoryHierarchy item = hierarchy.get(i);
            offsets[i] = com.dedicatedcode.paikka.flatbuffers.HierarchyItem.createHierarchyItem(builder,
                    item.level(),
                    builder.createString(item.type() != null ? item.type() : ""),
                    builder.createString(item.name() != null ? item.name() : ""),
                    item.osmId(),
                    builder.createString(item.code() != null ? item.code() : ""));
        }
        return offsets;
    }

    private int createGeometryOffset(FlatBufferBuilder builder, EncodedGeometry geometry) {
        if (geometry == null || geometry.isEmpty()) return 0;
        int dataOffset = Geometry.createDataVector(builder, geometry.data());
        return Geometry.createGeometry(builder, dataOffset, geometry.format());
    }

    private void compactBuildingShards(RocksDB appendDb, RocksDB buildingsDb, ImportStatistics stats) {
        stats.setCompactionStartTime(System.currentTimeMillis());
        stats.setCompactionEntriesTotal(buildingSequence.get());
        stats.resetCompactionProgress();

        Building reusableBuilding = new Building();
        Geometry reusableGeom = new Geometry();

        try (RocksIterator iterator = appendDb.newIterator();
             WriteOptions writeOptions = new WriteOptions().setDisableWAL(true)) {

            iterator.seekToFirst();

            long currentShardId = Long.MIN_VALUE;
            List<byte[]> currentShardChunks = new ArrayList<>();

            while (iterator.isValid()) {
                byte[] key = iterator.key();
                long shardId = ByteBuffer.wrap(key).order(ByteOrder.BIG_ENDIAN).getLong();

                if (shardId != currentShardId && currentShardId != Long.MIN_VALUE) {
                    flushCompactedBuildingShard(currentShardChunks, currentShardId, buildingsDb, writeOptions, reusableBuilding, reusableGeom, stats);
                    stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
                    currentShardChunks.clear();
                }

                currentShardId = shardId;

                byte[] value = iterator.value();
                byte[] valueCopy = new byte[value.length];
                System.arraycopy(value, 0, valueCopy, 0, value.length);
                currentShardChunks.add(valueCopy);

                iterator.next();
            }

            if (currentShardId != Long.MIN_VALUE && !currentShardChunks.isEmpty()) {
                flushCompactedBuildingShard(currentShardChunks, currentShardId, buildingsDb, writeOptions, reusableBuilding, reusableGeom, stats);
                stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
            }
        }
    }

    private void flushCompactedBuildingShard(List<byte[]> chunks, long shardId, RocksDB buildingsDb, WriteOptions writeOptions, Building reusableBuilding, Geometry reusableGeom, ImportStatistics stats) {
        int totalBuildings = 0;
        try {
            for (byte[] chunk : chunks) {
                ByteBuffer buf = ByteBuffer.wrap(chunk);
                BuildingList buildingList = BuildingList.getRootAsBuildingList(buf);
                totalBuildings += buildingList.buildingsLength();
            }
        } catch (Exception e) {
            stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.DECODE, null, "flatbuffers-read:BuildingList", e);
        }

        FlatBufferBuilder builder = new FlatBufferBuilder(Math.max(1024, totalBuildings * 256));
        int[] allOffsets = new int[totalBuildings];
        int idx = 0;

        for (byte[] chunk : chunks) {
            ByteBuffer buf = ByteBuffer.wrap(chunk);
            BuildingList buildingList = BuildingList.getRootAsBuildingList(buf);
            int count = buildingList.buildingsLength();

            for (int i = 0; i < count; i++) {
                buildingList.buildings(reusableBuilding, i);
                allOffsets[idx++] = copyBuildingFromFlatBuffer(builder, reusableBuilding, reusableGeom);
            }
        }

        int buildingsVec = BuildingList.createBuildingsVector(builder, allOffsets);
        int buildingList = BuildingList.createBuildingList(builder, buildingsVec);
        builder.finish(buildingList);
        try {
            buildingsDb.put(writeOptions, s2Helper.longToByteArray(shardId), builder.sizedByteArray());
        } catch (RocksDBException e) {
            stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null, "rocks-put:buildings", e);
        }
    }

    private int copyBuildingFromFlatBuffer(FlatBufferBuilder builder, Building building, Geometry reusableGeom) {
        String nameStr = building.name();
        String codeStr = building.code();
        int nameOff = nameStr != null ? builder.createString(nameStr) : 0;
        int codeOff = codeStr != null ? builder.createString(codeStr) : 0;
        int geometryOff = copyGeometryTable(builder, building.geometry(reusableGeom));

        int historyLen = building.historyLength();
        int[] historyOffs = new int[historyLen];
        BuildingVersion reusableVersion = historyLen > 0 ? new BuildingVersion() : null;
        for (int i = 0; i < historyLen; i++) {
            building.history(reusableVersion, i);
            historyOffs[i] = copyBuildingVersionFromFlatBuffer(builder, reusableVersion, reusableGeom);
        }
        int historyVecOff = Building.createHistoryVector(builder, historyOffs);

        Building.startBuilding(builder);
        Building.addId(builder, building.id());
        if (nameOff != 0) Building.addName(builder, nameOff);
        if (codeOff != 0) Building.addCode(builder, codeOff);
        if (geometryOff != 0) Building.addGeometry(builder, geometryOff);
        if (building.validFrom() != 0) Building.addValidFrom(builder, building.validFrom());
        if (building.validTo() != 0) Building.addValidTo(builder, building.validTo());
        if (building.version() != 0) Building.addVersion(builder, building.version());
        Building.addHistory(builder, historyVecOff);
        return Building.endBuilding(builder);
    }

    private int copyBuildingVersionFromFlatBuffer(FlatBufferBuilder builder, BuildingVersion version, Geometry reusableGeom) {
        int nameOff = version.name() != null ? builder.createString(version.name()) : 0;
        int codeOff = version.code() != null ? builder.createString(version.code()) : 0;
        int geometryOff = copyGeometryTable(builder, version.geometry(reusableGeom));
        BuildingVersion.startBuildingVersion(builder);
        BuildingVersion.addValidFrom(builder, version.validFrom());
        BuildingVersion.addValidTo(builder, version.validTo());
        BuildingVersion.addVersion(builder, version.version());
        if (nameOff != 0) BuildingVersion.addName(builder, nameOff);
        if (codeOff != 0) BuildingVersion.addCode(builder, codeOff);
        if (geometryOff != 0) BuildingVersion.addGeometry(builder, geometryOff);
        return BuildingVersion.endBuildingVersion(builder);
    }

    private void writeBuildingShardBatchAppendOnly(Map<Long, List<BuildingData>> shardBuffer, RocksDB appendDb, ImportStatistics stats) throws Exception {
        FlatBufferBuilder builder = new FlatBufferBuilder(1024 * 32);

        try (WriteBatch batch = new WriteBatch(); WriteOptions writeOptions = new WriteOptions()) {

            for (Iterator<Map.Entry<Long, List<BuildingData>>> it = shardBuffer.entrySet().iterator(); it.hasNext(); ) {
                Map.Entry<Long, List<BuildingData>> entry = it.next();
                List<BuildingData> buildings = entry.getValue();
                if (buildings.isEmpty()) {
                    it.remove();
                    continue;
                }

                builder.clear();

                int[] buildingOffsets = new int[buildings.size()];
                for (int i = 0; i < buildings.size(); i++) {
                    buildingOffsets[i] = serializeBuildingData(builder, buildings.get(i));
                }
                int buildingsVectorOffset = BuildingList.createBuildingsVector(builder, buildingOffsets);
                int buildingListOffset = BuildingList.createBuildingList(builder, buildingsVectorOffset);
                builder.finish(buildingListOffset);

                long seq = buildingSequence.incrementAndGet();
                byte[] key = new byte[16];
                ByteBuffer.wrap(key).putLong(entry.getKey()).putLong(seq);

                batch.put(key, builder.sizedByteArray());
                it.remove();
            }

            try {
                appendDb.write(writeOptions, batch);
            } catch (RocksDBException e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.STORE, null, "rocks-write:append_building", e);
            }
            stats.incrementRocksDbWrites();
        }
    }

    private int serializeBuildingData(FlatBufferBuilder builder, BuildingData building) {
        HistoryEntry last = building.timeline() != null && !building.timeline().isEmpty()
                ? building.timeline().getLast() : null;
        String name = last != null ? last.subtype() : building.name();
        EncodedGeometry geometry = last != null ? last.boundary() : building.geometry();
        int nameOff = name != null ? builder.createString(name) : 0;
        int codeOff = building.code() != null ? builder.createString(building.code()) : 0;
        int geometryOff = createGeometryOffset(builder, geometry);

        int historyCount = building.timeline() != null ? Math.max(0, building.timeline().size() - 1) : 0;
        int[] historyOffs = new int[historyCount];
        for (int i = 0; i < historyCount; i++) {
            historyOffs[i] = serializeBuildingVersion(builder, building.timeline().get(i));
        }
        int historyVecOff = Building.createHistoryVector(builder, historyOffs);

        Building.startBuilding(builder);
        Building.addId(builder, building.id());
        if (nameOff != 0) Building.addName(builder, nameOff);
        if (codeOff != 0) Building.addCode(builder, codeOff);
        if (geometryOff != 0) Building.addGeometry(builder, geometryOff);
        if (last != null) {
            Building.addValidFrom(builder, last.validFrom());
            Building.addValidTo(builder, last.validTo());
            Building.addVersion(builder, last.version());
        }
        Building.addHistory(builder, historyVecOff);
        return Building.endBuilding(builder);
    }

    private int serializeBuildingVersion(FlatBufferBuilder builder, HistoryEntry entry) {
        int nameOff = entry.subtype() != null ? builder.createString(entry.subtype()) : 0;
        int geometryOff = createGeometryOffset(builder, entry.boundary());
        BuildingVersion.startBuildingVersion(builder);
        BuildingVersion.addValidFrom(builder, entry.validFrom());
        BuildingVersion.addValidTo(builder, entry.validTo());
        BuildingVersion.addVersion(builder, entry.version());
        if (nameOff != 0) BuildingVersion.addName(builder, nameOff);
        if (geometryOff != 0) BuildingVersion.addGeometry(builder, geometryOff);
        return BuildingVersion.endBuildingVersion(builder);
    }


    private void compactShards(RocksDB appendDb, RocksDB shardsDb, ImportStatistics stats) {
        stats.setCompactionStartTime(System.currentTimeMillis());
        stats.setCompactionEntriesTotal(sequence.get());

        POI reusablePoi = new POI();
        Name reusableName = new Name();
        HierarchyItem reusableHier = new HierarchyItem();
        Address reusableAddr = new Address();
        Geometry reusableGeom = new Geometry();

        try (RocksIterator iterator = appendDb.newIterator();
             WriteOptions writeOptions = new WriteOptions().setDisableWAL(true)) {

            iterator.seekToFirst();

            long currentShardId = Long.MIN_VALUE;
            List<byte[]> currentShardChunks = new ArrayList<>();

            while (iterator.isValid()) {
                byte[] key = iterator.key();
                long shardId = ByteBuffer.wrap(key).order(ByteOrder.BIG_ENDIAN).getLong();

                if (shardId != currentShardId && currentShardId != Long.MIN_VALUE) {
                    flushCompactedShard(currentShardChunks, currentShardId, shardsDb, writeOptions, reusablePoi, reusableName, reusableHier, reusableAddr, reusableGeom, stats);
                    stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
                    currentShardChunks.clear();
                }

                currentShardId = shardId;

                byte[] value = iterator.value();
                byte[] valueCopy = new byte[value.length];
                System.arraycopy(value, 0, valueCopy, 0, value.length);
                currentShardChunks.add(valueCopy);

                iterator.next();
            }

            if (currentShardId != Long.MIN_VALUE && !currentShardChunks.isEmpty()) {
                flushCompactedShard(currentShardChunks, currentShardId, shardsDb, writeOptions, reusablePoi, reusableName, reusableHier, reusableAddr, reusableGeom, stats);
                stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
            }
        }
    }

    private void flushCompactedShard(List<byte[]> chunks, long shardId, RocksDB shardsDb, WriteOptions writeOptions, POI reusablePoi, Name reusableName, HierarchyItem reusableHier, Address reusableAddr, Geometry reusableGeom, ImportStatistics stats) {

        int totalPois = 0;
        try {
            for (byte[] chunk : chunks) {
                ByteBuffer buf = ByteBuffer.wrap(chunk);
                POIList poiList = POIList.getRootAsPOIList(buf);
                totalPois += poiList.poisLength();
            }
        } catch (Exception e) {
            stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.DECODE, null, "flatbuffers-read:POIList", e);
        }

        FlatBufferBuilder builder = new FlatBufferBuilder(Math.max(1024, totalPois * 256));
        int[] allOffsets = new int[totalPois];
        int idx = 0;

        for (byte[] chunk : chunks) {
            ByteBuffer buf = ByteBuffer.wrap(chunk);
            POIList poiList = POIList.getRootAsPOIList(buf);
            int count = poiList.poisLength();

            for (int i = 0; i < count; i++) {
                poiList.pois(reusablePoi, i);
                allOffsets[idx++] = copyPoiFromFlatBuffer(builder, reusablePoi, reusableName, reusableHier, reusableAddr, reusableGeom);
            }
        }

        int poisVec = POIList.createPoisVector(builder, allOffsets);
        int poiList = POIList.createPOIList(builder, poisVec);
        builder.finish(poiList);
        try {
            shardsDb.put(writeOptions, s2Helper.longToByteArray(shardId), builder.sizedByteArray());
        } catch (RocksDBException e) {
            stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null, "rocks-put:poi_shards", e);
        }
    }

    private int copyPoiFromFlatBuffer(FlatBufferBuilder builder, POI poi, Name reusableName, HierarchyItem reusableHier, Address reusableAddr, Geometry reusableGeom) {
        String typeStr = poi.type();
        String subtypeStr = poi.subtype();
        int typeOff = typeStr != null ? builder.createString(typeStr) : 0;
        int subtypeOff = subtypeStr != null ? builder.createString(subtypeStr) : 0;

        int namesLen = poi.namesLength();
        int[] nameOffs = new int[namesLen];
        for (int j = 0; j < namesLen; j++) {
            poi.names(reusableName, j);
            nameOffs[j] = Name.createName(builder,
                    reusableName.lang() != null ? builder.createString(reusableName.lang()) : 0,
                    reusableName.text() != null ? builder.createString(reusableName.text()) : 0);
        }
        int namesVecOff = POI.createNamesVector(builder, nameOffs);

        int addressOff = 0;
        if (poi.address(reusableAddr) != null) {
            addressOff = com.dedicatedcode.paikka.flatbuffers.Address.createAddress(builder,
                    reusableAddr.street() != null ? builder.createString(reusableAddr.street()) : 0,
                    reusableAddr.houseNumber() != null ? builder.createString(reusableAddr.houseNumber()) : 0,
                    reusableAddr.postcode() != null ? builder.createString(reusableAddr.postcode()) : 0,
                    reusableAddr.city() != null ? builder.createString(reusableAddr.city()) : 0,
                    reusableAddr.country() != null ? builder.createString(reusableAddr.country()) : 0);
        }

        int hierLen = poi.hierarchyLength();
        int[] hierOffs = new int[hierLen];
        for (int j = 0; j < hierLen; j++) {
            poi.hierarchy(reusableHier, j);
            hierOffs[j] = com.dedicatedcode.paikka.flatbuffers.HierarchyItem.createHierarchyItem(builder,
                    reusableHier.level(),
                    reusableHier.type() != null ? builder.createString(reusableHier.type()) : 0,
                    reusableHier.name() != null ? builder.createString(reusableHier.name()) : 0,
                    reusableHier.osmId(),
                    reusableHier.code() != null ? builder.createString(reusableHier.code()) : 0);
        }
        int hierVecOff = POI.createHierarchyVector(builder, hierOffs);

        int boundaryOff = copyGeometryTable(builder, poi.boundary(reusableGeom));

        int historyLen = poi.historyLength();
        int[] historyOffs = new int[historyLen];
        PoiVersion reusableVersion = historyLen > 0 ? new PoiVersion() : null;
        for (int j = 0; j < historyLen; j++) {
            poi.history(reusableVersion, j);
            historyOffs[j] = copyPoiVersionFromFlatBuffer(builder, reusableVersion, reusableName,
                    reusableHier, reusableAddr, reusableGeom);
        }
        int historyVecOff = POI.createHistoryVector(builder, historyOffs);

        POI.startPOI(builder);
        POI.addId(builder, poi.id());
        POI.addLat(builder, poi.lat());
        POI.addLon(builder, poi.lon());
        if (typeOff != 0) POI.addType(builder, typeOff);
        if (subtypeOff != 0) POI.addSubtype(builder, subtypeOff);
        POI.addNames(builder, namesVecOff);
        if (addressOff != 0) POI.addAddress(builder, addressOff);
        POI.addHierarchy(builder, hierVecOff);
        if (boundaryOff != 0) POI.addBoundary(builder, boundaryOff);
        if (poi.osmType() != 0) POI.addOsmType(builder, poi.osmType());
        if (poi.validFrom() != 0) POI.addValidFrom(builder, poi.validFrom());
        if (poi.validTo() != 0) POI.addValidTo(builder, poi.validTo());
        if (poi.version() != 0) POI.addVersion(builder, poi.version());
        POI.addHistory(builder, historyVecOff);
        return POI.endPOI(builder);
    }

    private int copyPoiVersionFromFlatBuffer(FlatBufferBuilder builder, PoiVersion version,
                                             Name reusableName, HierarchyItem reusableHier,
                                             Address reusableAddr, Geometry reusableGeom) {
        int typeOff = version.type() != null ? builder.createString(version.type()) : 0;
        int subtypeOff = version.subtype() != null ? builder.createString(version.subtype()) : 0;

        int namesLen = version.namesLength();
        int[] nameOffs = new int[namesLen];
        for (int j = 0; j < namesLen; j++) {
            version.names(reusableName, j);
            nameOffs[j] = Name.createName(builder,
                    reusableName.lang() != null ? builder.createString(reusableName.lang()) : 0,
                    reusableName.text() != null ? builder.createString(reusableName.text()) : 0);
        }
        int namesVecOff = PoiVersion.createNamesVector(builder, nameOffs);

        int addressOff = 0;
        if (version.address(reusableAddr) != null) {
            addressOff = com.dedicatedcode.paikka.flatbuffers.Address.createAddress(builder,
                    reusableAddr.street() != null ? builder.createString(reusableAddr.street()) : 0,
                    reusableAddr.houseNumber() != null ? builder.createString(reusableAddr.houseNumber()) : 0,
                    reusableAddr.postcode() != null ? builder.createString(reusableAddr.postcode()) : 0,
                    reusableAddr.city() != null ? builder.createString(reusableAddr.city()) : 0,
                    reusableAddr.country() != null ? builder.createString(reusableAddr.country()) : 0);
        }

        int hierLen = version.hierarchyLength();
        int[] hierOffs = new int[hierLen];
        for (int j = 0; j < hierLen; j++) {
            version.hierarchy(reusableHier, j);
            hierOffs[j] = com.dedicatedcode.paikka.flatbuffers.HierarchyItem.createHierarchyItem(builder,
                    reusableHier.level(),
                    reusableHier.type() != null ? builder.createString(reusableHier.type()) : 0,
                    reusableHier.name() != null ? builder.createString(reusableHier.name()) : 0,
                    reusableHier.osmId(),
                    reusableHier.code() != null ? builder.createString(reusableHier.code()) : 0);
        }
        int hierVecOff = PoiVersion.createHierarchyVector(builder, hierOffs);

        int boundaryOff = copyGeometryTable(builder, version.boundary(reusableGeom));

        PoiVersion.startPoiVersion(builder);
        PoiVersion.addValidFrom(builder, version.validFrom());
        PoiVersion.addValidTo(builder, version.validTo());
        PoiVersion.addVersion(builder, version.version());
        PoiVersion.addLat(builder, version.lat());
        PoiVersion.addLon(builder, version.lon());
        if (typeOff != 0) PoiVersion.addType(builder, typeOff);
        if (subtypeOff != 0) PoiVersion.addSubtype(builder, subtypeOff);
        PoiVersion.addNames(builder, namesVecOff);
        if (addressOff != 0) PoiVersion.addAddress(builder, addressOff);
        PoiVersion.addHierarchy(builder, hierVecOff);
        if (boundaryOff != 0) PoiVersion.addBoundary(builder, boundaryOff);
        return PoiVersion.endPoiVersion(builder);
    }

    private int copyGeometryTable(FlatBufferBuilder builder, Geometry geometry) {
        if (geometry == null || geometry.dataLength() == 0) return 0;
        ByteBuffer buffer = geometry.dataAsByteBuffer();
        if (buffer != null) {
            return Geometry.createGeometry(builder, Geometry.createDataVector(builder, buffer), geometry.format());
        }
        int len = geometry.dataLength();
        byte[] data = new byte[len];
        for (int i = 0; i < len; i++) data[i] = (byte) geometry.data(i);
        return Geometry.createGeometry(builder, Geometry.createDataVector(builder, data), geometry.format());
    }

    private org.locationtech.jts.geom.Geometry buildGeometryFromWay(long wayId, RocksDB nodeCache, RocksDB wayIndexDb, ImportStatistics stats) {
        try {
            byte[] nodeSeq = wayIndexDb.get(s2Helper.longToByteArray(wayId));
            List<Coordinate> coords = buildCoordinatesFromWay(nodeCache, nodeSeq);

            if (coords == null || coords.size() < 3) {
                return null;
            }

            if (!coords.getFirst().equals2D(coords.getLast())) {
                coords.add(new Coordinate(coords.getFirst()));
            }

            if (coords.size() < 4) {
                return null;
            }

            LinearRing shell = GEOMETRY_FACTORY.createLinearRing(coords.toArray(new Coordinate[0]));
            return GEOMETRY_FACTORY.createPolygon(shell);
        } catch (Exception e) {
            stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.GEOMETRY, wayId, "build-building-geometry", e);
            return null;
        }
    }

    private org.locationtech.jts.geom.Geometry buildGeometryFromRelRec(RelRec rec, RocksDB nodeCache, RocksDB wayIndexDb, ImportStatistics stats) {
        List<List<Coordinate>> outerRings = buildConnectedRings(toList(rec.outer), nodeCache, wayIndexDb);
        List<List<Coordinate>> innerRings = buildConnectedRings(toList(rec.inner), nodeCache, wayIndexDb);
        return polygonizeRings(outerRings, innerRings, rec.osmId, stats);
    }

    private org.locationtech.jts.geom.Geometry polygonizeRings(List<List<Coordinate>> outerRings,
                                                                List<List<Coordinate>> innerRings,
                                                                long osmId,
                                                                ImportStatistics stats) {
        List<Polygon> shells = ringsToPolygons(outerRings, osmId, stats, "outer");
        if (shells.isEmpty()) return null;

        List<Polygon> holes = ringsToPolygons(innerRings, osmId, stats, "inner");
        List<Polygon> result = new ArrayList<>(shells.size());
        for (Polygon shell : shells) {
            List<LinearRing> assignedHoles = new ArrayList<>();
            for (Polygon hole : holes) {
                LinearRing ring = (LinearRing) hole.getExteriorRing();
                if (ring.getNumPoints() < 4) continue;
                Coordinate probe = ring.getCoordinateN(0);
                if (shell.getEnvelopeInternal().contains(probe)
                        && shell.contains(GEOMETRY_FACTORY.createPoint(probe))) {
                    assignedHoles.add(ring);
                }
            }
            Polygon polygon = shell;
            if (!assignedHoles.isEmpty()) {
                polygon = GEOMETRY_FACTORY.createPolygon(
                        (LinearRing) shell.getExteriorRing(),
                        assignedHoles.toArray(new LinearRing[0]));
            }
            if (!polygon.isValid()) {
                try {
                    org.locationtech.jts.geom.Geometry repaired = polygon.buffer(0);
                    org.locationtech.jts.geom.Geometry polygonal = polygonalPart(repaired);
                    if (polygonal != null && !polygonal.isEmpty()) {
                        for (int i = 0; i < polygonal.getNumGeometries(); i++) {
                            org.locationtech.jts.geom.Geometry part = polygonal.getGeometryN(i);
                            if (part instanceof Polygon p && p.isValid()) {
                                result.add(p);
                            }
                        }
                        continue;
                    }
                } catch (Exception e) {
                    stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                            Kind.GEOMETRY, osmId, "repair-polygon", e);
                }
            }
            result.add(polygon);
        }
        if (result.isEmpty()) return null;

        org.locationtech.jts.geom.Geometry combined = result.size() == 1
                ? result.getFirst()
                : GEOMETRY_FACTORY.createMultiPolygon(result.toArray(new Polygon[0]));
        if (!combined.isValid()) {
            try {
                combined = combined.buffer(0);
            } catch (Exception e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                        Kind.GEOMETRY, osmId, "repair-multipolygon", e);
                return null;
            }
        }
        return combined == null || combined.isEmpty() ? null : combined;
    }

    private List<Polygon> ringsToPolygons(List<List<Coordinate>> rings,
                                          long osmId,
                                          ImportStatistics stats,
                                          String role) {
        List<Polygon> polygons = new ArrayList<>();
        for (List<Coordinate> ring : rings) {
            try {
                LinearRing linearRing = GEOMETRY_FACTORY.createLinearRing(ring.toArray(new Coordinate[0]));
                Polygon polygon = GEOMETRY_FACTORY.createPolygon(linearRing);
                org.locationtech.jts.geom.Geometry repaired;
                try {
                    // JTS can consider a ring valid while GEOS-style consumers reject the
                    // self-intersection. GeometryFixer nodes and repairs it unconditionally.
                    repaired = org.locationtech.jts.geom.util.GeometryFixer.fix(polygon);
                } catch (Exception fixFailure) {
                    repaired = polygon.buffer(0);
                }
                if (repaired != null && !repaired.isEmpty()) {
                    for (int i = 0; i < repaired.getNumGeometries(); i++) {
                        org.locationtech.jts.geom.Geometry part = repaired.getGeometryN(i);
                        if (part instanceof Polygon repairedPolygon && repairedPolygon.isValid()
                                && !repairedPolygon.isEmpty()) {
                            polygons.add(repairedPolygon);
                        }
                    }
                }
            } catch (Exception e) {
                stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                        Kind.GEOMETRY, osmId, "createLinearRing-" + role, e);
            }
        }
        return polygons;
    }

    private org.locationtech.jts.geom.Geometry unionPolygons(List<Polygon> polygons) {
        if (polygons.size() == 1) {
            return polygons.getFirst();
        }
        org.locationtech.jts.geom.Geometry multi = GEOMETRY_FACTORY.createMultiPolygon(
                polygons.toArray(new Polygon[0]));
        try {
            org.locationtech.jts.geom.Geometry union = UnaryUnionOp.union(multi);
            org.locationtech.jts.geom.Geometry polygonal = polygonalPart(union);
            return polygonal != null && !polygonal.isEmpty() ? polygonal : multi;
        } catch (Exception ignored) {
            return multi;
        }
    }

    private org.locationtech.jts.geom.Geometry polygonalPart(org.locationtech.jts.geom.Geometry geometry) {
        if (geometry == null || geometry.isEmpty()) {
            return geometry;
        }
        if (geometry instanceof Polygon || geometry instanceof MultiPolygon) {
            return geometry;
        }
        List<Polygon> polygons = new ArrayList<>();
        collectPolygons(geometry, polygons);
        if (polygons.isEmpty()) {
            return null;
        }
        return polygons.size() == 1
                ? polygons.getFirst()
                : GEOMETRY_FACTORY.createMultiPolygon(polygons.toArray(new Polygon[0]));
    }

    private void collectPolygons(org.locationtech.jts.geom.Geometry geometry, List<Polygon> target) {
        for (int i = 0; i < geometry.getNumGeometries(); i++) {
            org.locationtech.jts.geom.Geometry part = geometry.getGeometryN(i);
            if (part instanceof Polygon polygon) {
                if (!polygon.isEmpty()) {
                    target.add(polygon);
                }
            } else if (part instanceof GeometryCollection) {
                collectPolygons(part, target);
            }
        }
    }

    private List<Long> toList(long[] arr) {
        if (arr == null) return Collections.emptyList();
        List<Long> l = new ArrayList<>(arr.length);
        for (long v : arr) l.add(v);
        return l;
    }

    private List<Coordinate> buildCoordinatesFromWay(RocksDB nodeCache, byte[] nodeSeq) {
        try {
            if (nodeSeq == null) return null;
            long[] nodeIds = s2Helper.byteArrayToLongArray(nodeSeq);
            if (nodeIds.length < 2) return null;

            List<byte[]> keys = new ArrayList<>(nodeIds.length);
            for (long nid : nodeIds) keys.add(s2Helper.longToByteArray(nid));
            List<byte[]> values = nodeCache.multiGetAsList(keys);
            if (values.size() != keys.size()) return null;

            List<Coordinate> coordinates = new ArrayList<>(nodeIds.length);
            for (byte[] value : values) {
                if (value != null && value.length == 16) {
                    ByteBuffer buffer = ByteBuffer.wrap(value);
                    coordinates.add(new Coordinate(buffer.getDouble(8), buffer.getDouble(0)));
                } else return null;
            }
            return coordinates.size() >= 2 ? coordinates : null;
        } catch (Exception e) {
            return null;
        }
    }

    private boolean isPoiFastKey(String key) {
        return switch (key) {
            case "amenity", "shop", "tourism", "leisure", "natural", "office", "craft", "healthcare", "emergency",
                 "historic", "man_made", "place", "sport", "public_transport", "railway", "aeroway", "building" -> true;
            case null, default -> false;
        };
    }

    boolean isPoi(OsmEntity entity) {
        if (entity.getNumberOfTags() == 0) return false;

        boolean isInterestingBuilding = false;

        for (int i = 0; i < entity.getNumberOfTags(); i++) {
            OsmTag tag = entity.getTag(i);
            String key = tag.getKey();
            String val = tag.getValue();

            switch (key) {
                case "amenity":
                    return switch (val) {
                        case "bench", "drinking_water", "waste_basket", "bicycle_parking",
                             "vending_machine", "parking_entrance", "fire_hydrant",
                             "charging_station" -> false;
                        default -> true;
                    };

                case "healthcare":
                    return true;

                case "emergency":
                    return switch (val) {
                        case "fire_hydrant", "fire_service_inlet", "defibrillator", "fire_extinguisher",
                             "siren", "life_ring", "lifeline", "phone", "drinking_water", "yes" -> false;
                        default -> true;
                    };

                case "building":
                    isInterestingBuilding = true;
                    break;

                case "natural":
                    // Filter out natural features that are not useful as POIs
                    return switch (val) {
                        case "tree", "wood", "scrub", "heath", "grassland", "fell",
                             "bare_rock", "scree", "shingle", "sand", "mud" -> false;
                        default -> true;
                    };

                case "shop", "tourism", "leisure", "office", "craft", "place",
                     "historic", "public_transport", "aeroway":
                    return !key.equals("leisure") || !List.of("picnic_table", "swimming_pool").contains(val);

                case "railway":
                    if ("station".equals(val)) return true;
                    break;
                case "man_made":
                    return false;

                default:
                    if (isPoiFastKey(key)) return true;
            }
        }

        return isInterestingBuilding;
    }

    private boolean isAdministrativeBoundaryWay(OsmWay way) {
        for (int i = 0; i < way.getNumberOfTags(); i++) {
            OsmTag tag = way.getTag(i);
            if ("boundary".equals(tag.getKey()) && "administrative".equals(tag.getValue())) return true;
            if ("admin_level".equals(tag.getKey())) return true;
        }
        return false;
    }

    private boolean isAdministrativeBoundary(OsmRelation relation) {
        boolean area = false, hasAdminLevel = false, isoCountry = false, linear = false;
        for (int i = 0; i < relation.getNumberOfTags(); i++) {
            OsmTag tag = relation.getTag(i);
            if ("boundary".equals(tag.getKey())
                    && ("administrative".equals(tag.getValue()) || "disputed".equals(tag.getValue()))) {
                area = true;
            }
            if ("admin_level".equals(tag.getKey())) hasAdminLevel = true;
            if ("type".equals(tag.getKey())
                    && ("multilinestring".equals(tag.getValue())
                        || "linestring".equals(tag.getValue())
                        || "route".equals(tag.getValue()))) {
                linear = true;
            }
            if ("ISO3166-1".equals(tag.getKey()) || "ISO3166-1:alpha2".equals(tag.getKey())) isoCountry = true;
        }
        if (linear) return false;
        return area && (hasAdminLevel || isoCountry);
    }

    private List<List<Coordinate>> buildConnectedRings(List<Long> wayIds, RocksDB nodeCache, RocksDB wayIndexDb) {
        if (wayIds.isEmpty()) return Collections.emptyList();
        Map<Long, List<Coordinate>> wayCoordinates = new HashMap<>();
        for (Long wayId : wayIds) {
            byte[] nodeSeq = null;
            try {
                nodeSeq = wayIndexDb.get(s2Helper.longToByteArray(wayId));
            } catch (RocksDBException ignored) {

            }
            List<Coordinate> coords = buildCoordinatesFromWay(nodeCache, nodeSeq);
            if (coords != null && coords.size() >= 2) wayCoordinates.put(wayId, coords);
        }
        return stitchRings(wayCoordinates);
    }

    private List<List<Coordinate>> stitchRings(Map<Long, List<Coordinate>> wayCoordinates) {
        if (wayCoordinates.isEmpty()) return Collections.emptyList();

        // Endpoint lookup keeps the common case O(ways) instead of scanning every remaining way
        // for every segment. The fallback scan below preserves the antimeridian/near-match
        // behaviour of the original implementation.
        Map<EndpointKey, List<Long>> byStart = new HashMap<>();
        Map<EndpointKey, List<Long>> byEnd = new HashMap<>();
        for (Map.Entry<Long, List<Coordinate>> entry : wayCoordinates.entrySet()) {
            List<Coordinate> way = entry.getValue();
            if (way.size() < 2) continue;
            byStart.computeIfAbsent(EndpointKey.of(way.getFirst()), _ -> new ArrayList<>()).add(entry.getKey());
            byEnd.computeIfAbsent(EndpointKey.of(way.getLast()), _ -> new ArrayList<>()).add(entry.getKey());
        }

        List<List<Coordinate>> rings = new ArrayList<>();
        Set<Long> usedWays = new HashSet<>();
        Iterator<Long> order = wayCoordinates.keySet().iterator();
        while (usedWays.size() < wayCoordinates.size()) {
            Long startWayId = null;
            while (order.hasNext()) {
                Long candidate = order.next();
                if (!usedWays.contains(candidate)) {
                    startWayId = candidate;
                    break;
                }
            }
            if (startWayId == null) break;

            List<Coordinate> ring = new ArrayList<>(wayCoordinates.get(startWayId));
            usedWays.add(startWayId);
            boolean found;
            do {
                found = false;
                Coordinate ringEnd = ring.getLast();
                Long nextWayId = findNextWay(ringEnd, wayCoordinates, usedWays, byStart, byEnd);
                if (nextWayId == null) break;

                List<Coordinate> nextWay = wayCoordinates.get(nextWayId);
                Coordinate nextStart = nextWay.getFirst();
                Coordinate nextEnd = nextWay.getLast();
                if (ringEnd.equals2D(nextStart)) {
                    ring.addAll(nextWay.subList(1, nextWay.size()));
                } else if (ringEnd.equals2D(nextEnd)) {
                    appendReversed(ring, nextWay);
                } else {
                    double wrapOffset = antimeridianWrapOffset(ringEnd, nextStart);
                    if (wrapOffset != 0) {
                        addUnwrappedCoords(ring, nextWay, wrapOffset);
                    } else {
                        wrapOffset = antimeridianWrapOffset(ringEnd, nextEnd);
                        if (wrapOffset != 0) {
                            addUnwrappedCoordsReversed(ring, nextWay, wrapOffset);
                        }
                    }
                }
                usedWays.add(nextWayId);
                found = true;
            } while (found);

            if (ring.size() >= 3 && !ring.getFirst().equals2D(ring.getLast())) {
                ring.add(new Coordinate(ring.getFirst()));
            }
            if (ring.size() >= 4) rings.add(ring);
        }
        return rings;
    }

    private Long findNextWay(Coordinate ringEnd,
                             Map<Long, List<Coordinate>> wayCoordinates,
                             Set<Long> usedWays,
                             Map<EndpointKey, List<Long>> byStart,
                             Map<EndpointKey, List<Long>> byEnd) {
        EndpointKey key = EndpointKey.of(ringEnd);
        Long next = firstUnused(byStart.get(key), usedWays);
        if (next != null) return next;
        next = firstUnused(byEnd.get(key), usedWays);
        if (next != null) return next;

        // Slow path for antimeridian wrap and near-endpoint matches. It is only reached for
        // rings that cross the date line or have slightly mismatched coordinates.
        for (Map.Entry<Long, List<Coordinate>> entry : wayCoordinates.entrySet()) {
            if (usedWays.contains(entry.getKey())) continue;
            List<Coordinate> way = entry.getValue();
            if (ringEnd.equals2D(way.getFirst()) || ringEnd.equals2D(way.getLast())
                    || antimeridianWrapOffset(ringEnd, way.getFirst()) != 0
                    || antimeridianWrapOffset(ringEnd, way.getLast()) != 0) {
                return entry.getKey();
            }
        }
        return null;
    }

    private Long firstUnused(List<Long> ids, Set<Long> usedWays) {
        if (ids == null) return null;
        for (Long id : ids) {
            if (!usedWays.contains(id)) return id;
        }
        return null;
    }

    private void appendReversed(List<Coordinate> ring, List<Coordinate> way) {
        for (int i = way.size() - 2; i >= 0; i--) {
            ring.add(way.get(i));
        }
    }

    private void addUnwrappedCoordsReversed(List<Coordinate> ring, List<Coordinate> way, double offset) {
        for (int i = way.size() - 2; i >= 0; i--) {
            Coordinate c = way.get(i);
            ring.add(new Coordinate(c.x + offset, c.y));
        }
    }

    static double antimeridianWrapOffset(Coordinate a, Coordinate b) {
        if (Math.abs(a.y - b.y) > 0.001) return 0;
        double dLonDirect = b.x - a.x;
        double dLonShort = ((dLonDirect + 180) % 360) - 180;
        if (Math.abs(dLonShort) < 2.0 && Math.abs(dLonDirect) > 170) {
            return dLonDirect < 0 ? 360.0 : -360.0;
        }
        return 0;
    }

    static void addUnwrappedCoords(List<Coordinate> ring, List<Coordinate> way, double offset) {
        for (int i = 1; i < way.size(); i++) {
            Coordinate c = way.get(i);
            ring.add(new Coordinate(c.x + offset, c.y));
        }
    }

    private void storeBoundary(long osmId, int level, String name, String code,
                               org.locationtech.jts.geom.Geometry geometry,
                               RocksBatchWriter boundariesWriter, RocksDB gridsIndexDb) throws Exception {
        FlatBufferBuilder fbb = new FlatBufferBuilder(1024);
        byte[] wkb = new WKBWriter().write(geometry);
        int geomDataOffset = Geometry.createDataVector(fbb, wkb);
        int geomOffset = Geometry.createGeometry(fbb, geomDataOffset, 0);
        Envelope mbr = geometry.getEnvelopeInternal();
        boolean antimeridianCrossing = mbr.getWidth() > 180;

        double mirMinX = 0, mirMinY = 0, mirMaxX = 0, mirMaxY = 0;
        boolean hasMir = false;
        if (!antimeridianCrossing) {
            try {
                MaximumInscribedCircle mic = new MaximumInscribedCircle(geometry, 0.00001);
                double radius = mic.getRadiusLine().getLength();
                if (radius > 0) {
                    Coordinate center = mic.getCenter().getCoordinate();
                    double offset = radius / Math.sqrt(2);
                    mirMinX = center.x - offset;
                    mirMinY = center.y - offset;
                    mirMaxX = center.x + offset;
                    mirMaxY = center.y + offset;
                    hasMir = true;
                }
            } catch (Exception e) {
                // MIR computation failed
            }
        }

        int nameOffset = fbb.createString(name != null ? name : "Unknown");
        int codeOffset = fbb.createString(code != null ? code : "");
        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, osmId);
        Boundary.addLevel(fbb, level);
        Boundary.addName(fbb, nameOffset);
        Boundary.addCode(fbb, codeOffset);
        Boundary.addMinX(fbb, mbr.getMinX());
        Boundary.addMinY(fbb, mbr.getMinY());
        Boundary.addMaxX(fbb, mbr.getMaxX());
        Boundary.addMaxY(fbb, mbr.getMaxY());
        if (hasMir) {
            Boundary.addMirMinX(fbb, mirMinX);
            Boundary.addMirMinY(fbb, mirMinY);
            Boundary.addMirMaxX(fbb, mirMaxX);
            Boundary.addMirMaxY(fbb, mirMaxY);
        }
        Boundary.addGeometry(fbb, geomOffset);
        int root = Boundary.endBoundary(fbb);
        fbb.finish(root);

        ArrayList<S2CellId> covering = gridCells(boundaryGridCovering(geometry, osmId, null));
        if (covering != null && !covering.isEmpty()) {
            batchUpdateGridIndex(gridsIndexDb, covering, osmId);
        }

        boundariesWriter.put(s2Helper.longToByteArray(osmId), fbb.sizedByteArray());
    }

    private void batchUpdateGridIndex(RocksDB gridIndexDb, ArrayList<S2CellId> cells, long osmId) throws RocksDBException {
        final int CHUNK_SIZE = 5_000;
        for (int offset = 0; offset < cells.size(); offset += CHUNK_SIZE) {
            int end = Math.min(offset + CHUNK_SIZE, cells.size());

            List<byte[]> keys = new ArrayList<>(end - offset);
            for (int i = offset; i < end; i++) {
                keys.add(s2Helper.longToByteArray(cells.get(i).id()));
            }

            synchronized (this) {
                List<byte[]> existing = gridIndexDb.multiGetAsList(keys);

                try (WriteBatch batch = new WriteBatch();
                     WriteOptions wo = new WriteOptions().setDisableWAL(true)) {
                    for (int i = 0; i < keys.size(); i++) {
                        byte[] ex = existing.get(i);
                        long[] newArray;
                        if (ex == null) {
                            newArray = new long[]{osmId};
                        } else {
                            long[] old = s2Helper.byteArrayToLongArray(ex);
                            boolean found = false;
                            for (long id : old) {
                                if (id == osmId) {
                                    found = true;
                                    break;
                                }
                            }
                            if (found) continue;
                            newArray = Arrays.copyOf(old, old.length + 1);
                            newArray[old.length] = osmId;
                        }
                        batch.put(keys.get(i), s2Helper.longArrayToByteArray(newArray));
                    }
                    gridIndexDb.write(wo, batch);
                }
            }
        }
    }

    private boolean looksLikeHistoryInput(Path path) {
        String name = path.getFileName() != null ? path.getFileName().toString().toLowerCase(Locale.ROOT) : "";
        return name.contains(".osh.") || name.endsWith(".osh.pbf") || name.contains("history");
    }

    private void withPbfIterator(Path pbfFile, ConsumerWithException<OsmIterator> consumer) throws Exception {
        withPbfIterator(pbfFile, false, consumer);
    }

    private void withPbfIterator(Path pbfFile, boolean fetchMetadata, ConsumerWithException<OsmIterator> consumer) throws Exception {
        try (RandomAccessFile file = new RandomAccessFile(pbfFile.toFile(), "r"); FileChannel channel = file.getChannel()) {

            long fileSize = channel.size();

            InputStream inputStream = new InputStream() {
                private long position = 0;
                private ByteBuffer currentBuffer = null;

                private void refillBuffer() throws IOException {
                    if (position >= fileSize) {
                        currentBuffer = null;
                        return;
                    }

                    long remaining = fileSize - position;
                    int toRead = (int) Math.min(fileReadWindowSize, remaining);

                    currentBuffer = ByteBuffer.allocate(toRead);
                    int bytesRead = channel.read(currentBuffer, position);

                    if (bytesRead <= 0) {
                        currentBuffer = null;
                        return;
                    }

                    currentBuffer.flip();
                    position += bytesRead;
                }

                @Override
                public int read() throws IOException {
                    if (currentBuffer == null || !currentBuffer.hasRemaining()) {
                        refillBuffer();
                        if (currentBuffer == null || !currentBuffer.hasRemaining()) {
                            return -1;
                        }
                    }
                    return currentBuffer.get() & 0xFF;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    if (currentBuffer == null || !currentBuffer.hasRemaining()) {
                        refillBuffer();
                        if (currentBuffer == null || !currentBuffer.hasRemaining()) {
                            return -1;
                        }
                    }

                    int available = currentBuffer.remaining();
                    int toRead = Math.min(len, available);
                    currentBuffer.get(b, off, toRead);
                    return toRead;
                }
            };

            consumer.accept(new PbfIterator(inputStream, fetchMetadata));
        }
    }

    private String centerText(String text) {
        int pad = (80 - text.length()) / 2;
        return " ".repeat(Math.max(0, pad)) + text;
    }

    private void printHeader(List<String> pbfFilePaths, String dataDir) {
        System.out.println("\n\033[1;34m" + "=".repeat(80) + "\n" + centerText("PAIKKA IMPORT STARTING") + "\n" + "=".repeat(80) + "\033[0m\n");
        System.out.println("PBF Files (" + pbfFilePaths.size() + "):");
        pbfFilePaths.forEach(p -> System.out.println("  - " + p));
        System.out.println("Data Dir: " + dataDir);
        System.out.println("Max Import Threads: " + config.getImportConfiguration().getThreads());
        System.out.println("History enabled: " + config.getImportConfiguration().isHistoryEnabled());
        long maxHeapBytes = Runtime.getRuntime().maxMemory();
        String maxHeapSize = (maxHeapBytes == Long.MAX_VALUE) ? "unlimited" : (maxHeapBytes / (1024 * 1024 * 1024)) + "GB";
        System.out.println("Max Heap: " + maxHeapSize);
        System.out.println("File window size: " + (this.fileReadWindowSize / (1024 * 1024)) + "MB");
        System.out.println("Sharding Chunk Size: " + this.config.getImportConfiguration().getChunkSize());
    }

    private ExecutorService createExecutorService(int maxThreads) {
        if (maxThreads <= 0) {
            return Executors.newVirtualThreadPerTaskExecutor();
        } else {
            return Executors.newFixedThreadPool(maxThreads);
        }
    }

    private void cleanupDatabase(Path dbPath) {
        if (Files.exists(dbPath)) {
            try {
                Files.walk(dbPath).sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.delete(path);
                    } catch (IOException e) {
                        System.err.println("Warning: Could not delete " + path + ": " + e.getMessage());
                    }
                });
                System.out.println("Cleaned up existing database: " + dbPath.getFileName());
            } catch (IOException e) {
                System.err.println("Warning: Could not clean up database " + dbPath + ": " + e.getMessage());
            }
        }
    }

    private long computeDirectorySize(Path root) {
        if (root == null || !Files.exists(root)) return 0L;
        try (Stream<Path> s = Files.walk(root)) {
            return s.filter(p -> {
                try {
                    return Files.isRegularFile(p);
                } catch (Exception e) {
                    return false;
                }
            }).mapToLong(p -> {
                try {
                    return Files.size(p);
                } catch (IOException e) {
                    return 0L;
                }
            }).sum();
        } catch (IOException e) {
            return 0L;
        }
    }

    private void recordSizeMetrics(ImportStatistics stats,
                                   Path shardsDbPath,
                                   Path boundariesDbPath,
                                   Path buildingsDbPath,
                                   Path appendBuildingDbPath,
                                   Path gridIndexDbPath,
                                   Path buildingGridIndexDbPath,
                                   Path nodeCacheDbPath,
                                   Path wayIndexDbPath,
                                   Path boundaryWayIndexDbPath,
                                   Path neededNodesDbPath,
                                   Path relIndexDbPath,
                                   Path poiIndexDbPath,
                                   Path appendDbPath,
                                   Path poiVersionDbPath,
                                   Path wayVersionDbPath,
                                   Path relVersionDbPath,
                                   Path nodeVersionDbPath) {
        long shards = computeDirectorySize(shardsDbPath);
        long boundaries = computeDirectorySize(boundariesDbPath);
        long buildings = computeDirectorySize(buildingsDbPath);
        long dataset = shards + boundaries + buildings;

        long grid = computeDirectorySize(gridIndexDbPath);
        long buildingGrid = computeDirectorySize(buildingGridIndexDbPath);
        long node = computeDirectorySize(nodeCacheDbPath);
        long way = computeDirectorySize(wayIndexDbPath);
        long boundaryWay = computeDirectorySize(boundaryWayIndexDbPath);
        long needed = computeDirectorySize(neededNodesDbPath);
        long rel = computeDirectorySize(relIndexDbPath);
        long poi = computeDirectorySize(poiIndexDbPath);
        long append = computeDirectorySize(appendDbPath);
        long appendBuilding = computeDirectorySize(appendBuildingDbPath);
        long poiVersion = computeDirectorySize(poiVersionDbPath);
        long wayVersion = computeDirectorySize(wayVersionDbPath);
        long relVersion = computeDirectorySize(relVersionDbPath);
        long nodeVersion = computeDirectorySize(nodeVersionDbPath);
        long tmpTotal = grid + buildingGrid + node + way + boundaryWay + needed + rel + poi
                + append + appendBuilding + poiVersion + wayVersion + relVersion + nodeVersion;

        stats.setShardsBytes(shards);
        stats.setBoundariesBytes(boundaries);
        stats.setBuildingsBytes(buildings);
        stats.setDatasetBytes(dataset);

        stats.setTmpGridBytes(grid);
        stats.setTmpBuildingGridBytes(buildingGrid);
        stats.setTmpNodeBytes(node);
        stats.setTmpWayBytes(way);
        stats.setTmpBoundaryWayBytes(boundaryWay);
        stats.setTmpNeededBytes(needed);
        stats.setTmpRelBytes(rel);
        stats.setTmpPoiBytes(poi);
        stats.setTmpAppendBytes(append);
        stats.setTmpTotalBytes(tmpTotal);
    }


    private record PoiData(long id, double lat, double lon, String type, String subtype, List<NameData> names,
                           AddressData address, List<HierarchyCache.SimpleHierarchyItem> hierarchy,
                           EncodedGeometry boundary, int osmType, List<HistoryEntry> timeline) {
    }

    private record NameData(String lang, String text) {
    }

    private record AddressData(String street, String houseNumber, String postcode, String city, String country) {
    }

    private record BoundaryResultLite(long osmId, int level, String name, String code, org.locationtech.jts.geom.Geometry geometry) {
    }

    private record BoundaryVersionData(long validFrom, long validTo, int version, int level,
                                       String name, String code, org.locationtech.jts.geom.Geometry geometry) {
        BoundaryVersionData withValidity(long from, long to) {
            return new BoundaryVersionData(from, to, version, level, name, code, geometry);
        }
    }

    private record BoundaryBoxes(Envelope mbr, double mirMinX, double mirMinY,
                                 double mirMaxX, double mirMaxY, boolean hasMir) {
    }

    private record EndpointKey(double lon, double lat) {
        static EndpointKey of(Coordinate coordinate) {
            return new EndpointKey(coordinate.x == 0.0 ? 0.0 : coordinate.x,
                    coordinate.y == 0.0 ? 0.0 : coordinate.y);
        }
    }

    private record WayCoordinateKey(long wayId, long timestamp) {
    }

    private static final class BoundaryWayVersions {
        private final List<WayVersionRec> versions;

        private BoundaryWayVersions(List<WayVersionRec> versions) {
            this.versions = versions;
        }

        private WayVersionRec at(long timestamp) {
            int low = 0;
            int high = versions.size() - 1;
            WayVersionRec selected = null;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                WayVersionRec candidate = versions.get(mid);
                if (candidate.timestamp <= timestamp) {
                    selected = candidate;
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }
            return selected;
        }
    }

    private static final class BoundaryEvent {
        private RelVersionRec relationVersion;
        private final Set<Long> changedOuterWays = new HashSet<>();
        private final Set<Long> changedInnerWays = new HashSet<>();

        private BoundaryEvent(RelVersionRec relationVersion) {
            this.relationVersion = relationVersion;
        }
    }

    private final class BoundaryBuildContext {
        private final long osmId;
        private final RocksDB nodeVersionDb;
        private final RocksDB wayVersionDb;
        private final ImportStatistics stats;
        private final Map<Long, BoundaryWayVersions> ways = new HashMap<>();
        private final Map<WayCoordinateKey, List<Coordinate>> coordinates = new HashMap<>();

        private BoundaryBuildContext(long osmId, RocksDB nodeVersionDb, RocksDB wayVersionDb,
                                     ImportStatistics stats) {
            this.osmId = osmId;
            this.nodeVersionDb = nodeVersionDb;
            this.wayVersionDb = wayVersionDb;
            this.stats = stats;
        }

        private void ensureWays(RelRec rec) {
            for (long wayId : rec.outer) {
                ways.computeIfAbsent(wayId, this::loadWayVersions);
            }
            for (long wayId : rec.inner) {
                ways.computeIfAbsent(wayId, this::loadWayVersions);
            }
        }

        private BoundaryWayVersions loadWayVersions(long wayId) {
            byte[] start = new byte[16];
            ByteBuffer.wrap(start).putLong(wayId).putLong(0L);
            List<WayVersionRec> versions = new ArrayList<>();
            try {
                RocksIterator it = threadIterator(historicalWayTimelineIterator, wayVersionDb);
                it.seek(start);
                while (it.isValid()) {
                    byte[] key = it.key();
                    ByteBuffer buffer = ByteBuffer.wrap(key);
                    long id = buffer.getLong(0);
                    if (id != wayId) break;
                    versions.add(decodeWayVersionRec(it.value(), wayId, buffer.getLong(8)));
                    it.next();
                }
            } catch (Exception ignored) {
            }
            return new BoundaryWayVersions(versions);
        }

        private WayVersionRec wayAt(long wayId, long timestamp) {
            BoundaryWayVersions versions = ways.get(wayId);
            return versions == null ? null : versions.at(timestamp);
        }

        private List<Long> geometryChangeTimestamps(long wayId, long fromExclusive, long toExclusive) {
            if (toExclusive <= fromExclusive) return List.of();
            BoundaryWayVersions wayVersions = ways.get(wayId);
            if (wayVersions == null) return List.of();
            List<Long> result = new ArrayList<>();
            WayVersionRec previous = null;
            for (WayVersionRec current : wayVersions.versions) {
                boolean changed = previous == null || !sameWayGeometry(previous, current);
                if (changed && current.timestamp > fromExclusive && current.timestamp < toExclusive) {
                    result.add(current.timestamp);
                }
                previous = current;
            }
            return result;
        }

        private List<Coordinate> coordinates(WayVersionRec way, long timestamp) {
            WayCoordinateKey key = new WayCoordinateKey(way.wayId, timestamp);
            if (coordinates.containsKey(key)) {
                return coordinates.get(key);
            }
            List<Coordinate> resolved = resolveCoordinatesAt(way.nodeIds, timestamp, nodeVersionDb);
            coordinates.put(key, resolved);
            return resolved;
        }

        private void clearCoordinateCache() {
            coordinates.clear();
        }
    }

    private final class BoundaryGeometryState {
        private RelRec relationVersion;
        private final Map<Long, WayVersionRec> outerVersions = new HashMap<>();
        private final Map<Long, WayVersionRec> innerVersions = new HashMap<>();
        private final Map<Long, List<Coordinate>> outerCoordinates = new HashMap<>();
        private final Map<Long, List<Coordinate>> innerCoordinates = new HashMap<>();
        // Latest resolved coordinate per node id for this relation. Shared ring endpoints are
        // read from here during reconciliation, avoiding two database lookups per way per state.
        private final Map<Long, Coordinate> nodeCoordinates = new HashMap<>();
        private org.locationtech.jts.geom.Geometry geometry;

        private void clear() {
            relationVersion = null;
            outerVersions.clear();
            innerVersions.clear();
            outerCoordinates.clear();
            innerCoordinates.clear();
            nodeCoordinates.clear();
            geometry = null;
        }

        private boolean applyRelationVersion(RelVersionRec version, long timestamp,
                                             BoundaryBuildContext context) {
            RelRec next = version.rec;
            boolean dirty = false;
            if (relationVersion != null) {
                Set<Long> nextOuter = toSet(next.outer);
                Set<Long> nextInner = toSet(next.inner);
                dirty |= outerVersions.keySet().retainAll(nextOuter);
                dirty |= innerVersions.keySet().retainAll(nextInner);
                // Coordinates and versions must be pruned together, otherwise removed members keep
                // contributing stale rings to the geometry.
                dirty |= outerCoordinates.keySet().retainAll(nextOuter);
                dirty |= innerCoordinates.keySet().retainAll(nextInner);
            }
            dirty |= syncWays(outerVersions, outerCoordinates, next.outer, timestamp, context);
            dirty |= syncWays(innerVersions, innerCoordinates, next.inner, timestamp, context);
            relationVersion = next;
            return dirty;
        }

        private boolean applyWayChanges(Set<Long> wayIds, long timestamp,
                                        BoundaryBuildContext context, boolean outer) {
            if (wayIds.isEmpty()) return false;
            Map<Long, WayVersionRec> versions = outer ? outerVersions : innerVersions;
            Map<Long, List<Coordinate>> coordinates = outer ? outerCoordinates : innerCoordinates;
            boolean dirty = false;
            for (long wayId : wayIds) {
                WayVersionRec active = context.wayAt(wayId, timestamp);
                if (active == null || !active.visible || active.nodeIds == null) {
                    if (versions.remove(wayId) != null) {
                        coordinates.remove(wayId);
                        dirty = true;
                    }
                    continue;
                }
                List<Coordinate> resolved = context.coordinates(active, timestamp);
                if (resolved == null || resolved.size() < 2) {
                    if (versions.remove(wayId) != null) {
                        coordinates.remove(wayId);
                        dirty = true;
                    }
                    continue;
                }
                versions.put(wayId, active);
                coordinates.put(wayId, resolved);
                rememberNodeCoordinates(active, resolved);
                dirty = true;
            }
            return dirty;
        }

        private boolean syncWays(Map<Long, WayVersionRec> versions,
                                 Map<Long, List<Coordinate>> coordinates,
                                 long[] wayIds,
                                 long timestamp,
                                 BoundaryBuildContext context) {
            boolean dirty = false;
            for (long wayId : wayIds) {
                WayVersionRec active = context.wayAt(wayId, timestamp);
                WayVersionRec previous = versions.get(wayId);
                if (active == null || !active.visible || active.nodeIds == null) {
                    if (previous != null) {
                        versions.remove(wayId);
                        coordinates.remove(wayId);
                        dirty = true;
                    }
                    continue;
                }
                if (previous != null && sameWayGeometry(previous, active)) {
                    versions.put(wayId, active);
                    continue;
                }
                List<Coordinate> resolved = context.coordinates(active, timestamp);
                if (resolved == null || resolved.size() < 2) {
                    if (previous != null) {
                        versions.remove(wayId);
                        coordinates.remove(wayId);
                        dirty = true;
                    }
                    continue;
                }
                versions.put(wayId, active);
                coordinates.put(wayId, resolved);
                rememberNodeCoordinates(active, resolved);
                dirty = true;
            }
            return dirty;
        }

        private void rememberNodeCoordinates(WayVersionRec way, List<Coordinate> coordinates) {
            if (way.nodeIds == null || coordinates == null
                    || coordinates.size() != way.nodeIds.length) {
                return;
            }
            for (int i = 0; i < way.nodeIds.length; i++) {
                nodeCoordinates.put(way.nodeIds[i], coordinates.get(i));
            }
        }

        private org.locationtech.jts.geom.Geometry buildGeometry(BoundaryBuildContext context, long timestamp) {
            reconcileEndpoints(context, timestamp);
            List<List<Coordinate>> outerRings = stitchRings(outerCoordinates);
            List<List<Coordinate>> innerRings = stitchRings(innerCoordinates);
            return polygonizeRings(outerRings, innerRings, context.osmId, context.stats);
        }

        /**
         * Incremental way updates resolve coordinates at each way's own event timestamp. When a
         * node moves without a way version changing, adjacent ways keep an older coordinate for
         * the shared node, so the ring cannot close and the boundary is stored as fragments.
         *
         * <p>Endpoints are re-resolved at the state timestamp here. Ways sharing a node then get
         * exactly the same coordinate, which is what the ring stitcher requires.</p>
         */
        private void reconcileEndpoints(BoundaryBuildContext context, long timestamp) {
            Map<Long, Coordinate> cache = new HashMap<>();
            reconcileEndpoints(outerVersions, outerCoordinates, context, timestamp, cache);
            reconcileEndpoints(innerVersions, innerCoordinates, context, timestamp, cache);
        }

        private void reconcileEndpoints(Map<Long, WayVersionRec> versions,
                                        Map<Long, List<Coordinate>> coordinates,
                                        BoundaryBuildContext context,
                                        long timestamp,
                                        Map<Long, Coordinate> cache) {
            for (Map.Entry<Long, List<Coordinate>> entry : coordinates.entrySet()) {
                List<Coordinate> coords = entry.getValue();
                WayVersionRec way = versions.get(entry.getKey());
                if (coords == null || coords.size() < 2 || way == null
                        || way.nodeIds == null || way.nodeIds.length < 2) {
                    continue;
                }
                Coordinate first = nodeCoordinateAt(way.nodeIds[0], timestamp, context, cache);
                if (first != null) {
                    coords.set(0, first);
                }
                Coordinate last = nodeCoordinateAt(way.nodeIds[way.nodeIds.length - 1],
                        timestamp, context, cache);
                if (last != null) {
                    coords.set(coords.size() - 1, last);
                }
            }
        }

        private Coordinate nodeCoordinateAt(long nodeId, long timestamp,
                                            BoundaryBuildContext context,
                                            Map<Long, Coordinate> cache) {
            Coordinate known = nodeCoordinates.get(nodeId);
            if (known != null) {
                return known;
            }
            if (cache.containsKey(nodeId)) {
                return cache.get(nodeId);
            }
            NodeVersionRec node = resolveNodeAt(nodeId, timestamp, context.nodeVersionDb);
            Coordinate coordinate = (node != null && node.visible)
                    ? new Coordinate(node.lon, node.lat) : null;
            if (coordinate != null) {
                nodeCoordinates.put(nodeId, coordinate);
            }
            cache.put(nodeId, coordinate);
            return coordinate;
        }
    }

    private record BuildingData(long id, String name, String code, EncodedGeometry geometry, long shardId,
                                List<HistoryEntry> timeline, Set<Long> shardIds) {
        BuildingData(long id, String name, String code, EncodedGeometry geometry, long shardId) {
            this(id, name, code, geometry, shardId, List.of(), Set.of(shardId));
        }
    }

    private record ResolvedPoiState(float lat, float lon, String type, String subtype,
                                    List<HistoryEntry.HistoryName> names,
                                    HistoryEntry.HistoryAddress address,
                                    EncodedGeometry geometry) {
    }

    private record ResolvedGeometry(EncodedGeometry geometry, float lat, float lon) {
    }

    private static class PoiVersionRec {
        long timestamp;
        int version;
        boolean visible;
        boolean candidate;
        double lat = Double.NaN;
        double lon = Double.NaN;
        PoiIndexRec rec;
        long[] nodeIds;
    }

    private static class WayVersionRec {
        long wayId;
        long timestamp;
        int version;
        boolean visible;
        long[] nodeIds;
    }

    private static class NodeVersionRec {
        long timestamp;
        int version;
        boolean visible;
        double lat = Double.NaN;
        double lon = Double.NaN;
    }

    private static class RelVersionRec {
        long timestamp;
        int version;
        boolean visible;
        boolean candidate;
        RelRec rec;
    }

    private static final class GrowableBuffer {
        private byte[] data = new byte[256];
        private int size;

        private void ensure(int extra) {
            if (size + extra <= data.length) return;
            int capacity = data.length;
            while (capacity < size + extra) capacity <<= 1;
            data = java.util.Arrays.copyOf(data, capacity);
        }

        void put(byte value) {
            ensure(1);
            data[size++] = value;
        }

        void put(byte[] value) {
            ensure(value.length);
            System.arraycopy(value, 0, data, size, value.length);
            size += value.length;
        }

        void putInt(int value) {
            ensure(4);
            data[size++] = (byte) (value >>> 24);
            data[size++] = (byte) (value >>> 16);
            data[size++] = (byte) (value >>> 8);
            data[size++] = (byte) value;
        }

        void putLong(long value) {
            putInt((int) (value >>> 32));
            putInt((int) value);
        }

        void putDouble(double value) {
            putLong(Double.doubleToLongBits(value));
        }

        void putFloat(float value) {
            putInt(Float.floatToIntBits(value));
        }

        byte[] array() {
            return java.util.Arrays.copyOf(data, size);
        }
    }

    private Long safeEntityId(EntityContainer container) {
        try {
            OsmEntity e = container.getEntity();
            return e != null ? e.getId() : null;
        } catch (Exception ignore) {
            return null;
        }
    }

    @FunctionalInterface
    private interface ConsumerWithException<T> {
        void accept(T t) throws Exception;
    }

    private static class RocksBatchWriter implements AutoCloseable {
        private final RocksDB db;
        private final WriteOptions writeOptions;
        private final ImportStatistics stats;
        private final int maxOps;
        private final Object lock = new Object();
        private final WriteBatch batch = new WriteBatch();
        private int ops = 0;

        RocksBatchWriter(RocksDB db, int maxOps, ImportStatistics stats) {
            this.db = db;
            this.maxOps = Math.max(1, maxOps);
            this.stats = stats;
            this.writeOptions = new WriteOptions().setDisableWAL(true);
        }

        public void put(byte[] key, byte[] value) throws RocksDBException {
            synchronized (lock) {
                batch.put(key, value);
                ops++;
                if (ops >= maxOps) {
                    flushInternal();
                }
            }
        }

        public void flush() throws RocksDBException {
            synchronized (lock) {
                if (ops > 0) {
                    db.write(writeOptions, batch);
                    stats.incrementRocksDbWrites();
                    batch.clear();
                    ops = 0;
                }
            }
        }

        private void flushInternal() throws RocksDBException {
            db.write(writeOptions, batch);
            stats.incrementRocksDbWrites();
            batch.clear();
            ops = 0;
        }

        @Override
        public void close() throws Exception {
            try {
                flush();
            } finally {
                batch.close();
                if (writeOptions != null) {
                    writeOptions.close();
                }
            }
        }
    }

    private static class PeriodicFlusher implements AutoCloseable {
        private final ScheduledExecutorService scheduler;

        private PeriodicFlusher(ScheduledExecutorService scheduler) {
            this.scheduler = scheduler;
        }

        public static PeriodicFlusher start(String name, long initialDelaySeconds, long periodSeconds, Runnable task) {
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, name);
                t.setDaemon(true);
                return t;
            });
            exec.scheduleAtFixedRate(task, initialDelaySeconds, periodSeconds, TimeUnit.SECONDS);
            return new PeriodicFlusher(exec);
        }

        @Override
        public void close() {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(60, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    private static class PoiIndexRec {
        byte kind;
        long id;
        double lat = Double.NaN;
        double lon = Double.NaN;
        String type;
        String subtype;
        List<NameData> names;
        String street;
        String houseNumber;
        String postcode;
        String city;
        String country;
        // Historical grouping (null/empty for modern imports)
        int osmType;
        long validFrom;
        long validTo;
        int version;
        List<HistoryEntry> timeline;
    }

    private record PoiQueueItem(PoiIndexRec rec, long s2SortKey, byte[] cachedWayNodes) {
    }

    private static class RelRec {
        long osmId;
        int level;
        String name;
        String code;
        long[] outer;
        long[] inner;
        long[] outerRelations;
        long[] innerRelations;
    }

    private PoiIndexRec buildPoiIndexRecFromEntity(OsmEntity e) {
        PoiIndexRec rec = new PoiIndexRec();
        rec.type = "unknown";
        rec.subtype = "";

        boolean hasPoiType = false;
        boolean hasAddressTags = false;

        for (int i = 0; i < e.getNumberOfTags(); i++) {
            OsmTag t = e.getTag(i);
            String k = t.getKey();

            if (isPoiFastKey(k)) {
                rec.type = intern(t.getKey());
                rec.subtype = intern(t.getValue());
                hasPoiType = true;
            }

            if (k.startsWith("addr:")) {
                hasAddressTags = true;
            }
        }

        if (hasAddressTags && !hasPoiType) {
            rec.type = "address";
            rec.subtype = "node";
        }

        List<NameData> names = new ArrayList<>();
        Set<String> dedup = new HashSet<>();

        for (int i = 0; i < e.getNumberOfTags(); i++) {
            OsmTag t = e.getTag(i);
            String k = t.getKey(), v = t.getValue();
            if (v == null || v.trim().isEmpty()) continue;

            if ("name".equals(k)) {
                if (dedup.add("default:" + v)) names.add(new NameData("default", v));
            } else if (k.startsWith("name:")) {
                String lang = intern(k.substring(5));
                if (dedup.add(lang + ":" + v)) names.add(new NameData(lang, v));
            } else if (k.startsWith("addr:")) {
                switch (k) {
                    case "addr:street" -> rec.street = v;
                    case "addr:housenumber" -> rec.houseNumber = v;
                    case "addr:postcode" -> rec.postcode = v;
                    case "addr:city" -> rec.city = v;
                    case "addr:country" -> rec.country = v;
                }
            }
        }

        rec.names = names;
        return rec;
    }

    private RelRec buildRelRec(OsmRelation r) {
        List<Long> outer = new ArrayList<>();
        List<Long> inner = new ArrayList<>();
        List<Long> outerRelations = new ArrayList<>();
        List<Long> innerRelations = new ArrayList<>();
        for (int i = 0; i < r.getNumberOfMembers(); i++) {
            OsmRelationMember m = r.getMember(i);
            if (m.getType() == EntityType.Way) {
                String role = m.getRole();
                if ("outer".equals(role) || role == null || role.isEmpty()) outer.add(m.getId());
                else if ("inner".equals(role)) inner.add(m.getId());
            } else if (m.getType() == EntityType.Relation) {
                // Enclaves are frequently modelled as inner relation members (e.g. Berlin inside
                // Brandenburg), not as inner ways. They are subtracted after all boundaries exist.
                String role = m.getRole();
                if ("inner".equals(role)) innerRelations.add(m.getId());
                else outerRelations.add(m.getId());
            }
        }
        int level = 10;
        String name = null;
        String code = null;
        for (int i = 0; i < r.getNumberOfTags(); i++) {
            OsmTag t = r.getTag(i);
            switch (t.getKey()) {
                case "admin_level" -> {
                    try {
                        level = Integer.parseInt(t.getValue());
                    } catch (NumberFormatException ignore) {
                        level = 10;
                    }
                }
                case "name" -> name = t.getValue();
                case "ISO3166-1" -> code = t.getValue();
                case "ISO3166-1:alpha2" -> {
                    if (code == null) code = t.getValue();
                }
            }
        }
        RelRec rec = new RelRec();
        rec.osmId = r.getId();
        rec.level = level;
        rec.name = name;
        rec.code = code;
        rec.outer = outer.stream().mapToLong(x -> x).toArray();
        rec.inner = inner.stream().mapToLong(x -> x).toArray();
        rec.outerRelations = outerRelations.stream().mapToLong(x -> x).toArray();
        rec.innerRelations = innerRelations.stream().mapToLong(x -> x).toArray();
        return rec;
    }

    private byte[] encodePoiIndexRec(PoiIndexRec rec) {
        if (rec.timeline != null && !rec.timeline.isEmpty()) {
            return encodePoiIndexRecHistory(rec);
        }
        int namesSize = 4;
        for (NameData n : rec.names != null ? rec.names : List.<NameData>of()) {
            byte[] l = bytes(n.lang());
            byte[] t = bytes(n.text());
            namesSize += 4 + l.length + 4 + t.length;
        }
        byte[] typeB = bytes(rec.type);
        byte[] subtypeB = bytes(rec.subtype);
        byte[] streetB = bytes(rec.street);
        byte[] hnB = bytes(rec.houseNumber);
        byte[] pcB = bytes(rec.postcode);
        byte[] cityB = bytes(rec.city);
        byte[] countryB = bytes(rec.country);
        int cap = 16
                + 4 + typeB.length + 4 + subtypeB.length + namesSize + 4 + streetB.length + 4 + hnB.length + 4 + pcB.length + 4 + cityB.length + 4 + countryB.length;
        ByteBuffer bb = ByteBuffer.allocate(cap);
        bb.putDouble(rec.lat);
        bb.putDouble(rec.lon);
        putBytes(bb, typeB);
        putBytes(bb, subtypeB);
        bb.putInt(rec.names != null ? rec.names.size() : 0);
        if (rec.names != null) {
            for (NameData n : rec.names) {
                putBytes(bb, bytes(n.lang()));
                putBytes(bb, bytes(n.text()));
            }
        }
        putBytes(bb, streetB);
        putBytes(bb, hnB);
        putBytes(bb, pcB);
        putBytes(bb, cityB);
        putBytes(bb, countryB);
        return bb.array();
    }

    private byte[] encodePoiIndexRecHistory(PoiIndexRec rec) {
        GrowableBuffer bb = new GrowableBuffer();
        bb.putInt(HISTORY_MAGIC);
        bb.put((byte) rec.osmType);
        bb.putLong(rec.validFrom);
        bb.putLong(rec.validTo);
        bb.putInt(rec.version);
        bb.putDouble(rec.lat);
        bb.putDouble(rec.lon);
        putBytes(bb, bytes(rec.type));
        putBytes(bb, bytes(rec.subtype));
        putNameData(bb, rec.names);
        putAddress(bb, rec.street, rec.houseNumber, rec.postcode, rec.city, rec.country);
        bb.putInt(rec.timeline.size());
        for (HistoryEntry entry : rec.timeline) {
            putHistoryEntry(bb, entry);
        }
        return bb.array();
    }

    private PoiIndexRec decodePoiIndexRec(byte[] b) {
        if (b.length >= 4 && ByteBuffer.wrap(b).getInt(0) == HISTORY_MAGIC) {
            return decodePoiIndexRecHistory(b);
        }
        ByteBuffer bb = ByteBuffer.wrap(b);
        PoiIndexRec rec = new PoiIndexRec();
        rec.lat = bb.getDouble();
        rec.lon = bb.getDouble();
        rec.type = getString(bb);
        rec.subtype = getString(bb);
        int n = bb.getInt();
        List<NameData> names = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            String lang = getString(bb);
            String text = getString(bb);
            names.add(new NameData(lang, text));
        }
        rec.names = names;
        rec.street = getString(bb);
        rec.houseNumber = getString(bb);
        rec.postcode = getString(bb);
        rec.city = getString(bb);
        rec.country = getString(bb);
        return rec;
    }

    private PoiIndexRec decodePoiIndexRecHistory(byte[] b) {
        ByteBuffer bb = ByteBuffer.wrap(b);
        bb.getInt(); // magic
        PoiIndexRec rec = new PoiIndexRec();
        rec.osmType = bb.get() & 0xFF;
        rec.validFrom = bb.getLong();
        rec.validTo = bb.getLong();
        rec.version = bb.getInt();
        rec.lat = bb.getDouble();
        rec.lon = bb.getDouble();
        rec.type = getString(bb);
        rec.subtype = getString(bb);
        rec.names = readNameData(bb);
        AddressData address = readAddress(bb);
        rec.street = address.street();
        rec.houseNumber = address.houseNumber();
        rec.postcode = address.postcode();
        rec.city = address.city();
        rec.country = address.country();
        int count = bb.getInt();
        List<HistoryEntry> timeline = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            timeline.add(readHistoryEntry(bb));
        }
        rec.timeline = timeline;
        return rec;
    }

    private void putHistoryEntry(GrowableBuffer bb, HistoryEntry entry) {
        bb.putLong(entry.validFrom());
        bb.putLong(entry.validTo());
        bb.putInt(entry.version());
        bb.putFloat(entry.lat());
        bb.putFloat(entry.lon());
        putBytes(bb, bytes(entry.type()));
        putBytes(bb, bytes(entry.subtype()));
        putHistoryNames(bb, entry.names());
        putHistoryAddress(bb, entry.address());
        List<HistoryEntry.HistoryHierarchy> hierarchy = entry.hierarchy();
        bb.putInt(hierarchy != null ? hierarchy.size() : 0);
        if (hierarchy != null) {
            for (HistoryEntry.HistoryHierarchy item : hierarchy) {
                bb.putInt(item.level());
                putBytes(bb, bytes(item.type()));
                putBytes(bb, bytes(item.name()));
                bb.putLong(item.osmId());
                putBytes(bb, bytes(item.code()));
            }
        }
        EncodedGeometry geometry = entry.boundary();
        if (geometry == null || geometry.isEmpty()) {
            bb.put((byte) 0);
            bb.putInt(0);
        } else {
            bb.put(geometry.format());
            bb.putInt(geometry.data().length);
            bb.put(geometry.data());
        }
    }

    private HistoryEntry readHistoryEntry(ByteBuffer bb) {
        long validFrom = bb.getLong();
        long validTo = bb.getLong();
        int version = bb.getInt();
        float lat = bb.getFloat();
        float lon = bb.getFloat();
        String type = getString(bb);
        String subtype = getString(bb);
        List<HistoryEntry.HistoryName> names = readHistoryNames(bb);
        HistoryEntry.HistoryAddress address = readHistoryAddress(bb);
        int hierarchyCount = bb.getInt();
        List<HistoryEntry.HistoryHierarchy> hierarchy = new ArrayList<>(hierarchyCount);
        for (int i = 0; i < hierarchyCount; i++) {
            hierarchy.add(new HistoryEntry.HistoryHierarchy(bb.getInt(), getString(bb),
                    getString(bb), bb.getLong(), getString(bb)));
        }
        byte format = bb.get();
        int length = bb.getInt();
        EncodedGeometry geometry = null;
        if (length > 0) {
            byte[] data = new byte[length];
            bb.get(data);
            geometry = new EncodedGeometry(format, data);
        }
        return new HistoryEntry(validFrom, validTo, version, lat, lon, type, subtype,
                names, address, hierarchy, geometry);
    }

    private void putNameData(GrowableBuffer bb, List<NameData> names) {
        bb.putInt(names != null ? names.size() : 0);
        if (names != null) {
            for (NameData name : names) {
                putBytes(bb, bytes(name.lang()));
                putBytes(bb, bytes(name.text()));
            }
        }
    }

    private List<NameData> readNameData(ByteBuffer bb) {
        int count = bb.getInt();
        List<NameData> names = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            names.add(new NameData(getString(bb), getString(bb)));
        }
        return names;
    }

    private void putAddress(GrowableBuffer bb, String street, String houseNumber, String postcode,
                            String city, String country) {
        putBytes(bb, bytes(street));
        putBytes(bb, bytes(houseNumber));
        putBytes(bb, bytes(postcode));
        putBytes(bb, bytes(city));
        putBytes(bb, bytes(country));
    }

    private AddressData readAddress(ByteBuffer bb) {
        return new AddressData(getString(bb), getString(bb), getString(bb), getString(bb), getString(bb));
    }

    private void putHistoryNames(GrowableBuffer bb, List<HistoryEntry.HistoryName> names) {
        bb.putInt(names != null ? names.size() : 0);
        if (names != null) {
            for (HistoryEntry.HistoryName name : names) {
                putBytes(bb, bytes(name.lang()));
                putBytes(bb, bytes(name.text()));
            }
        }
    }

    private List<HistoryEntry.HistoryName> readHistoryNames(ByteBuffer bb) {
        int count = bb.getInt();
        List<HistoryEntry.HistoryName> names = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            names.add(new HistoryEntry.HistoryName(getString(bb), getString(bb)));
        }
        return names;
    }

    private void putHistoryAddress(GrowableBuffer bb, HistoryEntry.HistoryAddress address) {
        if (address == null) {
            putAddress(bb, null, null, null, null, null);
        } else {
            putAddress(bb, address.street(), address.houseNumber(), address.postcode(),
                    address.city(), address.country());
        }
    }

    private HistoryEntry.HistoryAddress readHistoryAddress(ByteBuffer bb) {
        return new HistoryEntry.HistoryAddress(getString(bb), getString(bb), getString(bb),
                getString(bb), getString(bb));
    }

    private byte[] encodeRelRec(RelRec r) {
        byte[] nameB = bytes(r.name);
        byte[] codeB = bytes(r.code);
        int cap = 4
                + 4 + nameB.length
                + 4 + codeB.length
                + 4 + 8 * (r.outer != null ? r.outer.length : 0)
                + 4 + 8 * (r.inner != null ? r.inner.length : 0)
                + 4 + 8 * (r.outerRelations != null ? r.outerRelations.length : 0)
                + 4 + 8 * (r.innerRelations != null ? r.innerRelations.length : 0);
        ByteBuffer bb = ByteBuffer.allocate(cap);
        bb.putInt(r.level);
        putBytes(bb, nameB);
        putBytes(bb, codeB);
        bb.putInt(r.outer != null ? r.outer.length : 0);
        if (r.outer != null) for (long v : r.outer) bb.putLong(v);
        bb.putInt(r.inner != null ? r.inner.length : 0);
        if (r.inner != null) for (long v : r.inner) bb.putLong(v);
        bb.putInt(r.outerRelations != null ? r.outerRelations.length : 0);
        if (r.outerRelations != null) for (long v : r.outerRelations) bb.putLong(v);
        bb.putInt(r.innerRelations != null ? r.innerRelations.length : 0);
        if (r.innerRelations != null) for (long v : r.innerRelations) bb.putLong(v);
        return bb.array();
    }

    private RelRec decodeRelRec(byte[] b, long id) {
        ByteBuffer bb = ByteBuffer.wrap(b);
        RelRec r = new RelRec();
        r.osmId = id;
        r.level = bb.getInt();
        r.name = getString(bb);
        r.code = getString(bb);
        int oc = bb.getInt();
        r.outer = new long[oc];
        for (int i = 0; i < oc; i++) r.outer[i] = bb.getLong();
        int ic = bb.getInt();
        r.inner = new long[ic];
        for (int i = 0; i < ic; i++) r.inner[i] = bb.getLong();
        if (bb.remaining() >= 4) {
            int orc = bb.getInt();
            r.outerRelations = new long[orc];
            for (int i = 0; i < orc; i++) r.outerRelations[i] = bb.getLong();
            int irc = bb.getInt();
            r.innerRelations = new long[irc];
            for (int i = 0; i < irc; i++) r.innerRelations[i] = bb.getLong();
        } else {
            r.outerRelations = new long[0];
            r.innerRelations = new long[0];
        }
        return r;
    }

    private byte[] buildVersionedKey(byte kind, long id, long timestamp, int version) {
        if (timestamp == 0 && version == 0) {
            return buildPoiKey(kind, id);
        }
        return ByteBuffer.allocate(1 + 8 + 8 + 4)
                .put(kind)
                .putLong(id)
                .putLong(timestamp)
                .putInt(version)
                .array();
    }

    private byte[] buildEntityVersionKey(long id, long timestamp) {
        return ByteBuffer.allocate(16).putLong(id).putLong(timestamp).array();
    }

    private long entityTimestampSeconds(OsmEntity entity) {
        OsmMetadata metadata = entity.getMetadata();
        if (metadata == null || metadata.getTimestamp() <= 0) {
            throw new IllegalStateException("Historical import requires timestamp metadata for OSM "
                    + EntityKey.typeName(EntityKey.fromKind(entity instanceof OsmNode ? 'N' : entity instanceof OsmWay ? 'W' : 'R'))
                    + " " + entity.getId() + ". Use a .osh.pbf produced with metadata enabled.");
        }
        return metadata.getTimestamp() / 1000L;
    }

    private int entityVersion(OsmEntity entity) {
        OsmMetadata metadata = entity.getMetadata();
        return metadata == null ? 0 : metadata.getVersion();
    }

    private boolean isVisible(OsmEntity entity) {
        OsmMetadata metadata = entity.getMetadata();
        return metadata == null || metadata.isVisible();
    }

    private byte[] encodePoiVersionRec(PoiVersionRec rec) {
        boolean hasNodes = rec.nodeIds != null;
        byte flags = (byte) ((rec.visible ? 1 : 0) | (rec.candidate ? 2 : 0) | (hasNodes ? 4 : 0));
        GrowableBuffer bb = new GrowableBuffer();
        bb.put(flags);
        bb.putInt(rec.version);
        if (!rec.candidate) {
            return bb.array();
        }
        bb.putDouble(rec.lat);
        bb.putDouble(rec.lon);
        PoiIndexRec r = rec.rec != null ? rec.rec : new PoiIndexRec();
        putBytes(bb, bytes(r.type));
        putBytes(bb, bytes(r.subtype));
        putNameData(bb, r.names);
        putAddress(bb, r.street, r.houseNumber, r.postcode, r.city, r.country);
        bb.putInt(rec.nodeIds != null ? rec.nodeIds.length : 0);
        if (rec.nodeIds != null) {
            for (long nodeId : rec.nodeIds) bb.putLong(nodeId);
        }
        return bb.array();
    }

    private PoiVersionRec decodePoiVersionRec(byte[] b, byte kind, long id, long timestamp) {
        ByteBuffer bb = ByteBuffer.wrap(b);
        PoiVersionRec rec = new PoiVersionRec();
        rec.timestamp = timestamp;
        byte flags = bb.get();
        rec.visible = (flags & 1) != 0;
        rec.candidate = (flags & 2) != 0;
        rec.version = bb.getInt();
        if (!rec.candidate) {
            return rec;
        }
        rec.lat = bb.getDouble();
        rec.lon = bb.getDouble();
        PoiIndexRec r = new PoiIndexRec();
        r.kind = kind;
        r.id = id;
        r.type = getString(bb);
        r.subtype = getString(bb);
        r.names = readNameData(bb);
        AddressData address = readAddress(bb);
        r.street = address.street();
        r.houseNumber = address.houseNumber();
        r.postcode = address.postcode();
        r.city = address.city();
        r.country = address.country();
        int count = bb.getInt();
        if (count > 0) {
            long[] nodeIds = new long[count];
            for (int i = 0; i < count; i++) nodeIds[i] = bb.getLong();
            rec.nodeIds = nodeIds;
        }
        rec.rec = r;
        return rec;
    }

    private byte[] encodeWayVersionRec(WayVersionRec rec) {
        byte flags = (byte) (rec.visible ? 1 : 0);
        ByteBuffer bb = ByteBuffer.allocate(1 + 4 + (rec.visible && rec.nodeIds != null ? 4 + rec.nodeIds.length * 8 : 0));
        bb.put(flags);
        bb.putInt(rec.version);
        if (rec.visible && rec.nodeIds != null) {
            bb.putInt(rec.nodeIds.length);
            for (long nodeId : rec.nodeIds) bb.putLong(nodeId);
        }
        return bb.array();
    }

    private WayVersionRec decodeWayVersionRec(byte[] b, long wayId, long timestamp) {
        ByteBuffer bb = ByteBuffer.wrap(b);
        WayVersionRec rec = new WayVersionRec();
        rec.wayId = wayId;
        rec.timestamp = timestamp;
        byte flags = bb.get();
        rec.visible = (flags & 1) != 0;
        rec.version = bb.getInt();
        if (rec.visible) {
            int count = bb.getInt();
            if (count > 0) {
                long[] nodeIds = new long[count];
                for (int i = 0; i < count; i++) nodeIds[i] = bb.getLong();
                rec.nodeIds = nodeIds;
            }
        }
        return rec;
    }

    private byte[] encodeNodeVersionRec(NodeVersionRec rec) {
        byte flags = (byte) (rec.visible ? 1 : 0);
        ByteBuffer bb = ByteBuffer.allocate(1 + 4 + (rec.visible ? 16 : 0));
        bb.put(flags);
        bb.putInt(rec.version);
        if (rec.visible) {
            bb.putDouble(rec.lat);
            bb.putDouble(rec.lon);
        }
        return bb.array();
    }

    private NodeVersionRec decodeNodeVersionRec(byte[] b, long timestamp) {
        ByteBuffer bb = ByteBuffer.wrap(b);
        NodeVersionRec rec = new NodeVersionRec();
        rec.timestamp = timestamp;
        byte flags = bb.get();
        rec.visible = (flags & 1) != 0;
        rec.version = bb.getInt();
        if (rec.visible) {
            rec.lat = bb.getDouble();
            rec.lon = bb.getDouble();
        }
        return rec;
    }

    private byte[] encodeRelVersionRec(RelVersionRec rec) {
        byte[] payload = rec.candidate ? encodeRelRec(rec.rec) : new byte[0];
        ByteBuffer bb = ByteBuffer.allocate(1 + 4 + 4 + payload.length);
        bb.put((byte) ((rec.visible ? 1 : 0) | (rec.candidate ? 2 : 0)));
        bb.putInt(rec.version);
        bb.putInt(payload.length);
        if (payload.length > 0) bb.put(payload);
        return bb.array();
    }

    private RelVersionRec decodeRelVersionRec(byte[] b, long relId, long timestamp) {
        ByteBuffer bb = ByteBuffer.wrap(b);
        RelVersionRec rec = new RelVersionRec();
        rec.timestamp = timestamp;
        byte flags = bb.get();
        rec.visible = (flags & 1) != 0;
        rec.candidate = (flags & 2) != 0;
        rec.version = bb.getInt();
        int length = bb.getInt();
        if (length > 0) {
            byte[] payload = new byte[length];
            bb.get(payload);
            rec.rec = decodeRelRec(payload, relId);
        }
        return rec;
    }

    private List<HistoryEntry.HistoryName> toHistoryNames(List<NameData> names) {
        List<HistoryEntry.HistoryName> result = new ArrayList<>();
        if (names != null) {
            for (NameData name : names) {
                result.add(new HistoryEntry.HistoryName(name.lang(), name.text()));
            }
        }
        return result;
    }

    private HistoryEntry.HistoryAddress toHistoryAddress(PoiIndexRec rec) {
        if (rec.street == null && rec.houseNumber == null && rec.postcode == null
                && rec.city == null && rec.country == null) {
            return null;
        }
        return new HistoryEntry.HistoryAddress(rec.street, rec.houseNumber, rec.postcode, rec.city, rec.country);
    }

    private List<NameData> toNameData(List<HistoryEntry.HistoryName> names) {
        List<NameData> result = new ArrayList<>();
        if (names != null) {
            for (HistoryEntry.HistoryName name : names) {
                result.add(new NameData(name.lang(), name.text()));
            }
        }
        return result;
    }

    private AddressData toAddressData(HistoryEntry.HistoryAddress address) {
        if (address == null) return null;
        return new AddressData(address.street(), address.houseNumber(), address.postcode(),
                address.city(), address.country());
    }

    private List<HistoryEntry.HistoryHierarchy> toHistoryHierarchy(List<HierarchyCache.SimpleHierarchyItem> hierarchy) {
        List<HistoryEntry.HistoryHierarchy> result = new ArrayList<>();
        if (hierarchy != null) {
            for (HierarchyCache.SimpleHierarchyItem item : hierarchy) {
                result.add(new HistoryEntry.HistoryHierarchy(item.level(), item.type(), item.name(),
                        item.osmId(), item.code()));
            }
        }
        return result;
    }

    private List<HierarchyCache.SimpleHierarchyItem> toSimpleHierarchy(List<HistoryEntry.HistoryHierarchy> hierarchy) {
        List<HierarchyCache.SimpleHierarchyItem> result = new ArrayList<>();
        if (hierarchy != null) {
            for (HistoryEntry.HistoryHierarchy item : hierarchy) {
                result.add(new HierarchyCache.SimpleHierarchyItem(item.level(), item.type(), item.name(),
                        item.osmId(), item.code()));
            }
        }
        return result;
    }

    private byte[] buildPoiKey(byte kind, long id) {
        ByteBuffer bb = ByteBuffer.allocate(1 + 8);
        bb.put(kind);
        bb.putLong(id);
        return bb.array();
    }

    private long bytesToLong(byte[] b, int offset) {
        return ByteBuffer.wrap(b, offset, 8).getLong();
    }

    private static byte[] bytes(String s) {
        return s == null ? new byte[0] : s.getBytes(StandardCharsets.UTF_8);
    }

    private static void putBytes(ByteBuffer bb, byte[] data) {
        bb.putInt(data.length);
        if (data.length > 0) bb.put(data);
    }

    private static void putBytes(GrowableBuffer bb, byte[] data) {
        bb.putInt(data.length);
        if (data.length > 0) bb.put(data);
    }

    private static String getString(ByteBuffer bb) {
        int len = bb.getInt();
        if (len == 0) return null;
        byte[] dst = new byte[len];
        bb.get(dst);
        return new String(dst, StandardCharsets.UTF_8);
    }

}
