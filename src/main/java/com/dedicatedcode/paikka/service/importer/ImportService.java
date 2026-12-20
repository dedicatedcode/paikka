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
import com.google.common.geometry.*;
import com.google.flatbuffers.FlatBufferBuilder;
import de.topobyte.osm4j.core.access.OsmIterator;
import de.topobyte.osm4j.core.model.iface.*;
import de.topobyte.osm4j.pbf.protobuf.Osmformat;
import de.topobyte.osm4j.pbf.seq.PbfIterator;
import de.topobyte.osm4j.pbf.seq.PrimParser;
import org.locationtech.jts.algorithm.construct.MaximumInscribedCircle;
import org.locationtech.jts.algorithm.locate.IndexedPointInAreaLocator;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.rocksdb.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.math.BigInteger;
import java.nio.ByteBuffer;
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
    /**
     * S2's coverer budget is the number of covering cells, not the number of level-12 cells.
     * 64 produces tight coverings that avoid indexing large ocean/neighboring areas while keeping
     * coverer work bounded to milliseconds.
     */
    private static final int BOUNDARY_GRID_COVERER_MAX_CELLS = 64;
    private static final int TAG_CACHE_MAX_SIZE = 50_000;
    private static final int BUILDING_FLUSH_MAX_ITEMS = 10_000;
    private static final long BUILDING_FLUSH_MAX_BYTES = 8L * 1024 * 1024;
    private static final int POI_HISTORY_CHUNK_MAX_ITEMS = 20_000;
    private static final long POI_HISTORY_CHUNK_MAX_BYTES = 16L * 1024 * 1024;
    private static final int REUSABLE_FBB_MAX_CAPACITY = 8 * 1024 * 1024;
    private final S2Helper s2Helper;
    private final GeometrySimplificationService geometrySimplificationService;
    private final PaikkaConfiguration config;
    private final String version;

    private final Map<String, String> tagCache = new ConcurrentHashMap<>(1000);

    private final int fileReadWindowSize;

    private final AtomicLong sequence = new AtomicLong(0);
    private final AtomicLong buildingSequence = new AtomicLong(0);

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

    public void importData(List<String> pbfFilePaths, String dataDir) {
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

        sequence.set(0);
        buildingSequence.set(0);
        tagCache.clear();
        RocksDB.loadLibrary();
        ImportStatistics stats = new ImportStatistics();
        stats.startProgressReporter();
        RuntimeException importFailure = null;

        int maxBgJobs = Math.clamp(config.getImportConfiguration().getThreads() / 2, 2, 8);
        long sharedCacheBytes = Math.clamp(Runtime.getRuntime().maxMemory() / (1024L * 1024L * 16L), 128L, 512L) * 1024L * 1024L;

        try (Cache sharedCache = new LRUCache(sharedCacheBytes)) {
            BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                    .setBlockCache(sharedCache)
                    .setBlockSize(64 * 1024)
                    .setEnableIndexCompression(true)
                    .setFilterPolicy(new BloomFilter(10, false));

            Options poiShardsOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.ZSTD_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setMaxOpenFiles(-1);

            Options gridOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setWriteBufferSize(32 * 1024 * 1024);

            Options nodeOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setWriteBufferSize(32 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options appendOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setWriteBufferSize(32 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options poiIndexOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setWriteBufferSize(32 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options wayIndexOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setWriteBufferSize(32 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            Options neededNodesOpts = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.LZ4_COMPRESSION)
                    .setMaxBackgroundJobs(maxBgJobs)
                    .setWriteBufferSize(64 * 1024 * 1024)
                    .setMaxWriteBufferNumber(2)
                    .setLevel0FileNumCompactionTrigger(4);

            try (RocksDB shardsDb = RocksDB.open(poiShardsOpts, shardsDbPath.toString());
                 RocksDB boundariesDb = RocksDB.open(poiShardsOpts, boundariesDbPath.toString());
                 RocksDB buildingsDb = RocksDB.open(poiShardsOpts, buildingsDbPath.toString())) {

                if (config.getImportConfiguration().isHistoryEnabled()) {
                    runHistoricalImport(pbfPaths, tmpDirectory, shardsDb, boundariesDb, buildingsDb,
                                        gridOpts, nodeOpts, appendOpts, poiIndexOpts, wayIndexOpts, stats);
                    recordOutputSizeMetrics(stats, shardsDbPath, boundariesDbPath, buildingsDbPath);
                } else {
                    try (RocksDB appendBuildingDb = RocksDB.open(appendOpts, appendBuildingDbPath.toString());
                         RocksDB gridIndexDb = RocksDB.open(gridOpts, gridIndexDbPath.toString());
                         RocksDB buildingGridIndexDb = RocksDB.open(gridOpts, buildingGridIndexDbPath.toString());
                         RocksDB nodeCache = RocksDB.open(nodeOpts, nodeCacheDbPath.toString());
                         RocksDB wayIndexDb = RocksDB.open(wayIndexOpts, wayIndexDbPath.toString());
                         RocksDB neededBoundaryWaysDb = RocksDB.open(wayIndexOpts, boundaryWayIndexDbPath.toString());
                         RocksDB neededNodesDb = RocksDB.open(neededNodesOpts, neededNodesDbPath.toString());
                         RocksDB relIndexDb = RocksDB.open(wayIndexOpts, relIndexDbPath.toString());
                         RocksDB poiIndexDb = RocksDB.open(poiIndexOpts, poiIndexDbPath.toString());
                         RocksDB appendDb = RocksDB.open(appendOpts, appendDbPath.toString())) {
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
                    }
                }

                stats.setTotalTime(System.currentTimeMillis() - totalStartTime);

                shardsDb.flush(new FlushOptions().setWaitForFlush(true));
                boundariesDb.flush(new FlushOptions().setWaitForFlush(true));
                buildingsDb.flush(new FlushOptions().setWaitForFlush(true));
                stats.printFinalStatistics();
                stats.printOutcomeAndErrors();
                writeMetadataFile(pbfPaths, dataDirectory);
            } catch (Exception e) {
                stats.stop();
                stats.printError("IMPORT FAILED: " + e.getMessage());
                stats.recordError(ImportStatistics.Stage.OVERALL, Kind.OVERALL, null, "fatal", e);
                stats.printOutcomeAndErrors();
                importFailure = new RuntimeException("Import failed: " + e.getMessage(), e);
            } finally {
                tagCache.clear();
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

    private void recordOutputSizeMetrics(ImportStatistics stats,
                                         Path shardsDbPath,
                                         Path boundariesDbPath,
                                         Path buildingsDbPath) {
        long shards = computeDirectorySize(shardsDbPath);
        long boundaries = computeDirectorySize(boundariesDbPath);
        long buildings = computeDirectorySize(buildingsDbPath);
        stats.setShardsBytes(shards);
        stats.setBoundariesBytes(boundaries);
        stats.setBuildingsBytes(buildings);
        stats.setDatasetBytes(shards + boundaries + buildings);
    }

    private void runHistoricalImport(List<Path> pbfPaths,
                                     Path tmpDirectory,
                                     RocksDB shardsDb,
                                     RocksDB boundariesDb,
                                     RocksDB buildingsDb,
                                     Options gridOpts,
                                     Options nodeOpts,
                                     Options appendOpts,
                                     Options poiIndexOpts,
                                     Options wayIndexOpts,
                                     ImportStatistics stats) throws Exception {
        Path poiVersionDbPath = tmpDirectory.resolve("poi_version_index");
        Path wayVersionDbPath = tmpDirectory.resolve("way_version_index");
        Path relVersionDbPath = tmpDirectory.resolve("rel_version_index");
        Path nodeVersionDbPath = tmpDirectory.resolve("node_version_cache");
        Path poiIndexDbPath = tmpDirectory.resolve("poi_index");
        Path gridIndexDbPath = tmpDirectory.resolve("grid_index");
        Path gridAppendDbPath = tmpDirectory.resolve("grid_append");
        Path appendBuildingDbPath = tmpDirectory.resolve("append_building");
        Path appendDbPath = tmpDirectory.resolve("append_poi");
        cleanupDatabase(gridAppendDbPath);

        long tmpTotalBytes = 0L;
        RocksDB poiVersionDb = null;
        RocksDB wayVersionDb = null;
        RocksDB relVersionDb = null;
        RocksDB nodeVersionDb = null;
        RocksDB poiIndexDb = null;
        RocksDB gridIndexDb = null;
        RocksDB appendBuildingDb = null;
        RocksDB appendDb = null;

        try {
            poiVersionDb = RocksDB.open(poiIndexOpts, poiVersionDbPath.toString());
            relVersionDb = RocksDB.open(wayIndexOpts, relVersionDbPath.toString());

            Roaring64Bitmap neededBoundaryWays = new Roaring64Bitmap();
            Roaring64Bitmap neededNodes = new Roaring64Bitmap();
            Map<Path, List<ParallelPbfReader.BlockRef>> pbfBlocks = new LinkedHashMap<>();

            stats.printPhaseHeader("PASS 1: Historical Discovery & Version Indexing");
            long pass1Start = System.currentTimeMillis();
            stats.setCurrentPhase(1, "1.1.1: Historical discovery & version indexing");
            for (Path pbfFile : pbfPaths) {
                pbfBlocks.put(pbfFile, pass1Historical(pbfFile, neededBoundaryWays, neededNodes,
                                                       relVersionDb, poiVersionDb, stats));
            }
            neededBoundaryWays.runOptimize();

            wayVersionDb = RocksDB.open(wayIndexOpts, wayVersionDbPath.toString());
            stats.setCurrentPhase(2, "1.1.2: Indexing historical boundary member ways");
            for (Path pbfFile : pbfPaths) {
                indexBoundaryMemberWaysHistorical(pbfFile, pbfBlocks.get(pbfFile), neededBoundaryWays,
                                                  wayVersionDb, neededNodes, stats);
            }
            neededBoundaryWays.clear();
            neededNodes.runOptimize();
            stats.printPhaseSummary("PASS 1", pass1Start);

            stats.printPhaseHeader("PASS 2: Historical Nodes, Timelines, Boundaries & POIs");
            long pass2Start = System.currentTimeMillis();
            nodeVersionDb = RocksDB.open(nodeOpts, nodeVersionDbPath.toString());
            stats.setCurrentPhase(3, "1.2: Caching versioned node coordinates");
            for (Path pbfFile : pbfPaths) {
                cacheNeededNodeCoordinatesHistorical(pbfFile, pbfBlocks.get(pbfFile), neededNodes,
                                                     nodeVersionDb, stats);
            }
            neededNodes.clear();
            pbfBlocks.clear();

            poiIndexDb = RocksDB.open(poiIndexOpts, poiIndexDbPath.toString());
            stats.setCurrentPhase(4, "1.2b: Grouping historical POI/building versions");
            stats.setQueueCapacity(0);
            stats.resetQueueItems();
            groupHistoricalVersions(poiVersionDb, nodeVersionDb, poiIndexDb, stats);

            // poiVersionDb is no longer needed; release native memory and scratch space early.
            long poiVersionBytes = closeAndDeleteTempDb(poiVersionDb, poiVersionDbPath);
            poiVersionDb = null;
            stats.recordTmpDbSize("poi_version_index", poiVersionBytes);
            tmpTotalBytes += poiVersionBytes;

            gridIndexDb = RocksDB.open(gridOpts, gridIndexDbPath.toString());
            stats.setCurrentPhase(5, "1.3: Processing historical administrative boundaries");
            long gridAppendBytes = processAdministrativeBoundariesHistorical(relVersionDb, nodeVersionDb, wayVersionDb,
                                                      gridIndexDb, gridAppendDbPath, gridOpts, boundariesDb, stats);
            stats.recordTmpDbSize("grid_append", gridAppendBytes);
            tmpTotalBytes += gridAppendBytes;

            long relVersionBytes = closeAndDeleteTempDb(relVersionDb, relVersionDbPath);
            relVersionDb = null;
            stats.recordTmpDbSize("rel_version_index", relVersionBytes);
            tmpTotalBytes += relVersionBytes;

            long wayVersionBytes = closeAndDeleteTempDb(wayVersionDb, wayVersionDbPath);
            wayVersionDb = null;
            stats.recordTmpDbSize("way_version_index", wayVersionBytes);
            tmpTotalBytes += wayVersionBytes;

            long nodeVersionBytes = closeAndDeleteTempDb(nodeVersionDb, nodeVersionDbPath);
            nodeVersionDb = null;
            stats.recordTmpDbSize("node_version_cache", nodeVersionBytes);
            tmpTotalBytes += nodeVersionBytes;

            appendBuildingDb = RocksDB.open(appendOpts, appendBuildingDbPath.toString());
            stats.setCurrentPhase(6, "1.4: Processing historical building boundaries");
            processBuildingBoundariesHistorical(poiIndexDb, appendBuildingDb, stats);

            appendDb = RocksDB.open(appendOpts, appendDbPath.toString());
            stats.setCurrentPhase(7, "2.1: Processing historical POIs & sharding");
            pass2PoiShardingHistorical(appendDb, boundariesDb, poiIndexDb, gridIndexDb, stats);

            long poiIndexBytes = closeAndDeleteTempDb(poiIndexDb, poiIndexDbPath);
            poiIndexDb = null;
            stats.setTmpPoiBytes(poiIndexBytes);
            stats.recordTmpDbSize("poi_index", poiIndexBytes);
            tmpTotalBytes += poiIndexBytes;

            long gridBytes = closeAndDeleteTempDb(gridIndexDb, gridIndexDbPath);
            gridIndexDb = null;
            stats.setTmpGridBytes(gridBytes);
            stats.recordTmpDbSize("grid_index", gridBytes);
            tmpTotalBytes += gridBytes;

            stats.setCurrentPhase(8, "2.2: Compacting historical POIs");
            compactShards(appendDb, shardsDb, stats);

            long appendBytes = closeAndDeleteTempDb(appendDb, appendDbPath);
            appendDb = null;
            stats.setTmpAppendBytes(appendBytes);
            stats.recordTmpDbSize("append_poi", appendBytes);
            tmpTotalBytes += appendBytes;

            stats.setCurrentPhase(9, "2.3: Compacting historical Buildings");
            compactBuildingShards(appendBuildingDb, buildingsDb, stats);

            long appendBuildingBytes = closeAndDeleteTempDb(appendBuildingDb, appendBuildingDbPath);
            appendBuildingDb = null;
            stats.recordTmpDbSize("append_building", appendBuildingBytes);
            tmpTotalBytes += appendBuildingBytes;
            stats.setTmpTotalBytes(tmpTotalBytes);

            stats.stop();
            stats.printPhaseSummary("PASS 2", pass2Start);

            shardsDb.compactRange();
            boundariesDb.compactRange();
            buildingsDb.compactRange();
        } finally {
            closeQuietly(poiVersionDb);
            closeQuietly(wayVersionDb);
            closeQuietly(relVersionDb);
            closeQuietly(nodeVersionDb);
            closeQuietly(poiIndexDb);
            closeQuietly(gridIndexDb);
            closeQuietly(appendBuildingDb);
            closeQuietly(appendDb);
        }
    }

    private long closeAndDeleteTempDb(RocksDB db, Path path) {
        closeQuietly(db);
        long size = computeDirectorySize(path);
        cleanupDatabase(path);
        return size;
    }

    private static void closeQuietly(RocksDB db) {
        if (db != null) {
            try {
                db.close();
            } catch (Exception ignored) {
            }
        }
    }

    private List<ParallelPbfReader.BlockRef> pass1Historical(Path pbfFile,
                                                             Roaring64Bitmap neededBoundaryWays,
                                                             Roaring64Bitmap neededNodes,
                                                             RocksDB relVersionDb,
                                                             RocksDB poiVersionDb,
                                                             ImportStatistics stats) throws Exception {
        int numThreads = Math.max(1, config.getImportConfiguration().getThreads());
        return ParallelPbfReader.scanAllBlocks(pbfFile, numThreads, stats, () -> {
            RocksBatchWriter relWriter = new RocksBatchWriter(relVersionDb, 2_000, stats);
            RocksBatchWriter poiWriter = new RocksBatchWriter(poiVersionDb, 20_000, stats);
            long[] nodeBuf = new long[65_536];
            long[] wayBuf = new long[4_096];
            int[] nodeBufLen = new int[]{0};
            int[] wayBufLen = new int[]{0};

            return new ParallelPbfReader.WorkerSession() {
                private void flushNodeBuf() {
                    int len = nodeBufLen[0];
                    if (len == 0) return;
                    synchronized (neededNodes) {
                        for (int i = 0; i < len; i++) {
                            neededNodes.addLong(nodeBuf[i]);
                        }
                    }
                    nodeBufLen[0] = 0;
                }

                private void flushWayBuf() {
                    int len = wayBufLen[0];
                    if (len == 0) return;
                    synchronized (neededBoundaryWays) {
                        for (int i = 0; i < len; i++) {
                            neededBoundaryWays.addLong(wayBuf[i]);
                        }
                    }
                    wayBufLen[0] = 0;
                }

                private void addNeededNode(long nid) {
                    int idx = nodeBufLen[0];
                    nodeBuf[idx++] = nid;
                    nodeBufLen[0] = idx;
                    if (idx >= nodeBuf.length) {
                        flushNodeBuf();
                    }
                }

                private void addNeededWay(long wid) {
                    int idx = wayBufLen[0];
                    wayBuf[idx++] = wid;
                    wayBufLen[0] = idx;
                    if (idx >= wayBuf.length) {
                        flushWayBuf();
                    }
                }

                @Override
                public void accept(Osmformat.PrimitiveBlock block, int blockIndex, long blobOffset, int blobSize) throws Exception {
                    int granularity = block.hasGranularity() ? block.getGranularity() : 100;
                    long latOffset = block.hasLatOffset() ? block.getLatOffset() : 0L;
                    long lonOffset = block.hasLonOffset() ? block.getLonOffset() : 0L;
                    int dateGranularity = block.hasDateGranularity() ? block.getDateGranularity() : 1000;

                    String[] strings = null;
                    PrimParser parser = null;
                    long blockEntities = 0;

                    long lastNodeId = Long.MIN_VALUE;
                    boolean lastNodeCandidate = false;
                    boolean seenAnyNodeInBlock = false;
                    long firstNodeIdInBlock = Long.MIN_VALUE;
                    boolean emittedFirstNodeNonCandidate = false;

                    long lastWayId = Long.MIN_VALUE;
                    boolean lastWayCandidate = false;
                    boolean seenAnyWayInBlock = false;
                    long firstWayIdInBlock = Long.MIN_VALUE;
                    boolean emittedFirstWayNonCandidate = false;

                    long lastRelId = Long.MIN_VALUE;
                    boolean lastRelCandidate = false;
                    boolean seenAnyRelInBlock = false;
                    long firstRelIdInBlock = Long.MIN_VALUE;
                    boolean emittedFirstRelNonCandidate = false;

                    for (int g = 0; g < block.getPrimitivegroupCount(); g++) {
                        Osmformat.PrimitiveGroup group = block.getPrimitivegroup(g);

                        if (group.hasDense()) {
                            Osmformat.DenseNodes dense = group.getDense();
                            int count = dense.getIdCount();
                            blockEntities += count;
                            if (count > 0) {
                                if (!dense.hasDenseinfo() || dense.getDenseinfo().getTimestampCount() == 0) {
                                    throw new IllegalStateException("Historical import requires timestamp metadata for OSM node "
                                                                            + dense.getId(0) + ". Use a .osh.pbf produced with metadata enabled.");
                                }
                                Osmformat.DenseInfo info = dense.getDenseinfo();
                                boolean hasVisible = info.getVisibleCount() > 0;
                                boolean hasVersion = info.getVersionCount() > 0;
                                int kvCount = dense.getKeysValsCount();
                                int kvIdx = 0;

                                long id = 0L;
                                long latRaw = 0L;
                                long lonRaw = 0L;
                                long tsRaw = 0L;

                                for (int i = 0; i < count; i++) {
                                    id += dense.getId(i);
                                    latRaw += dense.getLat(i);
                                    lonRaw += dense.getLon(i);
                                    tsRaw += info.getTimestamp(i);
                                    long timestamp = (tsRaw * (long) dateGranularity) / 1000L;
                                    if (timestamp <= 0) {
                                        throw new IllegalStateException("Historical import requires timestamp metadata for OSM node "
                                                                                + id + ". Use a .osh.pbf produced with metadata enabled.");
                                    }
                                    boolean visible = !hasVisible || info.getVisible(i);
                                    int version = hasVersion ? info.getVersion(i) : 0;

                                    int tagStart = kvIdx;
                                    int tagEnd = kvIdx;
                                    if (kvCount > 0) {
                                        while (kvIdx < kvCount) {
                                            int k = dense.getKeysVals(kvIdx++);
                                            if (k == 0) break;
                                            kvIdx++; // value index
                                            tagEnd = kvIdx;
                                        }
                                    }

                                    if (!seenAnyNodeInBlock) {
                                        seenAnyNodeInBlock = true;
                                        firstNodeIdInBlock = id;
                                    }
                                    if (id != lastNodeId) {
                                        lastNodeId = id;
                                        lastNodeCandidate = false;
                                    }

                                    boolean hasTags = tagEnd > tagStart;
                                    boolean candidate = false;
                                    boolean isAddr = false;
                                    double nodeLat = Double.NaN;
                                    double nodeLon = Double.NaN;
                                    if (visible && hasTags) {
                                        nodeLat = 1e-9 * (latOffset + ((long) granularity * latRaw));
                                        nodeLon = 1e-9 * (lonOffset + ((long) granularity * lonRaw));
                                        if (isValidLatLon(nodeLat, nodeLon)) {
                                            if (strings == null) strings = extractStringTable(block);
                                            isAddr = hasAddressTagsDense(strings, dense, tagStart, tagEnd);
                                            candidate = isAddr || isPoiTagsDense(strings, dense, tagStart, tagEnd);
                                        }
                                    }

                                    boolean boundaryClosingMarker = !candidate && !lastNodeCandidate
                                            && id == firstNodeIdInBlock && !emittedFirstNodeNonCandidate;
                                    if (candidate || lastNodeCandidate || boundaryClosingMarker) {
                                        PoiVersionRec rec = new PoiVersionRec();
                                        rec.timestamp = timestamp;
                                        rec.version = version;
                                        rec.visible = visible;
                                        rec.candidate = candidate;
                                        if (candidate) {
                                            rec.lat = nodeLat;
                                            rec.lon = nodeLon;
                                            rec.rec = buildPoiIndexRecFromDenseTags(strings, dense, tagStart, tagEnd);
                                            stats.incrementNodesFound();
                                            if (isAddr) stats.incrementAddressNodesFound();
                                        } else if (boundaryClosingMarker) {
                                            emittedFirstNodeNonCandidate = true;
                                        }
                                        poiWriter.put(buildVersionedKey((byte) 'N', id, timestamp, version),
                                                      encodePoiVersionRec(rec));
                                    }
                                    lastNodeCandidate = candidate;
                                }
                            }
                        }

                        if (group.getNodesCount() > 0) {
                            if (parser == null) parser = new PrimParser(block, true);
                            for (Osmformat.Node protoNode : group.getNodesList()) {
                                blockEntities++;
                                OsmNode node = parser.convert(protoNode);
                                long id = node.getId();
                                if (!seenAnyNodeInBlock) {
                                    seenAnyNodeInBlock = true;
                                    firstNodeIdInBlock = id;
                                }
                                if (id != lastNodeId) {
                                    lastNodeId = id;
                                    lastNodeCandidate = false;
                                }
                                boolean visible = isVisible(node);
                                long timestamp = entityTimestampSeconds(node);
                                int version = entityVersion(node);
                                boolean validCoord = visible && isValidLatLon(node.getLatitude(), node.getLongitude());
                                boolean isAddr = validCoord && hasAddressTags(node);
                                boolean candidate = validCoord && (isAddr || isPoi(node));
                                boolean boundaryClosingMarker = !candidate && !lastNodeCandidate
                                        && id == firstNodeIdInBlock && !emittedFirstNodeNonCandidate;
                                if (candidate || lastNodeCandidate || boundaryClosingMarker) {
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
                                        if (isAddr) stats.incrementAddressNodesFound();
                                    } else if (boundaryClosingMarker) {
                                        emittedFirstNodeNonCandidate = true;
                                    }
                                    poiWriter.put(buildVersionedKey((byte) 'N', id, timestamp, version),
                                                  encodePoiVersionRec(rec));
                                }
                                lastNodeCandidate = candidate;
                            }
                        }

                        if (group.getWaysCount() > 0) {
                            for (Osmformat.Way protoWay : group.getWaysList()) {
                                blockEntities++;
                                long id = protoWay.getId();
                                if (!seenAnyWayInBlock) {
                                    seenAnyWayInBlock = true;
                                    firstWayIdInBlock = id;
                                }
                                if (id != lastWayId) {
                                    lastWayId = id;
                                    lastWayCandidate = false;
                                }
                                Osmformat.Info info = protoWay.hasInfo() ? protoWay.getInfo() : null;
                                if (info == null || !info.hasTimestamp() || info.getTimestamp() <= 0) {
                                    throw new IllegalStateException("Historical import requires timestamp metadata for OSM way "
                                                                            + id + ". Use a .osh.pbf produced with metadata enabled.");
                                }
                                long timestamp = (info.getTimestamp() * (long) dateGranularity) / 1000L;
                                int version = info.hasVersion() ? info.getVersion() : 0;
                                boolean visible = !info.hasVisible() || info.getVisible();

                                boolean candidate = false;
                                OsmWay way = null;
                                if (visible && protoWay.getKeysCount() > 0) {
                                    if (parser == null) parser = new PrimParser(block, true);
                                    way = parser.convert(protoWay);
                                    candidate = isPoi(way);
                                }
                                boolean boundaryClosingMarker = !candidate && !lastWayCandidate
                                        && id == firstWayIdInBlock && !emittedFirstWayNonCandidate;
                                if (candidate || lastWayCandidate || boundaryClosingMarker) {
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
                                            addNeededNode(nid);
                                        }
                                        rec.nodeIds = nodeIds;
                                        rec.rec = buildPoiIndexRecFromEntity(way);
                                        if ("building".equals(rec.rec.type)) {
                                            stats.incrementBuildingsFound();
                                        }
                                        stats.incrementWaysProcessed();
                                    } else if (boundaryClosingMarker) {
                                        emittedFirstWayNonCandidate = true;
                                    }
                                    poiWriter.put(buildVersionedKey((byte) 'W', id, timestamp, version),
                                                  encodePoiVersionRec(rec));
                                }
                                lastWayCandidate = candidate;
                            }
                        }

                        if (group.getRelationsCount() > 0) {
                            if (parser == null) parser = new PrimParser(block, true);
                            for (Osmformat.Relation protoRel : group.getRelationsList()) {
                                blockEntities++;
                                OsmRelation relation = parser.convert(protoRel);
                                long id = relation.getId();
                                if (!seenAnyRelInBlock) {
                                    seenAnyRelInBlock = true;
                                    firstRelIdInBlock = id;
                                }
                                if (id != lastRelId) {
                                    lastRelId = id;
                                    lastRelCandidate = false;
                                }
                                boolean visible = isVisible(relation);
                                long timestamp = entityTimestampSeconds(relation);
                                int version = entityVersion(relation);
                                boolean candidate = visible && isAdministrativeBoundary(relation);
                                boolean boundaryClosingMarker = !candidate && !lastRelCandidate
                                        && id == firstRelIdInBlock && !emittedFirstRelNonCandidate;
                                if (candidate || lastRelCandidate || boundaryClosingMarker) {
                                    RelVersionRec rec = new RelVersionRec();
                                    rec.timestamp = timestamp;
                                    rec.version = version;
                                    rec.visible = visible;
                                    rec.candidate = candidate;
                                    if (candidate) {
                                        rec.rec = buildRelRec(relation);
                                        stats.incrementRelationsFound();
                                        for (long wid : rec.rec.outer) {
                                            addNeededWay(wid);
                                        }
                                        for (long wid : rec.rec.inner) {
                                            addNeededWay(wid);
                                        }
                                    } else if (boundaryClosingMarker) {
                                        emittedFirstRelNonCandidate = true;
                                    }
                                    relWriter.put(buildEntityVersionKey(id, timestamp),
                                                  encodeRelVersionRec(rec));
                                }
                                lastRelCandidate = candidate;
                            }
                        }
                    }

                    stats.addEntitiesRead(blockEntities);
                }

                @Override
                public void close() throws Exception {
                    flushNodeBuf();
                    flushWayBuf();
                    try {
                        relWriter.close();
                    } finally {
                        poiWriter.close();
                    }
                }
            };
        });
    }

    private static String[] extractStringTable(Osmformat.PrimitiveBlock block) {
        Osmformat.StringTable st = block.getStringtable();
        int count = st.getSCount();
        String[] strings = new String[count];
        for (int i = 0; i < count; i++) {
            strings[i] = st.getS(i).toStringUtf8();
        }
        return strings;
    }

    private static boolean hasAddressTagsDense(String[] strings, Osmformat.DenseNodes dense, int start, int end) {
        for (int i = start; i < end; i += 2) {
            if (strings[dense.getKeysVals(i)].startsWith("addr:")) {
                return true;
            }
        }
        return false;
    }

    private boolean isPoiTagsDense(String[] strings, Osmformat.DenseNodes dense, int start, int end) {
        boolean isInterestingBuilding = false;
        for (int i = start; i < end; i += 2) {
            String key = strings[dense.getKeysVals(i)];
            String val = strings[dense.getKeysVals(i + 1)];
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
                    return switch (val) {
                        case "tree", "wood", "scrub", "heath", "grassland", "fell",
                             "bare_rock", "scree", "shingle", "sand", "mud" -> false;
                        default -> true;
                    };
                case "shop", "tourism", "leisure", "office", "craft", "place",
                     "historic", "public_transport", "aeroway":
                    return !"leisure".equals(key) || (!"picnic_table".equals(val) && !"swimming_pool".equals(val));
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

    private PoiIndexRec buildPoiIndexRecFromDenseTags(String[] strings, Osmformat.DenseNodes dense, int start, int end) {
        PoiIndexRec rec = new PoiIndexRec();
        rec.type = "unknown";
        rec.subtype = "";
        boolean hasPoiType = false;
        boolean hasAddr = false;

        for (int i = start; i < end; i += 2) {
            String k = strings[dense.getKeysVals(i)];
            if (isPoiFastKey(k) && (!hasPoiType || !"building".equals(k))) {
                rec.type = intern(k);
                rec.subtype = intern(strings[dense.getKeysVals(i + 1)]);
                hasPoiType = true;
            }
            if (k.startsWith("addr:")) {
                hasAddr = true;
            }
        }
        if (hasAddr && !hasPoiType) {
            rec.type = "address";
            rec.subtype = "node";
        }

        List<NameData> names = new ArrayList<>();
        Set<String> dedup = null;
        for (int i = start; i < end; i += 2) {
            String k = strings[dense.getKeysVals(i)];
            String v = strings[dense.getKeysVals(i + 1)];
            if (v == null || v.trim().isEmpty()) continue;

            if ("name".equals(k)) {
                if (dedup == null) dedup = new HashSet<>();
                if (dedup.add("default:" + v)) names.add(new NameData("default", v));
            } else if (k.startsWith("name:")) {
                String lang = intern(k.substring(5));
                if (dedup == null) dedup = new HashSet<>();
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

    private void indexBoundaryMemberWaysHistorical(Path pbfFile,
                                                   List<ParallelPbfReader.BlockRef> blocks,
                                                   Roaring64Bitmap neededBoundaryWays,
                                                   RocksDB wayVersionDb,
                                                   Roaring64Bitmap neededNodes,
                                                   ImportStatistics stats) throws Exception {
        if (neededBoundaryWays.isEmpty() || blocks == null || blocks.isEmpty()) {
            return;
        }
        int numThreads = Math.max(1, config.getImportConfiguration().getThreads());
        ParallelPbfReader.scanSelectedBlocks(pbfFile, blocks, ParallelPbfReader.BlockRef::hasWays, numThreads, stats, () -> {
            RocksBatchWriter wayWriter = new RocksBatchWriter(wayVersionDb, 10_000, stats);
            long[] nodeBuf = new long[65_536];
            int[] nodeBufLen = new int[]{0};

            return new ParallelPbfReader.WorkerSession() {
                private void flushNodeBuf() {
                    int len = nodeBufLen[0];
                    if (len == 0) return;
                    synchronized (neededNodes) {
                        for (int i = 0; i < len; i++) {
                            neededNodes.addLong(nodeBuf[i]);
                        }
                    }
                    nodeBufLen[0] = 0;
                }

                @Override
                public void accept(Osmformat.PrimitiveBlock block, int blockIndex, long blobOffset, int blobSize) throws Exception {
                    int dateGranularity = block.hasDateGranularity() ? block.getDateGranularity() : 1000;
                    long seen = 0;
                    for (int g = 0; g < block.getPrimitivegroupCount(); g++) {
                        Osmformat.PrimitiveGroup group = block.getPrimitivegroup(g);
                        int wayCount = group.getWaysCount();
                        if (wayCount == 0) continue;
                        seen += wayCount;
                        for (int w = 0; w < wayCount; w++) {
                            Osmformat.Way protoWay = group.getWays(w);
                            long wayId = protoWay.getId();
                            if (!neededBoundaryWays.contains(wayId)) continue;

                            Osmformat.Info info = protoWay.hasInfo() ? protoWay.getInfo() : null;
                            if (info == null || !info.hasTimestamp() || info.getTimestamp() <= 0) {
                                throw new IllegalStateException("Historical import requires timestamp metadata for OSM way "
                                                                        + wayId + ". Use a .osh.pbf produced with metadata enabled.");
                            }
                            long timestamp = (info.getTimestamp() * (long) dateGranularity) / 1000L;
                            boolean visible = !info.hasVisible() || info.getVisible();
                            WayVersionRec rec = new WayVersionRec();
                            rec.wayId = wayId;
                            rec.timestamp = timestamp;
                            rec.version = info.hasVersion() ? info.getVersion() : 0;
                            rec.visible = visible;
                            if (visible) {
                                int n = protoWay.getRefsCount();
                                long[] nodeIds = new long[n];
                                long nid = 0L;
                                for (int j = 0; j < n; j++) {
                                    nid += protoWay.getRefs(j);
                                    nodeIds[j] = nid;
                                    int idx = nodeBufLen[0];
                                    nodeBuf[idx++] = nid;
                                    nodeBufLen[0] = idx;
                                    if (idx >= nodeBuf.length) {
                                        flushNodeBuf();
                                    }
                                }
                                rec.nodeIds = nodeIds;
                                stats.incrementBoundaryWaysProcessed();
                            }
                            byte[] key = new byte[16];
                            ByteBuffer.wrap(key).putLong(wayId).putLong(timestamp);
                            wayWriter.put(key, encodeWayVersionRec(rec));
                        }
                    }
                    stats.addBoundaryPhaseEntitiesRead(seen);
                }

                @Override
                public void close() throws Exception {
                    flushNodeBuf();
                    wayWriter.close();
                }
            };
        });
    }

    private void cacheNeededNodeCoordinatesHistorical(Path pbfFile,
                                                      List<ParallelPbfReader.BlockRef> blocks,
                                                      Roaring64Bitmap neededNodes,
                                                      RocksDB nodeVersionDb,
                                                      ImportStatistics stats) throws Exception {
        if (neededNodes.isEmpty() || blocks == null || blocks.isEmpty()) {
            return;
        }
        int numThreads = Math.max(1, config.getImportConfiguration().getThreads());
        stats.setQueueCapacity(0);
        stats.resetQueueItems();

        ParallelPbfReader.scanSelectedBlocks(pbfFile, blocks, ParallelPbfReader.BlockRef::hasNodes, numThreads, stats, () -> {
            RocksBatchWriter writer = new RocksBatchWriter(nodeVersionDb, 50_000, stats);
            NodeVersionRec rec = new NodeVersionRec();

            return new ParallelPbfReader.WorkerSession() {
                @Override
                public void accept(Osmformat.PrimitiveBlock block, int blockIndex, long blobOffset, int blobSize) throws Exception {
                    int granularity = block.hasGranularity() ? block.getGranularity() : 100;
                    long latOffset = block.hasLatOffset() ? block.getLatOffset() : 0L;
                    long lonOffset = block.hasLonOffset() ? block.getLonOffset() : 0L;
                    int dateGranularity = block.hasDateGranularity() ? block.getDateGranularity() : 1000;
                    long cachedInBlock = 0;

                    for (int g = 0; g < block.getPrimitivegroupCount(); g++) {
                        Osmformat.PrimitiveGroup group = block.getPrimitivegroup(g);

                        if (group.hasDense()) {
                            Osmformat.DenseNodes dense = group.getDense();
                            int count = dense.getIdCount();
                            if (count == 0) continue;
                            Osmformat.DenseInfo info = dense.hasDenseinfo() ? dense.getDenseinfo() : null;
                            if (info == null || info.getTimestampCount() == 0) {
                                throw new IllegalStateException("Historical import requires timestamp metadata for OSM node "
                                                                        + dense.getId(0) + ". Use a .osh.pbf produced with metadata enabled.");
                            }
                            boolean hasVisible = info.getVisibleCount() > 0;
                            boolean hasVersion = info.getVersionCount() > 0;

                            long id = 0L;
                            long latRaw = 0L;
                            long lonRaw = 0L;
                            long tsRaw = 0L;

                            long prevWrittenId = Long.MIN_VALUE;
                            boolean prevVisible = false;
                            long prevLatRaw = Long.MIN_VALUE;
                            long prevLonRaw = Long.MIN_VALUE;

                            for (int i = 0; i < count; i++) {
                                id += dense.getId(i);
                                latRaw += dense.getLat(i);
                                lonRaw += dense.getLon(i);
                                tsRaw += info.getTimestamp(i);
                                if (!neededNodes.contains(id)) continue;

                                boolean visible = !hasVisible || info.getVisible(i);
                                double lat = visible ? 1e-9 * (latOffset + ((long) granularity * latRaw)) : Double.NaN;
                                double lon = visible ? 1e-9 * (lonOffset + ((long) granularity * lonRaw)) : Double.NaN;
                                // Treat out-of-range sentinel coordinates (e.g. osmium's 214.7483647) as unavailable.
                                if (visible && !isValidLatLon(lat, lon)) {
                                    visible = false;
                                }
                                // Skip consecutive tag-only edits that did not change visibility or coordinates.
                                if (id == prevWrittenId && visible == prevVisible
                                        && (!visible || (latRaw == prevLatRaw && lonRaw == prevLonRaw))) {
                                    continue;
                                }

                                long timestamp = (tsRaw * (long) dateGranularity) / 1000L;
                                if (timestamp <= 0) {
                                    throw new IllegalStateException("Historical import requires timestamp metadata for OSM node "
                                                                            + id + ". Use a .osh.pbf produced with metadata enabled.");
                                }
                                byte[] key = new byte[16];
                                ByteBuffer.wrap(key).putLong(id).putLong(timestamp);
                                rec.timestamp = timestamp;
                                rec.version = hasVersion ? info.getVersion(i) : 0;
                                rec.visible = visible;
                                if (visible) {
                                    rec.lat = lat;
                                    rec.lon = lon;
                                }
                                writer.put(key, encodeNodeVersionRec(rec));
                                prevWrittenId = id;
                                prevVisible = visible;
                                prevLatRaw = latRaw;
                                prevLonRaw = lonRaw;
                                cachedInBlock++;
                            }
                        }

                        if (group.getNodesCount() > 0) {
                            long prevWrittenId = Long.MIN_VALUE;
                            boolean prevVisible = false;
                            long prevLatRaw = Long.MIN_VALUE;
                            long prevLonRaw = Long.MIN_VALUE;
                            for (Osmformat.Node protoNode : group.getNodesList()) {
                                long id = protoNode.getId();
                                if (!neededNodes.contains(id)) continue;
                                Osmformat.Info info = protoNode.hasInfo() ? protoNode.getInfo() : null;
                                if (info == null || !info.hasTimestamp() || info.getTimestamp() <= 0) {
                                    throw new IllegalStateException("Historical import requires timestamp metadata for OSM node "
                                                                            + id + ". Use a .osh.pbf produced with metadata enabled.");
                                }
                                boolean visible = !info.hasVisible() || info.getVisible();
                                long latRaw = protoNode.getLat();
                                long lonRaw = protoNode.getLon();
                                double lat = visible ? 1e-9 * (latOffset + ((long) granularity * latRaw)) : Double.NaN;
                                double lon = visible ? 1e-9 * (lonOffset + ((long) granularity * lonRaw)) : Double.NaN;
                                if (visible && !isValidLatLon(lat, lon)) {
                                    visible = false;
                                }
                                if (id == prevWrittenId && visible == prevVisible
                                        && (!visible || (latRaw == prevLatRaw && lonRaw == prevLonRaw))) {
                                    continue;
                                }
                                long timestamp = (info.getTimestamp() * (long) dateGranularity) / 1000L;
                                byte[] key = new byte[16];
                                ByteBuffer.wrap(key).putLong(id).putLong(timestamp);
                                rec.timestamp = timestamp;
                                rec.version = info.hasVersion() ? info.getVersion() : 0;
                                rec.visible = visible;
                                if (visible) {
                                    rec.lat = lat;
                                    rec.lon = lon;
                                }
                                writer.put(key, encodeNodeVersionRec(rec));
                                prevWrittenId = id;
                                prevVisible = visible;
                                prevLatRaw = latRaw;
                                prevLonRaw = lonRaw;
                                cachedInBlock++;
                            }
                        }
                    }

                    stats.addNodesCached(cachedInBlock);
                }

                @Override
                public void close() throws Exception {
                    writer.close();
                }
            };
        });
    }

    private void groupHistoricalVersions(RocksDB poiVersionDb,
                                         RocksDB nodeVersionDb,
                                         RocksDB poiIndexDb,
                                         ImportStatistics stats) {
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
        int numThreads = Math.clamp(ranges.size(), 1, requestedThreads);
        AtomicInteger nextRange = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numThreads);

        try (ExecutorService executor = createExecutorService(numThreads)) {
            for (int t = 0; t < numThreads; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    try (RocksBatchWriter indexWriter = new RocksBatchWriter(poiIndexDb, 4_000, stats);
                         RocksIterator it = poiVersionDb.newIterator();
                         RocksIterator nodeIt = nodeVersionDb.newIterator()) {
                        byte[] keyBuf16 = new byte[16];
                        int index;
                        while ((index = nextRange.getAndIncrement()) < ranges.size()) {
                            processHistoryGroupRange(ranges.get(index), it, nodeIt, keyBuf16, indexWriter, stats);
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
                                          RocksIterator nodeIt,
                                          byte[] keyBuf16,
                                          RocksBatchWriter indexWriter,
                                          ImportStatistics stats) throws Exception {
        byte currentKind = 0;
        long currentId = Long.MIN_VALUE;
        List<PoiVersionRec> versions = new ArrayList<>();
        long versionsReadLocal = 0;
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
                    buildAndStorePoiTimeline(currentKind, currentId, versions, nodeIt, keyBuf16, indexWriter, stats);
                    stats.incrementHistoryGroupsProcessed();
                    versions.clear();
                }
                currentKind = kind;
                currentId = id;
            }
            versionsReadLocal++;
            if (versionsReadLocal >= 1024) {
                stats.addHistoryVersionsRead(versionsReadLocal);
                versionsReadLocal = 0;
            }
            versions.add(decodePoiVersionRec(it.value(), kind, id, bytesToLong(key, 9)));
            it.next();
        }
        if (versionsReadLocal > 0) {
            stats.addHistoryVersionsRead(versionsReadLocal);
        }
        if (!versions.isEmpty()) {
            buildAndStorePoiTimeline(currentKind, currentId, versions, nodeIt, keyBuf16, indexWriter, stats);
            stats.incrementHistoryGroupsProcessed();
        }
    }

    /**
     * Builds entity-aligned ranges over the (kind, id) key prefix. Every range starts at the first
     * possible key of an entity, so a single entity's history is never divided. Way ranges come
     * first and are more numerous because they are the expensive kind.
     */
    private List<HistoryGroupRange> historicalGroupRanges(RocksDB db, int requestedThreads) {
        return historicalGroupRanges(db, requestedThreads, true);
    }

    private List<HistoryGroupRange> historicalGroupRanges(RocksDB db, int requestedThreads, boolean includeNodes) {
        boolean hasNodes = false;
        boolean hasWays = false;
        long minNodeId = 0, maxNodeId = 0, minWayId = 0, maxWayId = 0;

        try (RocksIterator it = db.newIterator()) {
            if (includeNodes) {
                it.seek(versionedKeyStart((byte) 'N', 0L));
                if (it.isValid() && it.key()[0] == 'N') {
                    hasNodes = true;
                    minNodeId = bytesToLong(it.key(), 1);
                    it.seekForPrev(versionedKeyStart((byte) 'N', Long.MAX_VALUE));
                    maxNodeId = it.isValid() && it.key()[0] == 'N' ? bytesToLong(it.key(), 1) : minNodeId;
                }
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
            ranges.addAll(kindRanges((byte) 'W', minWayId, maxWayId, threads * 16, null));
        }
        if (hasNodes) {
            byte[] nodeLastEnd = versionedKeyStart((byte) 'W', 0L);
            ranges.addAll(kindRanges((byte) 'N', minNodeId, maxNodeId, threads * 8, nodeLastEnd));
        }
        return ranges;
    }

    private List<HistoryGroupRange> kindRanges(byte kind, long minId, long maxId, int count, byte[] lastEnd) {
        List<HistoryGroupRange> ranges = new ArrayList<>();
        if (count <= 0) return ranges;
        if (maxId <= minId) {
            ranges.add(new HistoryGroupRange(versionedKeyStart(kind, minId), lastEnd));
            return ranges;
        }
        long prevStart = Long.MIN_VALUE;
        for (int i = 0; i < count; i++) {
            long startId = minId + (long) (((double) (maxId - minId)) * i / count);
            if (i > 0 && startId <= prevStart) {
                continue;
            }
            prevStart = startId;
            byte[] startKey = versionedKeyStart(kind, startId);
            byte[] endKey;
            if (i + 1 < count) {
                long nextId = minId + (long) (((double) (maxId - minId)) * (i + 1) / count);
                if (nextId <= startId) {
                    continue;
                }
                endKey = versionedKeyStart(kind, nextId);
            } else {
                endKey = lastEnd;
            }
            ranges.add(new HistoryGroupRange(startKey, endKey));
        }
        if (ranges.isEmpty()) {
            ranges.add(new HistoryGroupRange(versionedKeyStart(kind, minId), lastEnd));
        } else if (ranges.getLast().endKey() != lastEnd) {
            HistoryGroupRange last = ranges.getLast();
            ranges.set(ranges.size() - 1, new HistoryGroupRange(last.startKey(), lastEnd));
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
                                          RocksIterator nodeIt,
                                          byte[] keyBuf16,
                                          RocksBatchWriter indexWriter,
                                          ImportStatistics stats) throws Exception {
        if (versions.size() > 1) {
            versions.sort(Comparator.comparingLong((PoiVersionRec v) -> v.timestamp)
                                  .thenComparingInt(v -> v.version));
        }

        // Load each distinct member node's version history ONCE per way instead of seeking RocksDB
        // per (version, node) and again per (event, node).
        Map<Long, List<NodeVersionRec>> wayNodes = null;
        if (kind == 'W') {
            for (PoiVersionRec version : versions) {
                if (version.visible && version.candidate && version.nodeIds != null) {
                    if (wayNodes == null) {
                        wayNodes = new HashMap<>(Math.max(8, version.nodeIds.length * 2));
                    }
                    for (long nodeId : version.nodeIds) {
                        if (!wayNodes.containsKey(nodeId)) {
                            wayNodes.put(nodeId, loadNodeTimeline(nodeId, nodeIt, keyBuf16));
                        }
                    }
                }
            }
        }

        Map<Long, PoiVersionRec> events = new java.util.TreeMap<>();
        for (int i = 0; i < versions.size(); i++) {
            PoiVersionRec version = versions.get(i);
            long nextTimestamp = i + 1 < versions.size() ? versions.get(i + 1).timestamp : Long.MAX_VALUE;
            events.put(version.timestamp, version);

            // Building/way geometry can change when one of its nodes changes even
            // if the way itself was not edited. Add those events for building ways.
            if (wayNodes != null && version.visible && version.candidate && version.nodeIds != null
                    && version.rec != null && "building".equals(version.rec.type)) {
                for (long nodeId : version.nodeIds) {
                    List<NodeVersionRec> nodeHistory = wayNodes.get(nodeId);
                    if (nodeHistory == null || nodeHistory.size() <= 1) continue;
                    for (NodeVersionRec nv : nodeHistory) {
                        if (nv.timestamp > version.timestamp && nv.timestamp < nextTimestamp) {
                            events.putIfAbsent(nv.timestamp, version);
                        }
                    }
                }
            }
        }

        List<HistoryEntry> timeline = new ArrayList<>();
        HistoryEntry current = null;
        org.locationtech.jts.geom.Geometry currentJtsGeometry = null;

        Coordinate[] lastCoords = null;
        org.locationtech.jts.geom.Geometry lastJtsGeometry = null;
        EncodedGeometry lastEncodedGeometry = null;
        float lastGeomLat = Float.NaN;
        float lastGeomLon = Float.NaN;

        double geometryTolerance = config.getImportConfiguration().getHistoryGeometryTolerance();
        double nodeMoveThreshold = config.getImportConfiguration().getHistoryNodeMoveThresholdMeters();

        for (Map.Entry<Long, PoiVersionRec> event : events.entrySet()) {
            long timestamp = event.getKey();
            PoiVersionRec version = event.getValue();
            if (!version.visible || !version.candidate || version.rec == null) {
                if (current != null) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = null;
                    currentJtsGeometry = null;
                }
                continue;
            }

            PoiIndexRec rec = version.rec;
            float lat;
            float lon;
            org.locationtech.jts.geom.Geometry nextJtsGeometry = null;
            EncodedGeometry nextEncoded = null;
            boolean reusedSameCoords = false;

            if (version.nodeIds == null) {
                lat = (float) version.lat;
                lon = (float) version.lon;
            } else {
                Coordinate[] coords = resolveWayRingCoordinates(version.nodeIds, timestamp, wayNodes);
                if (coords == null) {
                    if (current != null) {
                        timeline.add(current.withValidity(current.validFrom(), timestamp));
                        current = null;
                        currentJtsGeometry = null;
                    }
                    continue;
                }
                if (lastCoords != null && lastJtsGeometry != null && Arrays.equals(coords, lastCoords)) {
                    nextJtsGeometry = lastJtsGeometry;
                    nextEncoded = lastEncodedGeometry;
                    lat = lastGeomLat;
                    lon = lastGeomLon;
                    reusedSameCoords = true;
                } else {
                    org.locationtech.jts.geom.Geometry geometry = buildWayPolygon(coords);
                    if (geometry == null) {
                        if (current != null) {
                            timeline.add(current.withValidity(current.validFrom(), timestamp));
                            current = null;
                            currentJtsGeometry = null;
                        }
                        continue;
                    }
                    Coordinate center = geometry.getEnvelopeInternal().centre();
                    lat = (float) center.y;
                    lon = (float) center.x;
                    nextJtsGeometry = geometry;
                    lastCoords = coords;
                    lastJtsGeometry = geometry;
                    lastEncodedGeometry = null;
                    lastGeomLat = lat;
                    lastGeomLon = lon;
                }
            }

            String type = rec.type != null ? rec.type : "unknown";
            String subtype = rec.subtype != null ? rec.subtype : "";
            List<HistoryEntry.HistoryName> names = toHistoryNames(rec.names);
            HistoryEntry.HistoryAddress address = toHistoryAddress(rec);

            boolean significant;
            if (current == null) {
                significant = true;
            } else if (!Objects.equals(current.type(), type)
                    || !Objects.equals(current.subtype(), subtype)
                    || HistorySignificance.namesChanged(current.names(), names)
                    || HistorySignificance.addressChanged(current.address(), address)) {
                significant = true;
            } else if (currentJtsGeometry != null || nextJtsGeometry != null) {
                significant = !(reusedSameCoords && currentJtsGeometry == nextJtsGeometry)
                        && HistorySignificance.geometryChanged(currentJtsGeometry, nextJtsGeometry, geometryTolerance);
            } else {
                significant = HistorySignificance.nodeMoved(current.lat(), current.lon(), lat, lon, nodeMoveThreshold);
            }

            if (significant) {
                if (nextJtsGeometry != null && nextEncoded == null) {
                    nextEncoded = GeometryCodec.encode(nextJtsGeometry);
                    if (nextEncoded == null) {
                        continue;
                    }
                    if (nextJtsGeometry == lastJtsGeometry) {
                        lastEncodedGeometry = nextEncoded;
                    }
                }
                HistoryEntry next = new HistoryEntry(timestamp, 0L, version.version,
                                                     lat, lon, type, subtype, names, address, List.of(), nextEncoded);
                if (current != null) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                }
                current = next;
                currentJtsGeometry = nextJtsGeometry;
            }
            // Identical/minor edits keep the existing open interval.
        }
        if (current != null) {
            timeline.add(current);
        }
        if (timeline.isEmpty()) {
            return;
        }

        if (kind == 'W') {
            for (HistoryEntry entry : timeline) {
                if ("building".equals(entry.type())) {
                    stats.incrementBuildingsExpected();
                    break;
                }
            }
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

    private List<NodeVersionRec> loadNodeTimeline(long nodeId, RocksIterator nodeIt, byte[] keyBuf16) {
        putLongBigEndian(keyBuf16, 0, nodeId);
        putLongBigEndian(keyBuf16, 8, 0L);
        nodeIt.seek(keyBuf16);
        List<NodeVersionRec> list = null;
        while (nodeIt.isValid()) {
            byte[] key = nodeIt.key();
            if (bytesToLong(key, 0) != nodeId) {
                break;
            }
            if (list == null) {
                list = new ArrayList<>(2);
            }
            list.add(decodeNodeVersionRec(nodeIt.value(), bytesToLong(key, 8)));
            nodeIt.next();
        }
        return list == null ? List.of() : list;
    }

    private static NodeVersionRec nodeAtFromTimeline(List<NodeVersionRec> history, long timestamp) {
        if (history == null || history.isEmpty()) return null;
        int size = history.size();
        if (size == 1) {
            NodeVersionRec only = history.getFirst();
            return only.timestamp <= timestamp ? only : null;
        }
        int low = 0;
        int high = size - 1;
        NodeVersionRec selected = null;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            NodeVersionRec candidate = history.get(mid);
            if (candidate.timestamp <= timestamp) {
                selected = candidate;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return selected;
    }

    private static Coordinate[] resolveWayRingCoordinates(long[] nodeIds,
                                                          long timestamp,
                                                          Map<Long, List<NodeVersionRec>> wayNodes) {
        if (nodeIds == null || nodeIds.length < 3 || wayNodes == null) return null;
        int n = nodeIds.length;
        Coordinate[] raw = new Coordinate[n];
        for (int i = 0; i < n; i++) {
            NodeVersionRec node = nodeAtFromTimeline(wayNodes.get(nodeIds[i]), timestamp);
            if (node == null || !node.visible || !isValidLatLon(node.lat, node.lon)) return null;
            raw[i] = new Coordinate(node.lon, node.lat);
        }
        if (!raw[0].equals2D(raw[n - 1])) {
            Coordinate[] closed = Arrays.copyOf(raw, n + 1);
            closed[n] = new Coordinate(raw[0]);
            raw = closed;
        }
        return raw.length >= 4 ? raw : null;
    }

    private static org.locationtech.jts.geom.Geometry buildWayPolygon(Coordinate[] coords) {
        try {
            LinearRing shell = GEOMETRY_FACTORY.createLinearRing(coords);
            org.locationtech.jts.geom.Geometry geometry = GEOMETRY_FACTORY.createPolygon(shell);
            if (!geometry.isValid()) {
                geometry = geometry.buffer(0);
            }
            if (geometry == null || geometry.isEmpty() || !geometry.isValid()) return null;
            return geometry;
        } catch (Exception e) {
            return null;
        }
    }

    private static void putLongBigEndian(byte[] buf, int offset, long v) {
        buf[offset] = (byte) (v >>> 56);
        buf[offset + 1] = (byte) (v >>> 48);
        buf[offset + 2] = (byte) (v >>> 40);
        buf[offset + 3] = (byte) (v >>> 32);
        buf[offset + 4] = (byte) (v >>> 24);
        buf[offset + 5] = (byte) (v >>> 16);
        buf[offset + 6] = (byte) (v >>> 8);
        buf[offset + 7] = (byte) v;
    }

    private long processAdministrativeBoundariesHistorical(RocksDB relVersionDb,
                                                           RocksDB nodeVersionDb,
                                                           RocksDB wayVersionDb,
                                                           RocksDB gridIndexDb,
                                                           Path gridAppendDbPath,
                                                           Options gridOpts,
                                                           RocksDB boundariesDb,
                                                           ImportStatistics stats) throws Exception {
        // Building one boundary is independent of the others, and cost varies by orders of
        // magnitude (a country with thousands of versions vs a small municipality). Schedule
        // individual relations, largest first, so the expensive ones start early and cannot end
        // up alone in a late id-range while every other worker is idle.
        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        int availableProcessors = Runtime.getRuntime().availableProcessors();
        int maxWorkers = Math.max(4, availableProcessors);
        int workerCount = Math.min(requestedThreads, maxWorkers);
        List<long[]> tasks = boundaryRelationTasks(relVersionDb);
        if (tasks.isEmpty()) {
            return 0L;
        }
        int numWorkers = Math.min(workerCount, tasks.size());
        AtomicInteger nextTask = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numWorkers);
        ConcurrentHashMap<Long, long[]> enclavesByHost = new ConcurrentHashMap<>();

        long gridAppendBytes = 0L;
        RocksDB gridAppendDb = RocksDB.open(gridOpts, gridAppendDbPath.toString());
        try {
            try (ExecutorService executor = createExecutorService(numWorkers)) {
                for (int t = 0; t < numWorkers; t++) {
                    executor.submit(() -> {
                        stats.incrementActiveThreads();
                        try (RocksBatchWriter boundariesWriter = new RocksBatchWriter(boundariesDb, 500, stats);
                             RocksBatchWriter gridAppendWriter = new RocksBatchWriter(gridAppendDb, 50_000, stats);
                             RocksIterator relIt = relVersionDb.newIterator();
                             RocksIterator wayIt = wayVersionDb.newIterator();
                             RocksIterator nodeIt = nodeVersionDb.newIterator()) {
                            byte[] keyBuf16 = new byte[16];
                            int index;
                            while ((index = nextTask.getAndIncrement()) < tasks.size()) {
                                processBoundaryRelation(relIt, wayIt, nodeIt, keyBuf16, tasks.get(index)[0],
                                                        gridAppendWriter, boundariesWriter, enclavesByHost, stats);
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

            // Merge lock-free (cellId, osmId) entries sequentially into cellId -> long[] in gridIndexDb.
            mergeGridAppendIntoIndex(gridAppendDb, gridIndexDb, stats);
        } finally {
            gridAppendBytes = closeAndDeleteTempDb(gridAppendDb, gridAppendDbPath);
        }

        // Relation-member enclaves (e.g. Berlin inside Brandenburg) can only be subtracted once
        // every boundary geometry exists in the database.
        applyEnclaveHoles(enclavesByHost, boundariesDb, numWorkers, stats);
        return gridAppendBytes;
    }

    private void mergeGridAppendIntoIndex(RocksDB gridAppendDb, RocksDB gridIndexDb, ImportStatistics stats) throws Exception {
        try (RocksIterator it = gridAppendDb.newIterator();
             RocksBatchWriter writer = new RocksBatchWriter(gridIndexDb, 20_000, stats)) {
            it.seekToFirst();
            long currentCell = Long.MIN_VALUE;
            boolean hasCurrent = false;
            long[] ids = new long[32];
            int count = 0;

            while (it.isValid()) {
                byte[] key = it.key();
                long cellId = bytesToLong(key, 0);
                long osmId = bytesToLong(key, 8);
                if (hasCurrent && cellId != currentCell) {
                    writer.put(s2Helper.longToByteArray(currentCell), longArrayToBytes(ids, count));
                    count = 0;
                }
                currentCell = cellId;
                hasCurrent = true;
                if (count == 0 || ids[count - 1] != osmId) {
                    if (count == ids.length) {
                        ids = Arrays.copyOf(ids, ids.length * 2);
                    }
                    ids[count++] = osmId;
                }
                it.next();
            }
            if (hasCurrent && count > 0) {
                writer.put(s2Helper.longToByteArray(currentCell), longArrayToBytes(ids, count));
            }
        }
    }

    private static byte[] longArrayToBytes(long[] arr, int len) {
        byte[] out = new byte[len * 8];
        for (int i = 0; i < len; i++) {
            putLongBigEndian(out, i * 8, arr[i]);
        }
        return out;
    }

    /**
     * Subtracts inner relation members from their parent boundary. OSM models many enclaves as
     * {@code type=relation role=inner} members rather than inner ways; those holes are invisible
     * to the way-only ring builder and must be applied after all boundaries have been stored.
     */
    private void applyEnclaveHoles(Map<Long, long[]> enclavesByHost,
                                   RocksDB boundariesDb,
                                   int numWorkers,
                                   ImportStatistics stats) {
        if (enclavesByHost.isEmpty()) {
            return;
        }
        List<Map.Entry<Long, long[]>> entries = new ArrayList<>(enclavesByHost.entrySet());
        int workers = Math.clamp(numWorkers, 1, entries.size());

        // Up to 3 passes handle nested relation enclaves (state > district > city).
        for (int pass = 0; pass < 3; pass++) {
            java.util.concurrent.atomic.AtomicBoolean anyChanged = new java.util.concurrent.atomic.AtomicBoolean(false);
            AtomicInteger nextIdx = new AtomicInteger(0);
            CountDownLatch latch = new CountDownLatch(workers);
            try (ExecutorService executor = createExecutorService(workers)) {
                for (int t = 0; t < workers; t++) {
                    executor.submit(() -> {
                        try (RocksBatchWriter writer = new RocksBatchWriter(boundariesDb, 50, stats)) {
                            int idx;
                            while ((idx = nextIdx.getAndIncrement()) < entries.size()) {
                                Map.Entry<Long, long[]> entry = entries.get(idx);
                                if (subtractEnclaves(entry.getKey(), entry.getValue(), boundariesDb, writer, stats)) {
                                    anyChanged.set(true);
                                }
                            }
                        } catch (Exception e) {
                            stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                                              Kind.GEOMETRY, null, "subtract-relation-enclave-worker", e);
                        } finally {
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
            if (!anyChanged.get()) {
                break;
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
            if (geometry != null && !geometry.isValid()) {
                try {
                    geometry = org.locationtech.jts.geom.util.GeometryFixer.fix(geometry);
                } catch (Exception ignored) {
                    // keep the original; difference below is still attempted
                }
            }
            List<org.locationtech.jts.geom.Geometry> holes = new ArrayList<>();
            if (geometry != null) {
                Envelope hostEnv = geometry.getEnvelopeInternal();
                for (List<BoundaryVersionData> enclaveTimeline : enclaveTimelines) {
                    org.locationtech.jts.geom.Geometry hole = geometryActiveAt(enclaveTimeline, version.validFrom());
                    if (hole != null && !hole.isEmpty() && hostEnv.intersects(hole.getEnvelopeInternal())) {
                        if (!hole.isValid()) {
                            try {
                                hole = org.locationtech.jts.geom.util.GeometryFixer.fix(hole);
                            } catch (Exception ignored) {
                                // use the original enclave geometry
                            }
                        }
                        holes.add(hole);
                    }
                }
            }
            if (!holes.isEmpty() && geometry != null) {
                try {
                    double beforeArea = geometry.getArea();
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
                        if (!polygonal.isValid()) {
                            try {
                                polygonal = org.locationtech.jts.geom.util.GeometryFixer.fix(polygonal);
                            } catch (Exception ignored) {
                                polygonal = polygonal.buffer(0);
                            }
                        }
                        if (polygonal != null && !polygonal.isEmpty()) {
                            double afterArea = polygonal.getArea();
                            if (Math.abs(beforeArea - afterArea) > 1e-10) {
                                geometry = polygonal;
                                changed = true;
                            }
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

    private void processBoundaryRelation(RocksIterator relIt,
                                         RocksIterator wayIt,
                                         RocksIterator nodeIt,
                                         byte[] keyBuf16,
                                         long osmId,
                                         RocksBatchWriter gridAppendWriter,
                                         RocksBatchWriter boundariesWriter,
                                         ConcurrentHashMap<Long, long[]> enclavesByHost,
                                         ImportStatistics stats) throws Exception {
        putLongBigEndian(keyBuf16, 0, osmId);
        putLongBigEndian(keyBuf16, 8, 0L);
        relIt.seek(keyBuf16);
        List<RelVersionRec> versions = new ArrayList<>();
        RelRec latestActive = null;
        while (relIt.isValid()) {
            byte[] key = relIt.key();
            long id = bytesToLong(key, 0);
            if (id != osmId) {
                break;
            }
            RelVersionRec version = decodeRelVersionRec(relIt.value(), id, bytesToLong(key, 8));
            versions.add(version);
            if (version.visible && version.candidate && version.rec != null) {
                latestActive = version.rec;
            }
            relIt.next();
        }
        if (latestActive != null && latestActive.innerRelations != null && latestActive.innerRelations.length > 0) {
            enclavesByHost.put(osmId, latestActive.innerRelations);
        }
        if (!versions.isEmpty()) {
            List<BoundaryVersionData> timeline = buildBoundaryTimeline(osmId, versions, wayIt, nodeIt, keyBuf16, stats);
            storeBoundaryTimeline(osmId, timeline, boundariesWriter, gridAppendWriter, stats);
            stats.incrementBoundariesProcessed();
        }
    }

    /**
     * Returns one task per relation, ordered by descending version count. Version count is a good
     * proxy for build cost, and longest-processing-time-first scheduling keeps the tail short.
     */
    private List<long[]> boundaryRelationTasks(RocksDB relVersionDb) {
        List<long[]> tasks = new ArrayList<>();
        try (RocksIterator it = relVersionDb.newIterator()) {
            it.seekToFirst();
            long currentId = Long.MIN_VALUE;
            long count = 0;
            while (it.isValid()) {
                long id = bytesToLong(it.key(), 0);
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

    private record BoundarySample(long timestamp, RelVersionRec relationVersion) {
    }

    /**
     * Builds an administrative boundary timeline using annual checkpoint sampling.
     *
     * <p>Instead of loading every historical version of every member way and accumulating
     * coordinates across tens of thousands of micro-edits, we select at most one sample per
     * checkpoint interval (plus metadata changes, deletions, and the live final state) and
     * resolve each sample's member ways and node coordinates cleanly into a short-lived local
     * map that is discarded immediately after the polygon is built.</p>
     */
    private List<BoundaryVersionData> buildBoundaryTimeline(long osmId,
                                                            List<RelVersionRec> versions,
                                                            RocksIterator wayIt,
                                                            RocksIterator nodeIt,
                                                            byte[] keyBuf16,
                                                            ImportStatistics stats) {
        if (versions.size() > 1) {
            versions.sort(Comparator.comparingLong((RelVersionRec v) -> v.timestamp)
                                  .thenComparingInt(v -> v.version));
        }

        long checkpointInterval = config.getImportConfiguration().getBoundaryHistoryCheckpointIntervalSeconds();
        double tolerance = config.getImportConfiguration().getHistoryGeometryTolerance();

        // Step 1: Collapse relation versions to significant transitions + at most one per checkpointInterval.
        List<RelVersionRec> keyVersions = new ArrayList<>();
        RelVersionRec lastActive = null;
        long lastActiveKeptTs = Long.MIN_VALUE;
        boolean wasActive = false;

        for (RelVersionRec v : versions) {
            boolean active = v.visible && v.candidate && v.rec != null;
            if (!active) {
                if (wasActive) {
                    keyVersions.add(v);
                    wasActive = false;
                    lastActive = null;
                    lastActiveKeptTs = Long.MIN_VALUE;
                }
                continue;
            }
            if (!wasActive) {
                keyVersions.add(v);
                lastActive = v;
                lastActiveKeptTs = v.timestamp;
                wasActive = true;
            } else if (relMetaChanged(lastActive.rec, v.rec)
                    || v.timestamp - lastActiveKeptTs >= checkpointInterval) {
                keyVersions.add(v);
                lastActive = v;
                lastActiveKeptTs = v.timestamp;
            } else {
                // Fold micro-edit inside checkpoint window; remember newest members for live geometry.
                lastActive = v;
            }
        }
        if (keyVersions.isEmpty()) {
            return List.of();
        }
        RelVersionRec finalLiveVersion = wasActive ? lastActive : null;

        // Step 2: Expand long gaps (>= checkpointInterval) with at most one member-way edit per interval,
        // scanning ONLY 16-byte keys in wayVersionDb (zero value decoding or coordinate caching).
        List<BoundarySample> samples = new ArrayList<>(keyVersions.size() + 16);
        for (int i = 0; i < keyVersions.size(); i++) {
            RelVersionRec v = keyVersions.get(i);
            samples.add(new BoundarySample(v.timestamp, v));
            if (!v.visible || !v.candidate || v.rec == null) {
                continue;
            }
            long nextTs = (i + 1 < keyVersions.size()) ? keyVersions.get(i + 1).timestamp : Long.MAX_VALUE;
            if (nextTs == Long.MAX_VALUE || nextTs - v.timestamp >= checkpointInterval) {
                List<Long> wayCheckpoints = collectAnnualWayCheckpoints(
                        v.rec, v.timestamp, nextTs, checkpointInterval, wayIt, keyBuf16);
                for (long ts : wayCheckpoints) {
                    samples.add(new BoundarySample(ts, v));
                }
            }
        }

        // Step 3: Build geometry for each sample point with a short-lived coordinate map.
        List<BoundaryVersionData> timeline = new ArrayList<>(samples.size());
        BoundaryVersionData current = null;
        long lastBuiltTimestamp = Long.MIN_VALUE;

        for (BoundarySample sample : samples) {
            long timestamp = sample.timestamp();
            RelVersionRec version = sample.relationVersion();
            if (!version.visible || !version.candidate || version.rec == null) {
                if (current != null) {
                    timeline.add(current.withValidity(current.validFrom(), timestamp));
                    current = null;
                }
                continue;
            }

            org.locationtech.jts.geom.Geometry geometry;
            if (current != null && lastBuiltTimestamp != Long.MIN_VALUE
                    && timestamp - lastBuiltTimestamp < checkpointInterval) {
                // Metadata change (e.g. rename/vandalism revert) within the annual checkpoint
                // window: reuse the current simplified geometry instead of rebuilding the polygon.
                geometry = current.geometry();
            } else {
                geometry = buildBoundaryGeometryAt(
                        osmId, version.rec, timestamp, wayIt, nodeIt, keyBuf16, stats);
                if (geometry == null || geometry.isEmpty()) {
                    if (current != null) {
                        timeline.add(current.withValidity(current.validFrom(), timestamp));
                        current = null;
                    }
                    continue;
                }
                lastBuiltTimestamp = timestamp;
            }

            BoundaryVersionData next = new BoundaryVersionData(timestamp, 0L, version.version,
                                                               version.rec.level, version.rec.name, version.rec.code, geometry);
            if (current == null) {
                current = next;
            } else if (boundaryChanged(current, next, tolerance)) {
                timeline.add(current.withValidity(current.validFrom(), timestamp));
                current = next;
            }
        }

        // Step 4: Ensure a still-active boundary's live geometry reflects its latest relation members,
        // latest way versions, and latest moved nodes (keeping validTo == 0).
        if (finalLiveVersion != null && finalLiveVersion.rec != null) {
            org.locationtech.jts.geom.Geometry live = buildBoundaryGeometryAt(
                    osmId, finalLiveVersion.rec, Long.MAX_VALUE, wayIt, nodeIt, keyBuf16, stats);
            if (live != null && !live.isEmpty()) {
                if (current != null) {
                    current = new BoundaryVersionData(current.validFrom(), 0L,
                                                      finalLiveVersion.version, finalLiveVersion.rec.level,
                                                      finalLiveVersion.rec.name, finalLiveVersion.rec.code, live);
                } else {
                    current = new BoundaryVersionData(finalLiveVersion.timestamp, 0L,
                                                      finalLiveVersion.version, finalLiveVersion.rec.level,
                                                      finalLiveVersion.rec.name, finalLiveVersion.rec.code, live);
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

    private static boolean relMetaChanged(RelRec a, RelRec b) {
        return a.level != b.level
                || !Objects.equals(a.name, b.name)
                || !Objects.equals(a.code, b.code);
    }

    /**
     * Scans only the 16-byte keys of member ways in {@code wayVersionDb} to find at most one
     * way-edit timestamp per {@code checkpointInterval} within {@code [startTs + checkpointInterval, endTs)}.
     */
    private List<Long> collectAnnualWayCheckpoints(RelRec rec,
                                                   long startTs,
                                                   long endTs,
                                                   long checkpointInterval,
                                                   RocksIterator wayIt,
                                                   byte[] keyBuf16) {
        long minTs = startTs + checkpointInterval;
        if (minTs <= startTs || minTs >= endTs) {
            return List.of();
        }
        Map<Long, Long> earliestByBucket = null;
        earliestByBucket = scanWayKeyBuckets(rec.outer, startTs, minTs, endTs, checkpointInterval, wayIt, keyBuf16, earliestByBucket);
        earliestByBucket = scanWayKeyBuckets(rec.inner, startTs, minTs, endTs, checkpointInterval, wayIt, keyBuf16, earliestByBucket);
        if (earliestByBucket == null || earliestByBucket.isEmpty()) {
            return List.of();
        }
        List<Long> candidates = new ArrayList<>(earliestByBucket.values());
        Collections.sort(candidates);
        List<Long> result = new ArrayList<>(candidates.size());
        long lastPicked = startTs;
        for (long ts : candidates) {
            if (ts - lastPicked >= checkpointInterval && ts < endTs) {
                result.add(ts);
                lastPicked = ts;
            }
        }
        return result;
    }

    private Map<Long, Long> scanWayKeyBuckets(long[] wayIds,
                                              long startTs,
                                              long minTs,
                                              long endTs,
                                              long checkpointInterval,
                                              RocksIterator wayIt,
                                              byte[] keyBuf16,
                                              Map<Long, Long> earliestByBucket) {
        if (wayIds == null) {
            return earliestByBucket;
        }
        for (long wayId : wayIds) {
            putLongBigEndian(keyBuf16, 0, wayId);
            putLongBigEndian(keyBuf16, 8, minTs);
            wayIt.seek(keyBuf16);
            while (wayIt.isValid()) {
                byte[] key = wayIt.key();
                if (bytesToLong(key, 0) != wayId) {
                    break;
                }
                long ts = bytesToLong(key, 8);
                if (ts >= endTs) {
                    break;
                }
                long bucket = (ts - startTs) / checkpointInterval;
                if (earliestByBucket == null) {
                    earliestByBucket = new HashMap<>(16);
                }
                Long existing = earliestByBucket.get(bucket);
                if (existing == null || ts < existing) {
                    earliestByBucket.put(bucket, ts);
                }
                // Jump directly to the next checkpoint bucket for this way instead of scanning every micro-edit.
                long nextBucketMin = startTs + (bucket + 1) * checkpointInterval;
                if (nextBucketMin <= ts || nextBucketMin >= endTs) {
                    break;
                }
                putLongBigEndian(keyBuf16, 0, wayId);
                putLongBigEndian(keyBuf16, 8, nextBucketMin);
                wayIt.seek(keyBuf16);
            }
        }
        return earliestByBucket;
    }

    private org.locationtech.jts.geom.Geometry buildBoundaryGeometryAt(long osmId,
                                                                       RelRec rec,
                                                                       long timestamp,
                                                                       RocksIterator wayIt,
                                                                       RocksIterator nodeIt,
                                                                       byte[] keyBuf16,
                                                                       ImportStatistics stats) {
        // Short-lived per-sample coordinate cache guarantees shared corner nodes across adjacent
        // member ways get identical Coordinates, and is discarded immediately after this sample.
        Map<Long, Coordinate> nodeCoordCache = new HashMap<>();
        Map<Long, List<Coordinate>> outerCoords = resolveBoundaryMemberWays(
                rec.outer, timestamp, wayIt, nodeIt, keyBuf16, nodeCoordCache);
        if (outerCoords.isEmpty()) {
            return null;
        }
        Map<Long, List<Coordinate>> innerCoords = resolveBoundaryMemberWays(
                rec.inner, timestamp, wayIt, nodeIt, keyBuf16, nodeCoordCache);

        List<List<Coordinate>> outerRings = stitchRings(outerCoords);
        if (outerRings.isEmpty()) {
            return null;
        }
        List<List<Coordinate>> innerRings = innerCoords.isEmpty() ? Collections.emptyList() : stitchRings(innerCoords);
        // Release raw member coordinate maps before JTS polygonization/simplification.
        outerCoords.clear();
        innerCoords.clear();
        nodeCoordCache.clear();

        // Simplify rings BEFORE polygonization/validation/fixing. Large country rings have
        // 200k-500k raw vertices that reduce by 10-20x under Douglas-Peucker; simplifying first
        // avoids running O(N log N) JTS topology validation and noding on discarded vertices.
        double levelTolerance = geometrySimplificationService.getToleranceForAdminLevel(rec.level);
        if (levelTolerance > 0) {
            outerRings = simplifyRings(outerRings, levelTolerance);
            if (!innerRings.isEmpty()) {
                innerRings = simplifyRings(innerRings, levelTolerance);
            }
        }

        org.locationtech.jts.geom.Geometry geometry = polygonizeRings(outerRings, innerRings, osmId, stats);
        return (geometry == null || geometry.isEmpty()) ? null : geometry;
    }

    private static List<List<Coordinate>> simplifyRings(List<List<Coordinate>> rings, double tolerance) {
        if (rings.isEmpty() || tolerance <= 0) {
            return rings;
        }
        double tolSq = tolerance * tolerance;
        List<List<Coordinate>> simplified = new ArrayList<>(rings.size());
        for (List<Coordinate> ring : rings) {
            if (ring.size() <= 4) {
                simplified.add(ring);
                continue;
            }
            List<Coordinate> simp = douglasPeuckerRing(ring, tolSq);
            if (simp.size() >= 4 && simp.getFirst().equals2D(simp.getLast())) {
                simplified.add(simp);
            } else if (simp.size() >= 3) {
                List<Coordinate> closed = new ArrayList<>(simp.size() + 1);
                closed.addAll(simp);
                if (!simp.getFirst().equals2D(simp.getLast())) {
                    closed.add(new Coordinate(simp.getFirst()));
                }
                simplified.add(closed.size() >= 4 ? closed : ring);
            } else {
                // Keep original tiny ring rather than dropping it.
                simplified.add(ring);
            }
        }
        return simplified;
    }

    /**
     * Iterative Douglas-Peucker simplification on a closed ring using squared distances
     * (no recursion overflow, no Math.sqrt per vertex, no intermediate JTS geometry objects).
     */
    private static List<Coordinate> douglasPeuckerRing(List<Coordinate> pts, double tolSq) {
        int n = pts.size();
        boolean[] keep = new boolean[n];
        keep[0] = true;
        keep[n - 1] = true;

        int[] stack = new int[64];
        int top = 0;
        stack[top++] = 0;
        stack[top++] = n - 1;

        while (top > 0) {
            int end = stack[--top];
            int start = stack[--top];
            if (end - start <= 1) continue;

            Coordinate a = pts.get(start);
            Coordinate b = pts.get(end);
            double ax = a.x, ay = a.y;
            double dx = b.x - ax, dy = b.y - ay;
            double lenSq = dx * dx + dy * dy;

            double maxDistSq = -1.0;
            int maxIdx = -1;

            if (lenSq == 0.0) {
                for (int i = start + 1; i < end; i++) {
                    Coordinate p = pts.get(i);
                    double px = p.x - ax, py = p.y - ay;
                    double dSq = px * px + py * py;
                    if (dSq > maxDistSq) {
                        maxDistSq = dSq;
                        maxIdx = i;
                    }
                }
            } else {
                double invLenSq = 1.0 / lenSq;
                for (int i = start + 1; i < end; i++) {
                    Coordinate p = pts.get(i);
                    double px = p.x - ax, py = p.y - ay;
                    double t = (px * dx + py * dy) * invLenSq;
                    double dSq;
                    if (t <= 0.0) {
                        dSq = px * px + py * py;
                    } else if (t >= 1.0) {
                        double ex = p.x - b.x, ey = p.y - b.y;
                        dSq = ex * ex + ey * ey;
                    } else {
                        double projX = ax + t * dx;
                        double projY = ay + t * dy;
                        double rx = p.x - projX, ry = p.y - projY;
                        dSq = rx * rx + ry * ry;
                    }
                    if (dSq > maxDistSq) {
                        maxDistSq = dSq;
                        maxIdx = i;
                    }
                }
            }

            if (maxIdx >= 0 && maxDistSq > tolSq) {
                keep[maxIdx] = true;
                if (top + 4 > stack.length) {
                    stack = Arrays.copyOf(stack, stack.length * 2);
                }
                stack[top++] = start;
                stack[top++] = maxIdx;
                stack[top++] = maxIdx;
                stack[top++] = end;
            }
        }

        List<Coordinate> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            if (keep[i]) {
                out.add(pts.get(i));
            }
        }
        return out;
    }

    private Map<Long, List<Coordinate>> resolveBoundaryMemberWays(long[] wayIds,
                                                                  long timestamp,
                                                                  RocksIterator wayIt,
                                                                  RocksIterator nodeIt,
                                                                  byte[] keyBuf16,
                                                                  Map<Long, Coordinate> nodeCoordCache) {
        if (wayIds == null || wayIds.length == 0) {
            return Collections.emptyMap();
        }
        Map<Long, List<Coordinate>> result = new HashMap<>(Math.max(16, wayIds.length * 2));
        for (long wayId : wayIds) {
            if (result.containsKey(wayId)) continue;
            WayVersionRec way = seekWayAt(wayId, timestamp, wayIt, keyBuf16);
            if (way == null || !way.visible || way.nodeIds == null || way.nodeIds.length < 2) {
                continue;
            }
            List<Coordinate> coords = new ArrayList<>(way.nodeIds.length);
            boolean valid = true;
            for (long nodeId : way.nodeIds) {
                Coordinate coord = nodeCoordCache.get(nodeId);
                if (coord == null && !nodeCoordCache.containsKey(nodeId)) {
                    NodeVersionRec node = seekNodeAt(nodeId, timestamp, nodeIt, keyBuf16);
                    coord = (node != null && node.visible && isValidLatLon(node.lat, node.lon))
                            ? new Coordinate(node.lon, node.lat) : null;
                    nodeCoordCache.put(nodeId, coord);
                }
                if (coord == null) {
                    valid = false;
                    break;
                }
                coords.add(coord);
            }
            if (valid && coords.size() >= 2) {
                result.put(wayId, coords);
            }
        }
        return result;
    }

    private WayVersionRec seekWayAt(long wayId, long timestamp, RocksIterator wayIt, byte[] keyBuf16) {
        putLongBigEndian(keyBuf16, 0, wayId);
        putLongBigEndian(keyBuf16, 8, timestamp);
        wayIt.seekForPrev(keyBuf16);
        if (!wayIt.isValid()) return null;
        byte[] found = wayIt.key();
        if (bytesToLong(found, 0) != wayId) return null;
        return decodeWayVersionRec(wayIt.value(), wayId, bytesToLong(found, 8));
    }

    private NodeVersionRec seekNodeAt(long nodeId, long timestamp, RocksIterator nodeIt, byte[] keyBuf16) {
        putLongBigEndian(keyBuf16, 0, nodeId);
        putLongBigEndian(keyBuf16, 8, timestamp);
        nodeIt.seekForPrev(keyBuf16);
        if (!nodeIt.isValid()) return null;
        byte[] found = nodeIt.key();
        if (bytesToLong(found, 0) != nodeId) return null;
        return decodeNodeVersionRec(nodeIt.value(), bytesToLong(found, 8));
    }

    private boolean boundaryChanged(BoundaryVersionData previous, BoundaryVersionData next, double tolerance) {
        if (previous.level() != next.level()
                || !Objects.equals(previous.name(), next.name())
                || !Objects.equals(previous.code(), next.code())) {
            return true;
        }
        return HistorySignificance.geometryChanged(previous.geometry(), next.geometry(), tolerance);
    }

    private void storeBoundaryTimeline(long osmId,
                                       List<BoundaryVersionData> timeline,
                                       RocksBatchWriter boundariesWriter,
                                       RocksBatchWriter gridAppendWriter,
                                       ImportStatistics stats) throws Exception {
        if (timeline.isEmpty()) return;
        byte[] serialized = serializeBoundary(osmId, timeline, true);
        ArrayList<S2CellId> gridCells = boundaryGridCells(timeline, osmId, stats);
        if (gridCells != null && !gridCells.isEmpty()) {
            byte[] empty = new byte[0];
            for (S2CellId cell : gridCells) {
                byte[] key = new byte[16];
                putLongBigEndian(key, 0, cell.id());
                putLongBigEndian(key, 8, osmId);
                gridAppendWriter.put(key, empty);
            }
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
                // Adaptive tolerance keeps MIR computation to a few milliseconds even on
                // continent-sized polygons while remaining strictly interior.
                double minSpan = Math.min(mbr.getWidth(), mbr.getHeight());
                double micTolerance = Math.max(0.00001, minSpan / 100.0);
                MaximumInscribedCircle mic = new MaximumInscribedCircle(geometry, micTolerance);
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

    /**
     * The grid index maps cell -> boundary id and is not versioned; the boundary record itself
     * resolves the active version. For level <= 6 boundaries, HierarchyCache always resolves
     * against the latest geometry, so only the latest geometry needs grid coverage.
     */
    private ArrayList<S2CellId> boundaryGridCells(List<BoundaryVersionData> timeline,
                                                  long osmId,
                                                  ImportStatistics stats) {
        if (timeline.isEmpty()) {
            return null;
        }
        BoundaryVersionData latest = timeline.getLast();
        if (latest.level() <= 6) {
            return gridCells(boundaryGridCovering(latest.geometry(), osmId, stats));
        }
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

    List<S2CellId> boundaryGridCovering(org.locationtech.jts.geom.Geometry geometry,
                                        long osmId,
                                        ImportStatistics stats) {
        if (geometry == null || geometry.isEmpty()) {
            return null;
        }
        Envelope envelope = geometry.getEnvelopeInternal();
        // Antimeridian-crossing rings are intentionally unwrapped by +-360 deg during stitching
        // (e.g. Russia / USA can span [-182, +180]), so longitudes up to +-540 are valid while
        // latitudes must stay within [-90, 90]. S2 converts unwrapped longitudes seamlessly onto the sphere.
        if (!Double.isFinite(envelope.getMinX()) || !Double.isFinite(envelope.getMinY())
                || !Double.isFinite(envelope.getMaxX()) || !Double.isFinite(envelope.getMaxY())
                || envelope.getMinY() < -90.001 || envelope.getMaxY() > 90.001
                || envelope.getMinX() < -540.001 || envelope.getMaxX() > 540.001
                || envelope.getHeight() > 180.001) {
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

        S2LatLngRect bounds = envelopeToS2Rect(envelope);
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

    static boolean isValidLatLon(double lat, double lon) {
        return Double.isFinite(lat) && Double.isFinite(lon)
                && lat >= -90.0 && lat <= 90.0
                && lon >= -180.0 && lon <= 180.0;
    }

    static S2LatLngRect envelopeToS2Rect(Envelope envelope) {
        double minLat = Math.max(-90.0, Math.min(90.0, envelope.getMinY()));
        double maxLat = Math.max(-90.0, Math.min(90.0, envelope.getMaxY()));
        com.google.common.geometry.R1Interval latInterval =
                new com.google.common.geometry.R1Interval(Math.toRadians(minLat), Math.toRadians(maxLat));
        com.google.common.geometry.S1Interval lngInterval;
        if (envelope.getWidth() >= 360.0) {
            lngInterval = com.google.common.geometry.S1Interval.full();
        } else {
            double lo = normalizeLongitudeDegrees(envelope.getMinX());
            double hi = normalizeLongitudeDegrees(envelope.getMaxX());
            lngInterval = new com.google.common.geometry.S1Interval(Math.toRadians(lo), Math.toRadians(hi));
        }
        return new S2LatLngRect(latInterval, lngInterval);
    }

    private static double normalizeLongitudeDegrees(double lon) {
        double normalized = ((lon + 180.0) % 360.0 + 360.0) % 360.0 - 180.0;
        if (normalized == -180.0 && lon > 0) {
            return 180.0;
        }
        return normalized;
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
        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        List<HistoryGroupRange> ranges = historicalGroupRanges(poiIndexDb, requestedThreads, false);
        if (ranges.isEmpty()) {
            return;
        }
        int numThreads = Math.min(requestedThreads, ranges.size());
        AtomicInteger nextRange = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numThreads);
        double geometryTolerance = config.getImportConfiguration().getHistoryGeometryTolerance();

        try (ExecutorService executor = createExecutorService(numThreads)) {
            for (int t = 0; t < numThreads; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    Map<Long, List<BuildingData>> localBuffer = new HashMap<>(4096);
                    FlatBufferBuilder fbb = new FlatBufferBuilder(64 * 1024);
                    try (RocksIterator it = poiIndexDb.newIterator();
                         WriteOptions writeOptions = new WriteOptions().setDisableWAL(true)) {
                        int rangeIdx;
                        while ((rangeIdx = nextRange.getAndIncrement()) < ranges.size()) {
                            HistoryGroupRange range = ranges.get(rangeIdx);
                            int bufferedCount = 0;
                            long bufferedBytes = 0L;
                            long processedLocal = 0L;

                            it.seek(range.startKey());
                            while (it.isValid()) {
                                byte[] key = it.key();
                                if (range.endKey() != null && Arrays.compareUnsigned(key, range.endKey()) >= 0) {
                                    break;
                                }
                                if (key[0] == 'W') {
                                    long wayId = bytesToLong(key, 1);
                                    List<HistoryEntry> buildingTimeline = decodeBuildingTimeline(it.value(), geometryTolerance);
                                    if (!buildingTimeline.isEmpty()) {
                                        Set<Long> shardIds = new LinkedHashSet<>(2);
                                        long entryGeomBytes = 0L;
                                        for (HistoryEntry entry : buildingTimeline) {
                                            shardIds.add(s2Helper.getShardId(entry.lat(), entry.lon()));
                                            if (entry.boundary() != null && entry.boundary().data() != null) {
                                                entryGeomBytes += entry.boundary().data().length;
                                            }
                                        }
                                        HistoryEntry last = buildingTimeline.getLast();
                                        BuildingData data = new BuildingData(wayId, last.subtype(), null, last.boundary(),
                                                                             s2Helper.getShardId(last.lat(), last.lon()), buildingTimeline, shardIds);
                                        for (long shardId : shardIds) {
                                            localBuffer.computeIfAbsent(shardId, _ -> new ArrayList<>(4)).add(data);
                                        }
                                        bufferedCount++;
                                        bufferedBytes += 128L + entryGeomBytes;
                                        processedLocal++;
                                        if (processedLocal >= 1024) {
                                            stats.addBuildingsProcessed(processedLocal);
                                            processedLocal = 0L;
                                        }
                                        if (bufferedCount >= BUILDING_FLUSH_MAX_ITEMS
                                                || bufferedBytes >= BUILDING_FLUSH_MAX_BYTES) {
                                            fbb = flushBuildingBuffer(localBuffer, appendBuildingDb, writeOptions, fbb, stats);
                                            bufferedCount = 0;
                                            bufferedBytes = 0L;
                                        }
                                    }
                                }
                                it.next();
                            }
                            if (processedLocal > 0) {
                                stats.addBuildingsProcessed(processedLocal);
                            }
                            if (!localBuffer.isEmpty()) {
                                fbb = flushBuildingBuffer(localBuffer, appendBuildingDb, writeOptions, fbb, stats);
                            }
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.STORE, null,
                                          "history-building-worker", e);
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
    }

    private FlatBufferBuilder flushBuildingBuffer(Map<Long, List<BuildingData>> localBuffer,
                                                  RocksDB appendBuildingDb,
                                                  WriteOptions writeOptions,
                                                  FlatBufferBuilder builder,
                                                  ImportStatistics stats) {
        if (localBuffer.isEmpty()) return builder;
        try (WriteBatch batch = new WriteBatch()) {
            for (Map.Entry<Long, List<BuildingData>> entry : localBuffer.entrySet()) {
                List<BuildingData> buildings = entry.getValue();
                if (buildings.isEmpty()) continue;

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
                putLongBigEndian(key, 0, entry.getKey());
                putLongBigEndian(key, 8, seq);
                batch.put(key, builder.sizedByteArray());
            }
            appendBuildingDb.write(writeOptions, batch);
            stats.incrementRocksDbWrites();
        } catch (RocksDBException e) {
            stats.recordError(ImportStatistics.Stage.PROCESSING_BUILDINGS, Kind.STORE, null,
                              "rocks-write:append_building", e);
        } finally {
            localBuffer.clear();
        }
        if (builder.dataBuffer().capacity() > REUSABLE_FBB_MAX_CAPACITY) {
            return new FlatBufferBuilder(64 * 1024);
        }
        return builder;
    }

    /**
     * Lightweight decoder for Stage 6 that extracts only building timeline entries and skips
     * names, addresses, and hierarchies without allocating any strings for them.
     */
    private List<HistoryEntry> decodeBuildingTimeline(byte[] b, double geometryTolerance) {
        if (b.length < 4 || ByteBuffer.wrap(b).getInt(0) != HISTORY_MAGIC) {
            return List.of();
        }
        ByteBuffer bb = ByteBuffer.wrap(b);
        bb.position(4 + 1 + 8 + 8 + 4 + 8 + 8); // magic, osmType, validFrom, validTo, version, lat, lon
        skipString(bb); // top-level type
        skipString(bb); // top-level subtype
        skipNames(bb);
        skipAddress(bb);

        int count = bb.getInt();
        if (count <= 0) {
            return List.of();
        }

        List<HistoryEntry> buildingTimeline = null;
        HistoryEntry previous = null;
        for (int i = 0; i < count; i++) {
            long validFrom = bb.getLong();
            long validTo = bb.getLong();
            int version = bb.getInt();
            float lat = bb.getFloat();
            float lon = bb.getFloat();
            boolean isBuilding = matchStringEquals(bb, "building");
            String subtype = isBuilding ? getString(bb) : null;
            if (!isBuilding) {
                skipString(bb);
            }
            skipNames(bb);
            skipAddress(bb);
            skipHierarchy(bb);

            byte format = bb.get();
            int geomLen = bb.getInt();
            if (!isBuilding || geomLen <= 0) {
                if (geomLen > 0) {
                    bb.position(bb.position() + geomLen);
                }
                continue;
            }
            byte[] geomData = new byte[geomLen];
            bb.get(geomData);
            EncodedGeometry boundary = new EncodedGeometry(format, geomData);
            HistoryEntry entry = new HistoryEntry(validFrom, validTo, version, lat, lon,
                                                  "building", subtype, List.of(), null, List.of(), boundary);

            if (buildingTimeline == null) {
                buildingTimeline = new ArrayList<>(Math.min(count, 4));
                buildingTimeline.add(entry);
                previous = entry;
            } else if (!Objects.equals(previous.subtype(), entry.subtype())
                    || HistorySignificance.geometryChanged(previous.boundary(), entry.boundary(), geometryTolerance)) {
                buildingTimeline.add(entry);
                previous = entry;
            } else {
                HistoryEntry merged = previous.withValidity(previous.validFrom(), entry.validTo());
                buildingTimeline.set(buildingTimeline.size() - 1, merged);
                previous = merged;
            }
        }
        return buildingTimeline == null ? List.of() : buildingTimeline;
    }

    private static void skipString(ByteBuffer bb) {
        int len = bb.getInt();
        if (len > 0) {
            bb.position(bb.position() + len);
        }
    }

    private static boolean matchStringEquals(ByteBuffer bb, String asciiTarget) {
        int len = bb.getInt();
        int pos = bb.position();
        bb.position(pos + len);
        if (len != asciiTarget.length()) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            if ((bb.get(pos + i) & 0xFF) != asciiTarget.charAt(i)) {
                return false;
            }
        }
        return true;
    }

    private static void skipNames(ByteBuffer bb) {
        int count = bb.getInt();
        for (int i = 0; i < count; i++) {
            skipString(bb);
            skipString(bb);
        }
    }

    private static void skipAddress(ByteBuffer bb) {
        skipString(bb);
        skipString(bb);
        skipString(bb);
        skipString(bb);
        skipString(bb);
    }

    private static void skipHierarchy(ByteBuffer bb) {
        int count = bb.getInt();
        for (int i = 0; i < count; i++) {
            bb.position(bb.position() + 4); // level
            skipString(bb); // type
            skipString(bb); // name
            bb.position(bb.position() + 8); // osmId
            skipString(bb); // code
        }
    }

    private record HistoricalPoiItem(byte kind, long id, PoiIndexRec rec, long s2SortKey) {
    }

    private void pass2PoiShardingHistorical(RocksDB appendDb,
                                            RocksDB boundariesDb,
                                            RocksDB poiIndexDb,
                                            RocksDB gridIndexDb,
                                            ImportStatistics stats) {
        // Boundaries are shared across threads. Weight both caches by memory so planet-scale
        // multi-version boundaries cannot exhaust the heap.
        long boundaryCacheBytes = Math.clamp(
                Runtime.getRuntime().maxMemory() / (1024L * 1024L * 24L), 64L, 512L) * 1024L * 1024L;
        com.github.benmanes.caffeine.cache.Cache<Long, HierarchyCache.CachedBoundary> boundaryCache =
                HierarchyCache.newByteWeightedBoundaryCache(boundaryCacheBytes);
        com.github.benmanes.caffeine.cache.Cache<HierarchyCache.BoundaryVersionKey, List<com.google.common.geometry.S2Polygon>> decodedCache =
                HierarchyCache.newDecodedCache(2_000_000L);

        try {
            long est = poiIndexDb.getLongProperty("rocksdb.estimate-num-keys");
            stats.setPoiIndexTotal(Math.max(0L, est));
        } catch (RocksDBException e) {
            stats.setPoiIndexTotal(0L);
        }

        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        List<HistoryGroupRange> ranges = historicalGroupRanges(poiIndexDb, requestedThreads, true);
        if (ranges.isEmpty()) {
            stats.setPoiIndexRecReadDone();
            return;
        }
        int numReaders = Math.min(requestedThreads, ranges.size());
        AtomicInteger nextRange = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numReaders);

        try (ExecutorService executor = createExecutorService(numReaders)) {
            for (int t = 0; t < numReaders; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    HierarchyCache hierarchyCache = new HierarchyCache(boundariesDb, gridIndexDb, s2Helper,
                                                                       boundaryCache, decodedCache);
                    List<HistoricalPoiItem> chunk = new ArrayList<>(Math.min(POI_HISTORY_CHUNK_MAX_ITEMS, 4096));
                    Map<Long, List<PoiData>> localShards = new HashMap<>(4096);
                    FlatBufferBuilder fbb = new FlatBufferBuilder(64 * 1024);

                    try (RocksIterator it = poiIndexDb.newIterator();
                         WriteOptions writeOptions = new WriteOptions().setDisableWAL(true)) {
                        int rangeIdx;
                        while ((rangeIdx = nextRange.getAndIncrement()) < ranges.size()) {
                            HistoryGroupRange range = ranges.get(rangeIdx);
                            fbb = processHistoricalPoiRange(it, range.startKey(), range.endKey(),
                                                            hierarchyCache, chunk, localShards, appendDb, writeOptions, fbb, stats);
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
        stats.setPoiIndexTotal(stats.getPoiIndexRecRead());
        stats.setPoiIndexRecReadDone();
    }

    private FlatBufferBuilder processHistoricalPoiRange(RocksIterator it,
                                                        byte[] startKey,
                                                        byte[] endKey,
                                                        HierarchyCache hierarchyCache,
                                                        List<HistoricalPoiItem> chunk,
                                                        Map<Long, List<PoiData>> localShards,
                                                        RocksDB appendDb,
                                                        WriteOptions writeOptions,
                                                        FlatBufferBuilder fbb,
                                                        ImportStatistics stats) {
        if (startKey == null) {
            it.seekToFirst();
        } else {
            it.seek(startKey);
        }
        long chunkBytes = 0L;
        long readLocal = 0L;

        while (it.isValid()) {
            byte[] key = it.key();
            if (endKey != null && Arrays.compareUnsigned(key, endKey) >= 0) {
                break;
            }
            byte kind = key[0];
            long id = bytesToLong(key, 1);
            byte[] val = it.value();
            readLocal++;
            if (readLocal >= 1024) {
                stats.addPoiIndexRecRead(readLocal);
                readLocal = 0L;
            }

            // Building polygon geometries are stored in buildings_shards, not duplicated in poi_shards.
            PoiIndexRec rec = decodePoiIndexRecForPoiSharding(val, kind == 'W');
            rec.kind = kind;
            rec.id = id;
            if (rec.timeline != null && !rec.timeline.isEmpty()) {
                HistoryEntry last = rec.timeline.getLast();
                long sortKey = (Float.isFinite(last.lat()) && Float.isFinite(last.lon()))
                        ? S2CellId.fromLatLng(S2LatLng.fromDegrees(last.lat(), last.lon())).id()
                        : 0L;
                chunk.add(new HistoricalPoiItem(kind, id, rec, sortKey));
                chunkBytes += val.length + 128L;
            }

            if (chunk.size() >= POI_HISTORY_CHUNK_MAX_ITEMS || chunkBytes >= POI_HISTORY_CHUNK_MAX_BYTES) {
                fbb = resolveAndFlushHistoricalPoiChunk(chunk, hierarchyCache, localShards, appendDb, writeOptions, fbb, stats);
                chunkBytes = 0L;
            }
            it.next();
        }
        if (readLocal > 0) {
            stats.addPoiIndexRecRead(readLocal);
        }
        if (!chunk.isEmpty()) {
            fbb = resolveAndFlushHistoricalPoiChunk(chunk, hierarchyCache, localShards, appendDb, writeOptions, fbb, stats);
        }
        return fbb;
    }

    private FlatBufferBuilder resolveAndFlushHistoricalPoiChunk(List<HistoricalPoiItem> chunk,
                                                                HierarchyCache hierarchyCache,
                                                                Map<Long, List<PoiData>> localShards,
                                                                RocksDB appendDb,
                                                                WriteOptions writeOptions,
                                                                FlatBufferBuilder builder,
                                                                ImportStatistics stats) {
        // Sort by S2 cell so consecutive POIs hit the same boundary grid cell, HierarchyCache
        // validity window, and output shard.
        chunk.sort((a, b) -> Long.compareUnsigned(a.s2SortKey(), b.s2SortKey()));
        localShards.clear();

        int processed = 0;
        for (HistoricalPoiItem item : chunk) {
            PoiIndexRec rec = item.rec();
            List<HistoryEntry> resolvedTimeline = new ArrayList<>(rec.timeline.size());
            for (HistoryEntry entry : rec.timeline) {
                List<HierarchyCache.SimpleHierarchyItem> hierarchy =
                        (Float.isFinite(entry.lat()) && Float.isFinite(entry.lon()))
                                ? hierarchyCache.resolve(entry.lon(), entry.lat(), entry.validFrom())
                                : List.of();
                EncodedGeometry poiBoundary = (item.kind() == 'W' && "building".equals(entry.type()))
                        ? null : entry.boundary();
                resolvedTimeline.add(new HistoryEntry(entry.validFrom(), entry.validTo(), entry.version(),
                                                      entry.lat(), entry.lon(), entry.type(), entry.subtype(), entry.names(),
                                                      entry.address(), toHistoryHierarchy(hierarchy), poiBoundary));
            }
            HistoryEntry last = resolvedTimeline.getLast();
            PoiData data = new PoiData(item.id(), last.lat(), last.lon(), last.type(), last.subtype(),
                                       toNameData(last.names()), toAddressData(last.address()), toSimpleHierarchy(last.hierarchy()),
                                       last.boundary(), rec.osmType, resolvedTimeline);

            if (resolvedTimeline.size() == 1) {
                if (Float.isFinite(last.lat()) && Float.isFinite(last.lon())) {
                    long shardId = s2Helper.getShardId(last.lat(), last.lon());
                    localShards.computeIfAbsent(shardId, _ -> new ArrayList<>(8)).add(data);
                }
            } else {
                Set<Long> shardIds = new LinkedHashSet<>(2);
                for (HistoryEntry entry : resolvedTimeline) {
                    if (Float.isFinite(entry.lat()) && Float.isFinite(entry.lon())) {
                        shardIds.add(s2Helper.getShardId(entry.lat(), entry.lon()));
                    }
                }
                for (long shardId : shardIds) {
                    localShards.computeIfAbsent(shardId, _ -> new ArrayList<>(8)).add(data);
                }
            }
            processed++;
        }
        chunk.clear();
        stats.incrementPoisProcessed(processed);

        if (localShards.isEmpty()) {
            return builder;
        }
        try (WriteBatch batch = new WriteBatch()) {
            for (Map.Entry<Long, List<PoiData>> entry : localShards.entrySet()) {
                List<PoiData> pois = entry.getValue();
                if (pois.isEmpty()) continue;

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
                putLongBigEndian(key, 0, entry.getKey());
                putLongBigEndian(key, 8, seq);
                batch.put(key, builder.sizedByteArray());
            }
            appendDb.write(writeOptions, batch);
            stats.incrementRocksDbWrites();
        } catch (RocksDBException e) {
            stats.recordError(ImportStatistics.Stage.PROCESSING_POIS_SHARDING, Kind.STORE, null,
                              "rocks-write:append_poi", e);
        } finally {
            localShards.clear();
        }
        if (builder.dataBuffer().capacity() > REUSABLE_FBB_MAX_CAPACITY) {
            return new FlatBufferBuilder(64 * 1024);
        }
        return builder;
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
                                    if (!isValidLatLon(n.getLatitude(), n.getLongitude())) {
                                        continue;
                                    }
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
        String cached = tagCache.get(s);
        if (cached != null) return cached;
        if (tagCache.size() < TAG_CACHE_MAX_SIZE) {
            String prev = tagCache.putIfAbsent(s, s);
            return prev != null ? prev : s;
        }
        return s;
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

    private List<HistoryGroupRange> unsignedShardRanges(RocksDB appendDb, int requestedThreads) {
        long minShard;
        long maxShard;
        try (RocksIterator it = appendDb.newIterator()) {
            it.seekToFirst();
            if (!it.isValid()) {
                return List.of();
            }
            minShard = bytesToLong(it.key(), 0);
            it.seekToLast();
            maxShard = it.isValid() ? bytesToLong(it.key(), 0) : minShard;
        }

        int targetRanges = Math.max(1, requestedThreads) * 16;
        if (minShard == maxShard || targetRanges == 1) {
            return List.of(new HistoryGroupRange(shardKeyStart(minShard), null));
        }

        // Prefer RocksDB SST file boundaries: they reflect actual data density in O(1) time
        // without scanning the DB, avoiding skew from oceans or outlier coordinates.
        List<Long> sstSplits = collectSstShardBoundaries(appendDb, minShard, targetRanges);
        if (sstSplits.size() >= Math.max(2, requestedThreads)) {
            List<HistoryGroupRange> ranges = new ArrayList<>(sstSplits.size());
            for (int i = 0; i < sstSplits.size(); i++) {
                byte[] startKey = shardKeyStart(sstSplits.get(i));
                byte[] endKey = (i + 1 < sstSplits.size()) ? shardKeyStart(sstSplits.get(i + 1)) : null;
                ranges.add(new HistoryGroupRange(startKey, endKey));
            }
            return ranges;
        }

        BigInteger min = unsignedLongToBigInt(minShard);
        BigInteger max = unsignedLongToBigInt(maxShard);
        BigInteger span = max.subtract(min);
        BigInteger parts = BigInteger.valueOf(targetRanges);

        List<HistoryGroupRange> ranges = new ArrayList<>(targetRanges);
        BigInteger prevStart = null;
        for (int i = 0; i < targetRanges; i++) {
            BigInteger start = min.add(span.multiply(BigInteger.valueOf(i)).divide(parts));
            if (prevStart != null && start.compareTo(prevStart) <= 0) {
                continue;
            }
            prevStart = start;
            byte[] startKey = shardKeyStart(start.longValue());
            byte[] endKey = null;
            if (i + 1 < targetRanges) {
                BigInteger next = min.add(span.multiply(BigInteger.valueOf(i + 1)).divide(parts));
                if (next.compareTo(start) <= 0) {
                    continue;
                }
                endKey = shardKeyStart(next.longValue());
            }
            ranges.add(new HistoryGroupRange(startKey, endKey));
        }
        if (ranges.isEmpty()) {
            ranges.add(new HistoryGroupRange(shardKeyStart(minShard), null));
        } else if (ranges.getLast().endKey() != null) {
            HistoryGroupRange last = ranges.getLast();
            ranges.set(ranges.size() - 1, new HistoryGroupRange(last.startKey(), null));
        }
        return ranges;
    }

    private List<Long> collectSstShardBoundaries(RocksDB appendDb, long minShard, int targetRanges) {
        try {
            try (FlushOptions fo = new FlushOptions().setWaitForFlush(true)) {
                appendDb.flush(fo);
            }
            List<LiveFileMetaData> files = appendDb.getLiveFilesMetaData();
            if (files == null || files.size() < 2) {
                return List.of();
            }
            List<Long> raw = new ArrayList<>(files.size() * 2 + 1);
            raw.add(minShard);
            for (LiveFileMetaData file : files) {
                byte[] sk = file.smallestKey();
                if (sk != null && sk.length >= 8) {
                    long s = bytesToLong(sk, 0);
                    if (Long.compareUnsigned(s, minShard) >= 0) {
                        raw.add(s);
                    }
                }
                byte[] lk = file.largestKey();
                if (lk != null && lk.length >= 8) {
                    long l = bytesToLong(lk, 0);
                    if (Long.compareUnsigned(l, minShard) >= 0) {
                        raw.add(l);
                    }
                }
            }
            raw.sort(Long::compareUnsigned);
            List<Long> unique = new ArrayList<>(raw.size());
            for (long v : raw) {
                if (unique.isEmpty() || unique.getLast() != v) {
                    unique.add(v);
                }
            }
            if (unique.size() <= targetRanges) {
                return unique;
            }
            List<Long> sampled = new ArrayList<>(targetRanges);
            for (int i = 0; i < targetRanges; i++) {
                int idx = (int) (((long) i * unique.size()) / targetRanges);
                long v = unique.get(idx);
                if (sampled.isEmpty() || sampled.getLast() != v) {
                    sampled.add(v);
                }
            }
            return sampled;
        } catch (Exception ignored) {
            return List.of();
        }
    }

    private static BigInteger unsignedLongToBigInt(long v) {
        if (v >= 0) {
            return BigInteger.valueOf(v);
        }
        return BigInteger.valueOf(v & Long.MAX_VALUE).setBit(63);
    }

    private static byte[] shardKeyStart(long shardId) {
        byte[] key = new byte[16];
        putLongBigEndian(key, 0, shardId);
        putLongBigEndian(key, 8, 0L);
        return key;
    }

    private void compactBuildingShards(RocksDB appendDb, RocksDB buildingsDb, ImportStatistics stats) {
        stats.setCompactionStartTime(System.currentTimeMillis());
        stats.setCompactionEntriesTotal(buildingSequence.get());
        stats.resetCompactionProgress();

        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        List<HistoryGroupRange> ranges = unsignedShardRanges(appendDb, requestedThreads);
        if (ranges.isEmpty()) {
            return;
        }
        int numThreads = Math.min(requestedThreads, ranges.size());
        AtomicInteger nextRange = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numThreads);

        try (ExecutorService executor = createExecutorService(numThreads)) {
            for (int t = 0; t < numThreads; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    Building reusableBuilding = new Building();
                    BuildingVersion reusableVersion = new BuildingVersion();
                    Geometry reusableGeom = new Geometry();
                    FlatBufferBuilder fbb = new FlatBufferBuilder(64 * 1024);
                    List<byte[]> currentShardChunks = new ArrayList<>();

                    try (RocksIterator iterator = appendDb.newIterator();
                         RocksBatchWriter writer = new RocksBatchWriter(buildingsDb, 250, 8L * 1024 * 1024, stats)) {
                        int rangeIdx;
                        while ((rangeIdx = nextRange.getAndIncrement()) < ranges.size()) {
                            HistoryGroupRange range = ranges.get(rangeIdx);
                            iterator.seek(range.startKey());
                            long currentShardId = Long.MIN_VALUE;
                            boolean hasShard = false;
                            currentShardChunks.clear();

                            while (iterator.isValid()) {
                                byte[] key = iterator.key();
                                if (range.endKey() != null && Arrays.compareUnsigned(key, range.endKey()) >= 0) {
                                    break;
                                }
                                long shardId = bytesToLong(key, 0);
                                if (hasShard && shardId != currentShardId) {
                                    fbb = flushCompactedBuildingShard(currentShardChunks, currentShardId, writer,
                                                                      fbb, reusableBuilding, reusableVersion, reusableGeom, stats);
                                    stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
                                    currentShardChunks.clear();
                                }
                                currentShardId = shardId;
                                hasShard = true;
                                // RocksJava iterator.value() already allocates a fresh byte[] copy.
                                currentShardChunks.add(iterator.value());
                                iterator.next();
                            }

                            if (hasShard && !currentShardChunks.isEmpty()) {
                                fbb = flushCompactedBuildingShard(currentShardChunks, currentShardId, writer,
                                                                  fbb, reusableBuilding, reusableVersion, reusableGeom, stats);
                                stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
                                currentShardChunks.clear();
                            }
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null,
                                          "compact-buildings-worker", e);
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
    }

    private FlatBufferBuilder flushCompactedBuildingShard(List<byte[]> chunks,
                                                          long shardId,
                                                          RocksBatchWriter writer,
                                                          FlatBufferBuilder builder,
                                                          Building reusableBuilding,
                                                          BuildingVersion reusableVersion,
                                                          Geometry reusableGeom,
                                                          ImportStatistics stats) {
        if (chunks.size() == 1) {
            try {
                writer.put(s2Helper.longToByteArray(shardId), chunks.getFirst());
            } catch (RocksDBException e) {
                stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null, "rocks-put:buildings", e);
            }
            return builder;
        }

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

        builder.clear();
        int[] allOffsets = new int[totalBuildings];
        int idx = 0;

        for (byte[] chunk : chunks) {
            ByteBuffer buf = ByteBuffer.wrap(chunk);
            BuildingList buildingList = BuildingList.getRootAsBuildingList(buf);
            int count = buildingList.buildingsLength();

            for (int i = 0; i < count; i++) {
                buildingList.buildings(reusableBuilding, i);
                allOffsets[idx++] = copyBuildingFromFlatBuffer(builder, reusableBuilding, reusableVersion, reusableGeom);
            }
        }

        int buildingsVec = BuildingList.createBuildingsVector(builder, allOffsets);
        int buildingList = BuildingList.createBuildingList(builder, buildingsVec);
        builder.finish(buildingList);
        try {
            writer.put(s2Helper.longToByteArray(shardId), builder.sizedByteArray());
        } catch (RocksDBException e) {
            stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null, "rocks-put:buildings", e);
        }
        if (builder.dataBuffer().capacity() > REUSABLE_FBB_MAX_CAPACITY) {
            return new FlatBufferBuilder(64 * 1024);
        }
        return builder;
    }

    private static int copyString(FlatBufferBuilder builder, ByteBuffer bb) {
        return bb != null ? builder.createString(bb) : 0;
    }

    private int copyBuildingFromFlatBuffer(FlatBufferBuilder builder,
                                           Building building,
                                           BuildingVersion reusableVersion,
                                           Geometry reusableGeom) {
        int nameOff = copyString(builder, building.nameAsByteBuffer());
        int codeOff = copyString(builder, building.codeAsByteBuffer());
        int geometryOff = copyGeometryTable(builder, building.geometry(reusableGeom));

        int historyLen = building.historyLength();
        int[] historyOffs = new int[historyLen];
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
        int nameOff = copyString(builder, version.nameAsByteBuffer());
        int codeOff = copyString(builder, version.codeAsByteBuffer());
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
        stats.resetCompactionProgress();

        int requestedThreads = Math.max(1, config.getImportConfiguration().getThreads());
        List<HistoryGroupRange> ranges = unsignedShardRanges(appendDb, requestedThreads);
        if (ranges.isEmpty()) {
            return;
        }
        int numThreads = Math.min(requestedThreads, ranges.size());
        AtomicInteger nextRange = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numThreads);

        try (ExecutorService executor = createExecutorService(numThreads)) {
            for (int t = 0; t < numThreads; t++) {
                executor.submit(() -> {
                    stats.incrementActiveThreads();
                    POI reusablePoi = new POI();
                    PoiVersion reusableVersion = new PoiVersion();
                    Name reusableName = new Name();
                    HierarchyItem reusableHier = new HierarchyItem();
                    Address reusableAddr = new Address();
                    Geometry reusableGeom = new Geometry();
                    FlatBufferBuilder fbb = new FlatBufferBuilder(64 * 1024);
                    List<byte[]> currentShardChunks = new ArrayList<>();

                    try (RocksIterator iterator = appendDb.newIterator();
                         RocksBatchWriter writer = new RocksBatchWriter(shardsDb, 250, 8L * 1024 * 1024, stats)) {
                        int rangeIdx;
                        while ((rangeIdx = nextRange.getAndIncrement()) < ranges.size()) {
                            HistoryGroupRange range = ranges.get(rangeIdx);
                            iterator.seek(range.startKey());
                            long currentShardId = Long.MIN_VALUE;
                            boolean hasShard = false;
                            currentShardChunks.clear();

                            while (iterator.isValid()) {
                                byte[] key = iterator.key();
                                if (range.endKey() != null && Arrays.compareUnsigned(key, range.endKey()) >= 0) {
                                    break;
                                }
                                long shardId = bytesToLong(key, 0);
                                if (hasShard && shardId != currentShardId) {
                                    fbb = flushCompactedShard(currentShardChunks, currentShardId, writer, fbb,
                                                              reusablePoi, reusableVersion, reusableName, reusableHier,
                                                              reusableAddr, reusableGeom, stats);
                                    stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
                                    currentShardChunks.clear();
                                }
                                currentShardId = shardId;
                                hasShard = true;
                                currentShardChunks.add(iterator.value());
                                iterator.next();
                            }

                            if (hasShard && !currentShardChunks.isEmpty()) {
                                fbb = flushCompactedShard(currentShardChunks, currentShardId, writer, fbb,
                                                          reusablePoi, reusableVersion, reusableName, reusableHier,
                                                          reusableAddr, reusableGeom, stats);
                                stats.incrementCompactionEntriesProcessed(currentShardChunks.size());
                                currentShardChunks.clear();
                            }
                        }
                    } catch (Exception e) {
                        stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null,
                                          "compact-pois-worker", e);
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
    }

    private FlatBufferBuilder flushCompactedShard(List<byte[]> chunks,
                                                  long shardId,
                                                  RocksBatchWriter writer,
                                                  FlatBufferBuilder builder,
                                                  POI reusablePoi,
                                                  PoiVersion reusableVersion,
                                                  Name reusableName,
                                                  HierarchyItem reusableHier,
                                                  Address reusableAddr,
                                                  Geometry reusableGeom,
                                                  ImportStatistics stats) {
        if (chunks.size() == 1) {
            try {
                writer.put(s2Helper.longToByteArray(shardId), chunks.getFirst());
            } catch (RocksDBException e) {
                stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null, "rocks-put:poi_shards", e);
            }
            return builder;
        }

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

        builder.clear();
        int[] allOffsets = new int[totalPois];
        int idx = 0;

        for (byte[] chunk : chunks) {
            ByteBuffer buf = ByteBuffer.wrap(chunk);
            POIList poiList = POIList.getRootAsPOIList(buf);
            int count = poiList.poisLength();

            for (int i = 0; i < count; i++) {
                poiList.pois(reusablePoi, i);
                allOffsets[idx++] = copyPoiFromFlatBuffer(builder, reusablePoi, reusableVersion,
                                                          reusableName, reusableHier, reusableAddr, reusableGeom);
            }
        }

        int poisVec = POIList.createPoisVector(builder, allOffsets);
        int poiList = POIList.createPOIList(builder, poisVec);
        builder.finish(poiList);
        try {
            writer.put(s2Helper.longToByteArray(shardId), builder.sizedByteArray());
        } catch (RocksDBException e) {
            stats.recordError(ImportStatistics.Stage.COMPACTING_POIS, Kind.STORE, null, "rocks-put:poi_shards", e);
        }
        if (builder.dataBuffer().capacity() > REUSABLE_FBB_MAX_CAPACITY) {
            return new FlatBufferBuilder(64 * 1024);
        }
        return builder;
    }

    private int copyPoiFromFlatBuffer(FlatBufferBuilder builder,
                                      POI poi,
                                      PoiVersion reusableVersion,
                                      Name reusableName,
                                      HierarchyItem reusableHier,
                                      Address reusableAddr,
                                      Geometry reusableGeom) {
        int typeOff = copyString(builder, poi.typeAsByteBuffer());
        int subtypeOff = copyString(builder, poi.subtypeAsByteBuffer());

        int namesLen = poi.namesLength();
        int[] nameOffs = new int[namesLen];
        for (int j = 0; j < namesLen; j++) {
            poi.names(reusableName, j);
            nameOffs[j] = Name.createName(builder,
                                          copyString(builder, reusableName.langAsByteBuffer()),
                                          copyString(builder, reusableName.textAsByteBuffer()));
        }
        int namesVecOff = POI.createNamesVector(builder, nameOffs);

        int addressOff = 0;
        if (poi.address(reusableAddr) != null) {
            addressOff = com.dedicatedcode.paikka.flatbuffers.Address.createAddress(builder,
                                                                                    copyString(builder, reusableAddr.streetAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.houseNumberAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.postcodeAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.cityAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.countryAsByteBuffer()));
        }

        int hierLen = poi.hierarchyLength();
        int[] hierOffs = new int[hierLen];
        for (int j = 0; j < hierLen; j++) {
            poi.hierarchy(reusableHier, j);
            hierOffs[j] = com.dedicatedcode.paikka.flatbuffers.HierarchyItem.createHierarchyItem(builder,
                    reusableHier.level(),
                                                                                                 copyString(builder, reusableHier.typeAsByteBuffer()),
                                                                                                 copyString(builder, reusableHier.nameAsByteBuffer()),
                    reusableHier.osmId(),
                                                                                                 copyString(builder, reusableHier.codeAsByteBuffer()));
        }
        int hierVecOff = POI.createHierarchyVector(builder, hierOffs);

        int boundaryOff = copyGeometryTable(builder, poi.boundary(reusableGeom));

        int historyLen = poi.historyLength();
        int[] historyOffs = new int[historyLen];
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
        int typeOff = copyString(builder, version.typeAsByteBuffer());
        int subtypeOff = copyString(builder, version.subtypeAsByteBuffer());

        int namesLen = version.namesLength();
        int[] nameOffs = new int[namesLen];
        for (int j = 0; j < namesLen; j++) {
            version.names(reusableName, j);
            nameOffs[j] = Name.createName(builder,
                                          copyString(builder, reusableName.langAsByteBuffer()),
                                          copyString(builder, reusableName.textAsByteBuffer()));
        }
        int namesVecOff = PoiVersion.createNamesVector(builder, nameOffs);

        int addressOff = 0;
        if (version.address(reusableAddr) != null) {
            addressOff = com.dedicatedcode.paikka.flatbuffers.Address.createAddress(builder,
                                                                                    copyString(builder, reusableAddr.streetAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.houseNumberAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.postcodeAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.cityAsByteBuffer()),
                                                                                    copyString(builder, reusableAddr.countryAsByteBuffer()));
        }

        int hierLen = version.hierarchyLength();
        int[] hierOffs = new int[hierLen];
        for (int j = 0; j < hierLen; j++) {
            version.hierarchy(reusableHier, j);
            hierOffs[j] = com.dedicatedcode.paikka.flatbuffers.HierarchyItem.createHierarchyItem(builder,
                    reusableHier.level(),
                                                                                                 copyString(builder, reusableHier.typeAsByteBuffer()),
                                                                                                 copyString(builder, reusableHier.nameAsByteBuffer()),
                    reusableHier.osmId(),
                                                                                                 copyString(builder, reusableHier.codeAsByteBuffer()));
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
            if (!holes.isEmpty()) {
                Envelope shellEnv = shell.getEnvelopeInternal();
                IndexedPointInAreaLocator locator = null;
                for (Polygon hole : holes) {
                    LinearRing ring = hole.getExteriorRing();
                    if (ring.getNumPoints() < 4) continue;
                    Coordinate probe = ring.getCoordinateN(0);
                    if (shellEnv.contains(probe)) {
                        if (locator == null) {
                            locator = new IndexedPointInAreaLocator(shell);
                        }
                        if (locator.locate(probe) == Location.INTERIOR) {
                            assignedHoles.add(ring);
                        }
                    }
                }
            }
            Polygon polygon = shell;
            if (!assignedHoles.isEmpty()) {
                polygon = GEOMETRY_FACTORY.createPolygon(
                        shell.getExteriorRing(),
                        assignedHoles.toArray(new LinearRing[0]));
                if (!polygon.isValid()) {
                    try {
                        org.locationtech.jts.geom.Geometry repaired = org.locationtech.jts.geom.util.GeometryFixer.fix(polygon);
                        org.locationtech.jts.geom.Geometry polygonal = polygonalPart(repaired);
                        if (polygonal != null && !polygonal.isEmpty()) {
                            for (int i = 0; i < polygonal.getNumGeometries(); i++) {
                                org.locationtech.jts.geom.Geometry part = polygonal.getGeometryN(i);
                                if (part instanceof Polygon p && !p.isEmpty()) {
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
            }
            result.add(polygon);
        }
        if (result.isEmpty()) return null;

        if (result.size() == 1) {
            return result.getFirst();
        }
        org.locationtech.jts.geom.Geometry combined = GEOMETRY_FACTORY.createMultiPolygon(result.toArray(new Polygon[0]));
        if (!combined.isValid()) {
            try {
                combined = org.locationtech.jts.geom.util.GeometryFixer.fix(combined);
            } catch (Exception e) {
                try {
                    combined = combined.buffer(0);
                } catch (Exception e2) {
                    stats.recordError(ImportStatistics.Stage.PROCESSING_ADMIN_BOUNDARIES,
                                      Kind.GEOMETRY, osmId, "repair-multipolygon", e2);
                    return null;
                }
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
                if (polygon.isValid()) {
                    if (!polygon.isEmpty()) {
                        polygons.add(polygon);
                    }
                    continue;
                }
                org.locationtech.jts.geom.Geometry repaired;
                try {
                    repaired = org.locationtech.jts.geom.util.GeometryFixer.fix(polygon);
                } catch (Exception fixFailure) {
                    repaired = polygon.buffer(0);
                }
                if (repaired != null && !repaired.isEmpty()) {
                    for (int i = 0; i < repaired.getNumGeometries(); i++) {
                        org.locationtech.jts.geom.Geometry part = repaired.getGeometryN(i);
                        if (part instanceof Polygon repairedPolygon && !repairedPolygon.isEmpty()) {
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
                    double lat = buffer.getDouble(0);
                    double lon = buffer.getDouble(8);
                    if (!isValidLatLon(lat, lon)) return null;
                    coordinates.add(new Coordinate(lon, lat));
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
            Long nextWayId;
            while ((nextWayId = findNextWay(ring.getLast(), wayCoordinates, usedWays, byStart, byEnd)) != null) {
                Coordinate ringEnd = ring.getLast();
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
            }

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

        // Slow path for antimeridian wrap: only reachable near +-180 longitude.
        if (Math.abs(ringEnd.x) > 170.0) {
            for (Map.Entry<Long, List<Coordinate>> entry : wayCoordinates.entrySet()) {
                if (usedWays.contains(entry.getKey())) continue;
                List<Coordinate> way = entry.getValue();
                if (antimeridianWrapOffset(ringEnd, way.getFirst()) != 0
                        || antimeridianWrapOffset(ringEnd, way.getLast()) != 0) {
                    return entry.getKey();
                }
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
                double minSpan = Math.min(mbr.getWidth(), mbr.getHeight());
                double micTolerance = Math.max(0.00001, minSpan / 100.0);
                MaximumInscribedCircle mic = new MaximumInscribedCircle(geometry, micTolerance);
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
        try (RandomAccessFile file = new RandomAccessFile(pbfFile.toFile(), "r"); FileChannel channel = file.getChannel()) {

            long fileSize = channel.size();

            int bufSize = (int) Math.clamp(fileSize, 64 * 1024L, 4 * 1024 * 1024L);
            InputStream inputStream = new InputStream() {
                private long position = 0;
                private final ByteBuffer currentBuffer = ByteBuffer.allocate(bufSize);
                private boolean hasData = false;

                private void refillBuffer() throws IOException {
                    if (position >= fileSize) {
                        hasData = false;
                        return;
                    }

                    currentBuffer.clear();
                    int bytesRead = channel.read(currentBuffer, position);

                    if (bytesRead <= 0) {
                        hasData = false;
                        return;
                    }

                    currentBuffer.flip();
                    position += bytesRead;
                    hasData = true;
                }

                @Override
                public int read() throws IOException {
                    if (!hasData || !currentBuffer.hasRemaining()) {
                        refillBuffer();
                        if (!hasData || !currentBuffer.hasRemaining()) {
                            return -1;
                        }
                    }
                    return currentBuffer.get() & 0xFF;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    if (!hasData || !currentBuffer.hasRemaining()) {
                        refillBuffer();
                        if (!hasData || !currentBuffer.hasRemaining()) {
                            return -1;
                        }
                    }

                    int available = currentBuffer.remaining();
                    int toRead = Math.min(len, available);
                    currentBuffer.get(b, off, toRead);
                    return toRead;
                }
            };

            consumer.accept(new PbfIterator(inputStream, false));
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

        stats.recordTmpDbSize("grid_index", grid);
        stats.recordTmpDbSize("building_grid_index", buildingGrid);
        stats.recordTmpDbSize("node_cache", node);
        stats.recordTmpDbSize("way_index", way);
        stats.recordTmpDbSize("boundary_way_index", boundaryWay);
        stats.recordTmpDbSize("needed_nodes", needed);
        stats.recordTmpDbSize("rel_index", rel);
        stats.recordTmpDbSize("poi_index", poi);
        stats.recordTmpDbSize("append_poi", append);
        stats.recordTmpDbSize("append_building", appendBuilding);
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

    private record BuildingData(long id, String name, String code, EncodedGeometry geometry, long shardId,
                                List<HistoryEntry> timeline, Set<Long> shardIds) {
        BuildingData(long id, String name, String code, EncodedGeometry geometry, long shardId) {
            this(id, name, code, geometry, shardId, List.of(), Set.of(shardId));
        }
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
        private static final long DEFAULT_MAX_BYTES = 16L * 1024 * 1024;
        private final RocksDB db;
        private final WriteOptions writeOptions;
        private final ImportStatistics stats;
        private final int maxOps;
        private final long maxBytes;
        private final Object lock = new Object();
        private final WriteBatch batch = new WriteBatch();
        private int ops = 0;
        private long bytes = 0L;

        RocksBatchWriter(RocksDB db, int maxOps, ImportStatistics stats) {
            this(db, maxOps, DEFAULT_MAX_BYTES, stats);
        }

        RocksBatchWriter(RocksDB db, int maxOps, long maxBytes, ImportStatistics stats) {
            this.db = db;
            this.maxOps = Math.max(1, maxOps);
            this.maxBytes = Math.max(1024 * 1024L, maxBytes);
            this.stats = stats;
            this.writeOptions = new WriteOptions().setDisableWAL(true);
        }

        public void put(byte[] key, byte[] value) throws RocksDBException {
            synchronized (lock) {
                batch.put(key, value);
                ops++;
                bytes += key.length + value.length;
                if (ops >= maxOps || bytes >= maxBytes) {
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
                    bytes = 0L;
                }
            }
        }

        private void flushInternal() throws RocksDBException {
            db.write(writeOptions, batch);
            stats.incrementRocksDbWrites();
            batch.clear();
            ops = 0;
            bytes = 0L;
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

    private record PeriodicFlusher(ScheduledExecutorService scheduler) implements AutoCloseable {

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

    static class PoiIndexRec {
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

    PoiIndexRec buildPoiIndexRecFromEntity(OsmEntity e) {
        PoiIndexRec rec = new PoiIndexRec();
        rec.type = "unknown";
        rec.subtype = "";

        boolean hasPoiType = false;
        boolean hasAddressTags = false;

        for (int i = 0; i < e.getNumberOfTags(); i++) {
            OsmTag t = e.getTag(i);
            String k = t.getKey();

            if (isPoiFastKey(k) && (!hasPoiType || !"building".equals(k))) {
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

    private PoiIndexRec decodePoiIndexRecForPoiSharding(byte[] b, boolean stripBuildingBoundary) {
        if (b.length >= 4 && ByteBuffer.wrap(b).getInt(0) == HISTORY_MAGIC) {
            return decodePoiIndexRecHistory(b, stripBuildingBoundary);
        }
        return decodePoiIndexRec(b);
    }

    private PoiIndexRec decodePoiIndexRecHistory(byte[] b) {
        return decodePoiIndexRecHistory(b, false);
    }

    private PoiIndexRec decodePoiIndexRecHistory(byte[] b, boolean stripBuildingBoundary) {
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
            timeline.add(readHistoryEntry(bb, stripBuildingBoundary));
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

    private HistoryEntry readHistoryEntry(ByteBuffer bb, boolean stripBuildingBoundary) {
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
            if (stripBuildingBoundary && "building".equals(type)) {
                bb.position(bb.position() + length);
            } else {
                byte[] data = new byte[length];
                bb.get(data);
                geometry = new EncodedGeometry(format, data);
            }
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
