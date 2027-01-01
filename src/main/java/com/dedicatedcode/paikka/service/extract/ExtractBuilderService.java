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
import com.dedicatedcode.paikka.flatbuffers.BoundaryVersion;
import com.dedicatedcode.paikka.flatbuffers.HierarchyItem;
import com.dedicatedcode.paikka.flatbuffers.POI;
import com.dedicatedcode.paikka.flatbuffers.POIList;
import com.dedicatedcode.paikka.flatbuffers.PoiVersion;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.PaikkaMetadata;
import com.dedicatedcode.paikka.service.S2Geometry;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractPart;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionInfo;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.geometry.S2CellId;
import com.google.common.geometry.S2CellUnion;
import com.google.common.geometry.S2Polygon;
import com.google.common.geometry.S2RegionCoverer;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.locationtech.jts.geom.Geometry;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.CompressionType;
import org.rocksdb.EnvOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.IngestExternalFileOptions;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.SstFileWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Extracts a self-contained atomic regional dataset directly from the live planet RocksDB stores
 * using S2 Hilbert-curve range seeks and RocksDB {@link SstFileWriter} ingestion, then
 * packages it as an uncompressed tar with pre-hashed fixed-size chunk metadata.
 */
@Service
@ConditionalOnProperty(name = "paikka.extracts.enabled", havingValue = "true")
@ConditionalOnExpression("'${paikka.import-mode:false}' != 'true'")
public class ExtractBuilderService {

    private static final Logger logger = LoggerFactory.getLogger(ExtractBuilderService.class);
    private static final int COVERING_MAX_LEVEL = 12;
    private static final int COVERING_MAX_CELLS = 1000;
    private static final long SST_ROTATE_RAW_BYTES = 128L * 1024L * 1024L;
    private static final int BOUNDARY_BATCH_SIZE = 1000;
    private static final int CANCEL_CHECK_INTERVAL = 512;

    private final PaikkaConfiguration config;
    private final DataStoreManager dataStoreManager;
    private final MetadataService metadataService;
    private final ExtractCacheManager cacheManager;
    private final S2Helper s2Helper;
    private final ObjectMapper objectMapper;

    public ExtractBuilderService(PaikkaConfiguration config,
                                 DataStoreManager dataStoreManager,
                                 MetadataService metadataService,
                                 ExtractCacheManager cacheManager,
                                 S2Helper s2Helper,
                                 ObjectMapper objectMapper) {
        this.config = config;
        this.dataStoreManager = dataStoreManager;
        this.metadataService = metadataService;
        this.cacheManager = cacheManager;
        this.s2Helper = s2Helper;
        this.objectMapper = objectMapper;
    }

    /**
     * Fast synchronous validation before enqueuing a build: verifies the region is atomic,
     * has valid geometry in {@code boundaries} RocksDB, and does not exceed the configured
     * covering-area cap.
     */
    public void validateRegionForBuild(RegionInfo region) {
        if (!region.atomic()) {
            throw new InvalidExtractRegionException("Region " + region.osmId() + " is an aggregate region and cannot be built directly");
        }
        double maxAreaKm2 = config.getExtractsConfiguration().getMaxCoveringAreaKm2();
        if (region.areaKm2() > maxAreaKm2) {
            throw new InvalidExtractRegionException(String.format(
                    "Region %d (%s) area %.1f km^2 exceeds maximum allowed %.1f km^2",
                    region.osmId(), region.name(), region.areaKm2(), maxAreaKm2));
        }
        dataStoreManager.withReadLock(snapshot -> {
            if (!snapshot.hasBoundariesDb() || !snapshot.hasPoiDb()) {
                throw new IllegalStateException("Required RocksDB stores are not loaded");
            }
            PaikkaMetadata sourceMeta = metadataService.getPrimaryMetadata();
            boolean historyEnabled = sourceMeta != null && Boolean.TRUE.equals(sourceMeta.historyEnabled());
            S2CellUnion covering = computeRegionCovering(snapshot, region, historyEnabled);
            enforceCoveringAreaCap(region, covering);
            return null;
        });
    }

    public ExtractManifest buildExtract(String expectedDataVersion, RegionInfo region) throws IOException {
        if (!region.atomic()) {
            throw new InvalidExtractRegionException("Region " + region.osmId() + " is an aggregate region");
        }
        long start = System.currentTimeMillis();
        Path stagingRoot = cacheManager.createStagingDir(region.osmId());
        Path datasetDir = stagingRoot.resolve("dataset");
        Path sstTempDir = stagingRoot.resolve("sst");
        Path tempTarPath = stagingRoot.resolve(region.osmId() + ".tar.tmp");

        try {
            Files.createDirectories(datasetDir);
            Files.createDirectories(sstTempDir);

            logger.info("Starting regional extract build for osmId={} ({}, level={}) at dataVersion={}",
                    region.osmId(), region.name(), region.adminLevel(), expectedDataVersion);

            BuildOutput buildOutput = dataStoreManager.withReadLock(snapshot -> {
                checkNotCancelled(expectedDataVersion);
                if (!snapshot.hasBoundariesDb() || !snapshot.hasPoiDb()) {
                    throw new IllegalStateException("Required RocksDB stores are not loaded");
                }

                PaikkaMetadata sourceMeta = metadataService.getPrimaryMetadata();
                boolean historyEnabled = sourceMeta != null && Boolean.TRUE.equals(sourceMeta.historyEnabled());

                S2CellUnion covering = computeRegionCovering(snapshot, region, historyEnabled);
                enforceCoveringAreaCap(region, covering);

                Set<Long> referencedBoundaries = new HashSet<>();
                referencedBoundaries.add(region.osmId());
                if (region.parentOsmId() != null && region.parentOsmId() > 0L) {
                    referencedBoundaries.add(region.parentOsmId());
                }

                long poiShardsCopied = extractShardsByCovering(
                        snapshot,
                        true,
                        covering,
                        expectedDataVersion,
                        datasetDir.resolve(DataStoreManager.POI_SHARDS_DIR),
                        sstTempDir.resolve("poi"),
                        referencedBoundaries
                );

                long buildingShardsCopied = 0;
                if (snapshot.hasBuildingsDb()) {
                    buildingShardsCopied = extractShardsByCovering(
                            snapshot,
                            false,
                            covering,
                            expectedDataVersion,
                            datasetDir.resolve(DataStoreManager.BUILDINGS_SHARDS_DIR),
                            sstTempDir.resolve("buildings"),
                            null
                    );
                }

                long boundariesCopied = extractBoundariesByIds(
                        snapshot,
                        referencedBoundaries,
                        expectedDataVersion,
                        datasetDir.resolve(DataStoreManager.BOUNDARIES_DIR),
                        sstTempDir.resolve("boundaries")
                );

                List<Long> coveringCellIds = new ArrayList<>(covering.size());
                for (S2CellId cell : covering) {
                    coveringCellIds.add(cell.id());
                }

                PaikkaMetadata regionalMetadata = new PaikkaMetadata(
                        sourceMeta != null && sourceMeta.importTimestamp() != null
                                ? sourceMeta.importTimestamp() : Instant.now().toString(),
                        expectedDataVersion,
                        List.of("extract:" + region.osmId()),
                        sourceMeta != null && sourceMeta.gridLevel() != null
                                ? sourceMeta.gridLevel() : S2Helper.GRID_LEVEL,
                        sourceMeta != null && sourceMeta.paikkaVersion() != null
                                ? sourceMeta.paikkaVersion() : "unknown",
                        sourceMeta != null && sourceMeta.geometryFormat() != null
                                ? sourceMeta.geometryFormat() : GeometryCodec.FORMAT_NAME,
                        historyEnabled,
                        sourceMeta != null && sourceMeta.historySchemaVersion() != null
                                ? sourceMeta.historySchemaVersion() : 0,
                        region.osmId(),
                        region.adminLevel(),
                        region.countryCode(),
                        region.name(),
                        region.bounds(),
                        coveringCellIds
                );
                objectMapper.writerWithDefaultPrettyPrinter()
                        .writeValue(datasetDir.resolve(DataStoreManager.METADATA_FILE_NAME).toFile(), regionalMetadata);

                return new BuildOutput(historyEnabled, poiShardsCopied, buildingShardsCopied, boundariesCopied);
            });

            checkNotCancelled(expectedDataVersion);

            int chunkSizeBytes = config.getExtractsConfiguration().getChunkSizeMb() * 1024 * 1024;
            TarPackageResult tarResult = packageDirectoryToTar(
                    datasetDir, tempTarPath, expectedDataVersion, region.osmId(), chunkSizeBytes);

            checkNotCancelled(expectedDataVersion);

            ExtractManifest manifest = new ExtractManifest(
                    expectedDataVersion,
                    region.osmId(),
                    region.name(),
                    region.adminLevel(),
                    region.countryCode(),
                    false,
                    tarResult.totalBytes(),
                    tarResult.totalSha256(),
                    chunkSizeBytes,
                    buildOutput.historyEnabled(),
                    Instant.now().toString(),
                    region.bounds(),
                    tarResult.parts(),
                    null
            );

            ExtractManifest committed = cacheManager.commitExtract(expectedDataVersion, region.osmId(), tempTarPath, manifest);
            logger.info("Finished extract {}/{} ({}) in {} ms (poiShards={}, buildingShards={}, boundaries={}, size={} bytes, parts={})",
                    expectedDataVersion, region.osmId(), region.name(), System.currentTimeMillis() - start,
                    buildOutput.poiShardsCopied(), buildOutput.buildingShardsCopied(),
                    buildOutput.boundariesCopied(), tarResult.totalBytes(), tarResult.parts().size());
            return committed;
        } finally {
            ExtractCacheManager.deleteRecursively(stagingRoot);
        }
    }

    S2CellUnion computeRegionCovering(DataStoreManager.StoreSnapshot snapshot,
                                      RegionInfo region,
                                      boolean includeHistory) throws RocksDBException {
        List<S2Polygon> polygons = new ArrayList<>();
        try (ReadOptions readOptions = new ReadOptions().setFillCache(false)) {
            byte[] data = lookupBoundary(snapshot, region.osmId(), readOptions);
            if (data != null) {
                Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
                addBoundaryPolygons(boundary.geometry(), polygons);
                if (includeHistory) {
                    BoundaryVersion reusable = new BoundaryVersion();
                    for (int i = 0; i < boundary.historyLength(); i++) {
                        boundary.history(reusable, i);
                        addBoundaryPolygons(reusable.geometry(), polygons);
                    }
                }
            }
        }

        if (polygons.isEmpty()) {
            throw new InvalidExtractRegionException(
                    "Boundary geometry is missing or invalid for region " + region.osmId() + " (" + region.name() + ")");
        }

        S2RegionCoverer coverer = S2RegionCoverer.builder()
                .setMinLevel(0)
                .setMaxLevel(COVERING_MAX_LEVEL)
                .setMaxCells(COVERING_MAX_CELLS)
                .build();

        ArrayList<S2CellId> expanded = new ArrayList<>();
        for (S2Polygon polygon : polygons) {
            ArrayList<S2CellId> partCells = new ArrayList<>();
            coverer.getCovering(polygon, partCells);
            expandCellsWithBuffer(partCells, expanded);
        }

        S2CellUnion union = new S2CellUnion();
        union.initFromCellIds(expanded);
        if (union.size() == 0) {
            throw new InvalidExtractRegionException(
                    "Computed empty S2 covering for region " + region.osmId() + " (" + region.name() + ")");
        }
        return union;
    }

    private void enforceCoveringAreaCap(RegionInfo region, S2CellUnion covering) {
        double maxAreaKm2 = config.getExtractsConfiguration().getMaxCoveringAreaKm2();
        double coveringAreaKm2 = covering.exactArea()
                * RegionCatalogBuilder.EARTH_RADIUS_KM
                * RegionCatalogBuilder.EARTH_RADIUS_KM;
        if (coveringAreaKm2 > maxAreaKm2) {
            throw new InvalidExtractRegionException(String.format(
                    "Region %d (%s) S2 covering area %.1f km^2 exceeds maximum allowed %.1f km^2",
                    region.osmId(), region.name(), coveringAreaKm2, maxAreaKm2));
        }
    }

    private void expandCellsWithBuffer(List<S2CellId> baseCells, List<S2CellId> target) {
        List<S2CellId> neighbors = new ArrayList<>();
        for (S2CellId cell : baseCells) {
            target.add(cell);
            neighbors.clear();
            cell.getAllNeighbors(COVERING_MAX_LEVEL, neighbors);
            target.addAll(neighbors);
        }
    }

    private void addBoundaryPolygons(com.dedicatedcode.paikka.flatbuffers.Geometry fbGeom, List<S2Polygon> out) {
        if (fbGeom == null || fbGeom.dataLength() == 0) {
            return;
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
        Geometry jts = GeometryCodec.decode((byte) fbGeom.format(), bytes);
        if (jts != null && !jts.isEmpty()) {
            out.addAll(S2Geometry.toS2Polygons(jts));
        }
    }

    private byte[] lookupBoundary(DataStoreManager.StoreSnapshot snapshot, long osmId, ReadOptions readOptions)
            throws RocksDBException {
        byte[] key = s2Helper.longToByteArray(osmId);
        for (DataStoreManager.DatasetHandle dataset : snapshot.datasets()) {
            if (dataset.boundariesDb() == null) {
                continue;
            }
            byte[] data = dataset.boundariesDb().get(readOptions, key);
            if (data != null) {
                return data;
            }
        }
        return null;
    }

    private long extractShardsByCovering(DataStoreManager.StoreSnapshot snapshot,
                                         boolean poiMode,
                                         S2CellUnion covering,
                                         String expectedDataVersion,
                                         Path targetDbDir,
                                         Path sstDir,
                                         Set<Long> referencedBoundaries) throws RocksDBException, IOException {
        List<RocksDB> sourceDbs = new ArrayList<>();
        for (DataStoreManager.DatasetHandle dataset : snapshot.datasets()) {
            RocksDB db = poiMode ? dataset.poiDb() : dataset.buildingsDb();
            if (db != null) {
                sourceDbs.add(db);
            }
        }

        long copied = 0;
        byte[] lastKey = null;
        try (SortedSstIngestor ingestor = new SortedSstIngestor(sstDir);
             ReadOptions readOptions = new ReadOptions().setFillCache(false)) {
            if (sourceDbs.size() == 1) {
                RocksDB db = sourceDbs.getFirst();
                try (RocksIterator iterator = db.newIterator(readOptions)) {
                    for (S2CellId cell : covering) {
                        checkNotCancelled(expectedDataVersion);
                        long minId = cell.rangeMin().id();
                        long maxId = cell.rangeMax().id();
                        iterator.seek(s2Helper.longToByteArray(minId));
                        while (iterator.isValid()) {
                            byte[] key = iterator.key();
                            long shardId = s2Helper.byteArrayToLong(key);
                            if (Long.compareUnsigned(shardId, maxId) > 0) {
                                break;
                            }
                            if (lastKey == null || Arrays.compareUnsigned(lastKey, key) < 0) {
                                byte[] value = iterator.value();
                                ingestor.put(key, value);
                                lastKey = key;
                                if (referencedBoundaries != null) {
                                    collectBoundaryIdsFromPoiList(value, referencedBoundaries);
                                }
                                copied++;
                                if ((copied & (CANCEL_CHECK_INTERVAL - 1)) == 0) {
                                    checkNotCancelled(expectedDataVersion);
                                }
                            }
                            iterator.next();
                        }
                    }
                }
            } else if (sourceDbs.size() > 1) {
                for (S2CellId cell : covering) {
                    checkNotCancelled(expectedDataVersion);
                    long minId = cell.rangeMin().id();
                    long maxId = cell.rangeMax().id();
                    TreeMap<byte[], byte[]> merged = new TreeMap<>(Arrays::compareUnsigned);
                    for (RocksDB db : sourceDbs) {
                        try (RocksIterator iterator = db.newIterator(readOptions)) {
                            iterator.seek(s2Helper.longToByteArray(minId));
                            while (iterator.isValid()) {
                                byte[] key = iterator.key();
                                long shardId = s2Helper.byteArrayToLong(key);
                                if (Long.compareUnsigned(shardId, maxId) > 0) {
                                    break;
                                }
                                merged.putIfAbsent(key, iterator.value());
                                iterator.next();
                            }
                        }
                    }
                    for (Map.Entry<byte[], byte[]> entry : merged.entrySet()) {
                        byte[] key = entry.getKey();
                        if (lastKey == null || Arrays.compareUnsigned(lastKey, key) < 0) {
                            ingestor.put(key, entry.getValue());
                            lastKey = key;
                            if (referencedBoundaries != null) {
                                collectBoundaryIdsFromPoiList(entry.getValue(), referencedBoundaries);
                            }
                            copied++;
                        }
                    }
                }
            }
            ingestor.finishAndIngest(targetDbDir);
        }
        return copied;
    }

    private void collectBoundaryIdsFromPoiList(byte[] poiListBytes, Set<Long> referencedBoundaries) {
        if (poiListBytes == null || poiListBytes.length == 0) {
            return;
        }
        POIList poiList = POIList.getRootAsPOIList(ByteBuffer.wrap(poiListBytes));
        POI reusablePoi = new POI();
        HierarchyItem reusableItem = new HierarchyItem();
        PoiVersion reusableVersion = new PoiVersion();

        int count = poiList.poisLength();
        for (int i = 0; i < count; i++) {
            POI poi = poiList.pois(reusablePoi, i);
            if (poi == null) {
                continue;
            }
            int hierarchyLen = poi.hierarchyLength();
            for (int j = 0; j < hierarchyLen; j++) {
                HierarchyItem item = poi.hierarchy(reusableItem, j);
                if (item != null && item.osmId() != 0L) {
                    referencedBoundaries.add(item.osmId());
                }
            }
            int historyLen = poi.historyLength();
            for (int h = 0; h < historyLen; h++) {
                PoiVersion version = poi.history(reusableVersion, h);
                if (version == null) {
                    continue;
                }
                int vHierarchyLen = version.hierarchyLength();
                for (int j = 0; j < vHierarchyLen; j++) {
                    HierarchyItem item = version.hierarchy(reusableItem, j);
                    if (item != null && item.osmId() != 0L) {
                        referencedBoundaries.add(item.osmId());
                    }
                }
            }
        }
    }

    private long extractBoundariesByIds(DataStoreManager.StoreSnapshot snapshot,
                                        Set<Long> boundaryIds,
                                        String expectedDataVersion,
                                        Path targetDbDir,
                                        Path sstDir) throws RocksDBException, IOException {
        List<Long> sortedIds = new ArrayList<>(boundaryIds);
        sortedIds.sort(Long::compareUnsigned);

        List<RocksDB> boundaryDbs = new ArrayList<>();
        for (DataStoreManager.DatasetHandle dataset : snapshot.datasets()) {
            if (dataset.boundariesDb() != null) {
                boundaryDbs.add(dataset.boundariesDb());
            }
        }

        long copied = 0;
        try (SortedSstIngestor ingestor = new SortedSstIngestor(sstDir);
             ReadOptions readOptions = new ReadOptions().setFillCache(false)) {
            for (int offset = 0; offset < sortedIds.size(); offset += BOUNDARY_BATCH_SIZE) {
                checkNotCancelled(expectedDataVersion);
                int end = Math.min(offset + BOUNDARY_BATCH_SIZE, sortedIds.size());
                List<byte[]> keys = new ArrayList<>(end - offset);
                for (int i = offset; i < end; i++) {
                    keys.add(s2Helper.longToByteArray(sortedIds.get(i)));
                }

                byte[][] resolved = new byte[keys.size()][];
                for (RocksDB db : boundaryDbs) {
                    List<byte[]> values = db.multiGetAsList(readOptions, keys);
                    for (int i = 0; i < values.size(); i++) {
                        if (resolved[i] == null && values.get(i) != null) {
                            resolved[i] = values.get(i);
                        }
                    }
                }

                for (int i = 0; i < keys.size(); i++) {
                    if (resolved[i] != null) {
                        ingestor.put(keys.get(i), resolved[i]);
                        copied++;
                    }
                }
            }
            ingestor.finishAndIngest(targetDbDir);
        }
        return copied;
    }

    private TarPackageResult packageDirectoryToTar(Path sourceDir,
                                                   Path outputTar,
                                                   String dataVersion,
                                                   long osmId,
                                                   int chunkSizeBytes) throws IOException {
        List<Path> filesToPack;
        try (Stream<Path> walk = Files.walk(sourceDir)) {
            filesToPack = walk
                    .filter(Files::isRegularFile)
                    .filter(p -> !shouldSkipRocksDbFile(p))
                    .sorted(Comparator.comparing(p -> sourceDir.relativize(p).toString()))
                    .toList();
        }

        try (ChunkedHashingOutputStream hashingOut = new ChunkedHashingOutputStream(
                new BufferedOutputStream(Files.newOutputStream(outputTar), 256 * 1024),
                chunkSizeBytes,
                dataVersion,
                osmId);
             TarArchiveOutputStream tarOut = new TarArchiveOutputStream(hashingOut)) {
            tarOut.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            tarOut.setBigNumberMode(TarArchiveOutputStream.BIGNUMBER_POSIX);

            byte[] buffer = new byte[256 * 1024];
            for (Path file : filesToPack) {
                checkNotCancelled(dataVersion);
                String entryName = sourceDir.relativize(file).toString().replace('\\', '/');
                TarArchiveEntry entry = new TarArchiveEntry(file.toFile(), entryName);
                tarOut.putArchiveEntry(entry);
                try (InputStream in = Files.newInputStream(file)) {
                    int read;
                    while ((read = in.read(buffer)) != -1) {
                        tarOut.write(buffer, 0, read);
                    }
                }
                tarOut.closeArchiveEntry();
            }
            tarOut.finish();
            tarOut.close();
            return new TarPackageResult(hashingOut.getTotalBytes(), hashingOut.getTotalSha256(), hashingOut.getParts());
        }
    }

    private static boolean shouldSkipRocksDbFile(Path file) {
        String name = file.getFileName().toString();
        return "LOCK".equals(name) || "LOG".equals(name) || name.startsWith("LOG.old.");
    }

    private void checkNotCancelled(String expectedDataVersion) {
        if (dataStoreManager.isReloadRequested() || Thread.currentThread().isInterrupted()) {
            throw new ExtractCancelledException("Extract cancelled due to database reload or shutdown");
        }
        String liveVersion = metadataService.getDataVersion();
        if (!"unknown".equals(liveVersion) && !liveVersion.equals(expectedDataVersion)) {
            throw new ExtractCancelledException("Extract cancelled because dataVersion changed from "
                    + expectedDataVersion + " to " + liveVersion);
        }
    }

    private record BuildOutput(boolean historyEnabled, long poiShardsCopied, long buildingShardsCopied, long boundariesCopied) {
    }

    private record TarPackageResult(long totalBytes, String totalSha256, List<ExtractPart> parts) {
    }

    public static class ExtractCancelledException extends RuntimeException {
        public ExtractCancelledException(String message) {
            super(message);
        }
    }

    public static class InvalidExtractRegionException extends RuntimeException {
        public InvalidExtractRegionException(String message) {
            super(message);
        }
    }

    /**
     * Streams already-sorted key/value pairs into one or more ZSTD-compressed RocksDB SST files
     * and ingests them directly into a fresh RocksDB directory with zero write amplification.
     */
    private static final class SortedSstIngestor implements AutoCloseable {

        private final Path sstDir;
        private final EnvOptions envOptions;
        private final BloomFilter filterPolicy;
        private final Options options;
        private final List<String> sstFiles = new ArrayList<>();

        private SstFileWriter writer;
        private Path currentSstPath;
        private long entriesInCurrentSst = 0;
        private long rawBytesInCurrentSst = 0;
        private int fileCounter = 0;

        private SortedSstIngestor(Path sstDir) throws IOException {
            this.sstDir = sstDir;
            Files.createDirectories(sstDir);
            this.envOptions = new EnvOptions();
            this.filterPolicy = new BloomFilter(10, false);
            BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                    .setBlockSize(64L * 1024L)
                    .setEnableIndexCompression(true)
                    .setFilterPolicy(filterPolicy);
            this.options = new Options()
                    .setCreateIfMissing(true)
                    .setTableFormatConfig(tableConfig)
                    .setCompressionType(CompressionType.ZSTD_COMPRESSION)
                    .setMaxOpenFiles(-1);
        }

        private void put(byte[] key, byte[] value) throws RocksDBException {
            if (writer == null) {
                openNextSst();
            }
            writer.put(key, value);
            entriesInCurrentSst++;
            rawBytesInCurrentSst += key.length + value.length;
            if (rawBytesInCurrentSst >= SST_ROTATE_RAW_BYTES) {
                finishCurrentSst();
            }
        }

        private void openNextSst() throws RocksDBException {
            currentSstPath = sstDir.resolve(String.format("%06d.sst", fileCounter++));
            writer = new SstFileWriter(envOptions, options);
            writer.open(currentSstPath.toString());
            entriesInCurrentSst = 0;
            rawBytesInCurrentSst = 0;
        }

        private void finishCurrentSst() throws RocksDBException {
            if (writer == null) {
                return;
            }
            try {
                if (entriesInCurrentSst > 0) {
                    writer.finish();
                    sstFiles.add(currentSstPath.toString());
                }
            } finally {
                writer.close();
                writer = null;
                currentSstPath = null;
                entriesInCurrentSst = 0;
                rawBytesInCurrentSst = 0;
            }
        }

        private void finishAndIngest(Path targetDbDir) throws RocksDBException, IOException {
            finishCurrentSst();
            Files.createDirectories(targetDbDir);
            try (RocksDB targetDb = RocksDB.open(options, targetDbDir.toString())) {
                if (!sstFiles.isEmpty()) {
                    try (IngestExternalFileOptions ingestOpts = new IngestExternalFileOptions().setMoveFiles(true)) {
                        targetDb.ingestExternalFile(sstFiles, ingestOpts);
                    }
                }
                try (FlushOptions flushOpts = new FlushOptions().setWaitForFlush(true)) {
                    targetDb.flush(flushOpts);
                }
            }
        }

        @Override
        public void close() {
            if (writer != null) {
                try {
                    writer.close();
                } catch (Exception ignored) {
                }
                writer = null;
            }
            options.close();
            filterPolicy.close();
            envOptions.close();
        }
    }

    /**
     * OutputStream wrapper that computes both the overall SHA-256 and per-chunk SHA-256
     * digests in a single streaming pass while writing the tar archive to disk.
     */
    private static final class ChunkedHashingOutputStream extends OutputStream {

        private final OutputStream delegate;
        private final int chunkSizeBytes;
        private final String dataVersion;
        private final long osmId;
        private final MessageDigest totalDigest;
        private final MessageDigest chunkDigest;
        private final List<ExtractPart> parts = new ArrayList<>();

        private long totalBytes = 0;
        private long chunkOffset = 0;
        private int chunkBytes = 0;
        private String totalSha256;
        private boolean closed = false;

        private ChunkedHashingOutputStream(OutputStream delegate,
                                           int chunkSizeBytes,
                                           String dataVersion,
                                           long osmId) {
            this.delegate = delegate;
            this.chunkSizeBytes = chunkSizeBytes;
            this.dataVersion = dataVersion;
            this.osmId = osmId;
            this.totalDigest = newSha256();
            this.chunkDigest = newSha256();
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[]{(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (len <= 0) {
                return;
            }
            delegate.write(b, off, len);
            totalDigest.update(b, off, len);
            totalBytes += len;

            int pos = off;
            int remaining = len;
            while (remaining > 0) {
                int space = chunkSizeBytes - chunkBytes;
                int take = Math.min(space, remaining);
                chunkDigest.update(b, pos, take);
                chunkBytes += take;
                pos += take;
                remaining -= take;
                if (chunkBytes == chunkSizeBytes) {
                    finalizeCurrentChunk();
                }
            }
        }

        private void finalizeCurrentChunk() {
            int index = parts.size();
            String sha256 = HexFormat.of().formatHex(chunkDigest.digest());
            String url = String.format("/api/v1/extracts/%s/%d/parts/%d.bin", dataVersion, osmId, index);
            parts.add(new ExtractPart(index, chunkOffset, chunkBytes, sha256, url));
            chunkOffset += chunkBytes;
            chunkBytes = 0;
            chunkDigest.reset();
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try {
                delegate.flush();
                delegate.close();
            } finally {
                if (chunkBytes > 0 || parts.isEmpty()) {
                    finalizeCurrentChunk();
                }
                totalSha256 = HexFormat.of().formatHex(totalDigest.digest());
            }
        }

        private long getTotalBytes() {
            return totalBytes;
        }

        private String getTotalSha256() {
            return totalSha256;
        }

        private List<ExtractPart> getParts() {
            return List.copyOf(parts);
        }

        private static MessageDigest newSha256() {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 not available", e);
            }
        }
    }
}
