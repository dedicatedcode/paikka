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

package com.dedicatedcode.paikka.service;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.geometry.S2CellId;
import com.google.common.geometry.S2CellUnion;
import jakarta.annotation.PreDestroy;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.Cache;
import org.rocksdb.Filter;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * Central lifecycle manager for all read-only RocksDB datasets loaded by Paikka.
 * <p>
 * Supports both a single flat dataset directory ({@code <dataDir>/{poi_shards,buildings_shards,boundaries}})
 * and multi-extract directories ({@code <dataDir>/extracts/<region>/...}). All open databases share
 * one native RocksDB block cache per store type so memory stays bounded regardless of how many
 * regional extracts are loaded.
 */
@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class DataStoreManager implements AutoCloseable {

    public static final String EXTRACTS_SUBDIR = "extracts";
    public static final String METADATA_FILE_NAME = "paikka_metadata.json";
    public static final String EXTRACT_CATALOG_FILE_NAME = "extract_catalog.json";
    public static final String POI_SHARDS_DIR = "poi_shards";
    public static final String BUILDINGS_SHARDS_DIR = "buildings_shards";
    public static final String BOUNDARIES_DIR = "boundaries";

    private static final Logger logger = LoggerFactory.getLogger(DataStoreManager.class);
    private static final long MEGABYTE = 1024L * 1024L;
    private static final long BLOCK_SIZE = 64L * 1024L;

    private final PaikkaConfiguration config;
    private final ObjectMapper objectMapper;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock(true);
    private final AtomicBoolean reloadRequested = new AtomicBoolean(false);
    private final List<Runnable> reloadListeners = new CopyOnWriteArrayList<>();

    private Cache poiBlockCache;
    private Cache buildingsBlockCache;
    private Cache boundariesBlockCache;
    private Filter poiFilterPolicy;
    private Filter buildingsFilterPolicy;
    private Filter boundariesFilterPolicy;

    private volatile StoreSnapshot currentSnapshot = StoreSnapshot.empty();
    private volatile boolean closed = false;

    @Autowired
    public DataStoreManager(PaikkaConfiguration config, ObjectMapper objectMapper) {
        this.config = config;
        this.objectMapper = objectMapper;
        initializeSharedResources();
        reload();
    }

    private void initializeSharedResources() {
        RocksDB.loadLibrary();
        PaikkaConfiguration.RocksDbConfiguration rocksCfg = config.getRocksDbConfiguration();
        long poiCacheBytes = rocksCfg.getPoiBlockCacheSizeMb() * MEGABYTE;
        long buildingsCacheBytes = rocksCfg.getBuildingsBlockCacheSizeMb() * MEGABYTE;
        long boundariesCacheBytes = rocksCfg.getBoundariesBlockCacheSizeMb() * MEGABYTE;

        this.poiBlockCache = new LRUCache(poiCacheBytes);
        this.buildingsBlockCache = new LRUCache(buildingsCacheBytes);
        this.boundariesBlockCache = new LRUCache(boundariesCacheBytes);
        this.poiFilterPolicy = new BloomFilter(10, false);
        this.buildingsFilterPolicy = new BloomFilter(10, false);
        this.boundariesFilterPolicy = new BloomFilter(10, false);

        logger.info("Initialized shared RocksDB caches (poi={} MB, buildings={} MB, boundaries={} MB)",
                poiCacheBytes / MEGABYTE, buildingsCacheBytes / MEGABYTE, boundariesCacheBytes / MEGABYTE);
    }

    public void addReloadListener(Runnable listener) {
        reloadListeners.add(listener);
    }

    public boolean isReloadRequested() {
        return reloadRequested.get() || closed;
    }

    public StoreSnapshot getCurrentSnapshot() {
        return currentSnapshot;
    }

    public <T> T withReadLock(SnapshotFunction<T> action) {
        rwLock.readLock().lock();
        try {
            return action.apply(currentSnapshot);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public void reload() {
        if (closed) {
            return;
        }
        reloadRequested.set(true);
        rwLock.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            logger.info("Reloading Paikka data stores from {}", config.getDataDir());
            StoreSnapshot previous = this.currentSnapshot;
            this.currentSnapshot = StoreSnapshot.empty();
            previous.close();

            this.currentSnapshot = openAllDatasets();
            reloadRequested.set(false);
            logger.info("Loaded {} dataset(s) from {}", currentSnapshot.datasets().size(), config.getDataDir());
        } finally {
            rwLock.writeLock().unlock();
        }

        for (Runnable listener : reloadListeners) {
            try {
                listener.run();
            } catch (Exception e) {
                logger.warn("Post-reload listener failed: {}", e.getMessage(), e);
            }
        }
    }

    @PreDestroy
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        reloadRequested.set(true);
        rwLock.writeLock().lock();
        try {
            currentSnapshot.close();
            currentSnapshot = StoreSnapshot.empty();
            closeQuietly(poiFilterPolicy, "poi filter policy");
            closeQuietly(buildingsFilterPolicy, "buildings filter policy");
            closeQuietly(boundariesFilterPolicy, "boundaries filter policy");
            closeQuietly(poiBlockCache, "poi block cache");
            closeQuietly(buildingsBlockCache, "buildings block cache");
            closeQuietly(boundariesBlockCache, "boundaries block cache");
            poiFilterPolicy = null;
            buildingsFilterPolicy = null;
            boundariesFilterPolicy = null;
            poiBlockCache = null;
            buildingsBlockCache = null;
            boundariesBlockCache = null;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private StoreSnapshot openAllDatasets() {
        Path rootDir = Paths.get(config.getDataDir());
        List<DatasetHandle> handles = new ArrayList<>();

        if (containsAnyDatabase(rootDir)) {
            DatasetHandle rootHandle = openDataset("default", rootDir);
            if (rootHandle != null) {
                handles.add(rootHandle);
            }
        }

        Path extractsDir = rootDir.resolve(EXTRACTS_SUBDIR);
        if (Files.isDirectory(extractsDir)) {
            try (Stream<Path> children = Files.list(extractsDir)) {
                List<Path> dirs = children
                        .filter(Files::isDirectory)
                        .filter(p -> !p.getFileName().toString().startsWith("."))
                        .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                        .toList();
                for (Path dir : dirs) {
                    if (containsAnyDatabase(dir)) {
                        DatasetHandle handle = openDataset(dir.getFileName().toString(), dir);
                        if (handle != null) {
                            handles.add(handle);
                        }
                    }
                }
            } catch (IOException e) {
                logger.warn("Failed to scan extracts directory {}: {}", extractsDir, e.getMessage());
            }
        }

        // Prefer newest dataVersion first; tie-break with "default" first, then id
        handles.sort(Comparator
                .comparing(DatasetHandle::dataVersion, Comparator.reverseOrder())
                .thenComparing(h -> !"default".equals(h.id()))
                .thenComparing(DatasetHandle::id));

        return new StoreSnapshot(List.copyOf(handles));
    }

    private boolean containsAnyDatabase(Path dir) {
        return Files.isDirectory(dir.resolve(POI_SHARDS_DIR))
                || Files.isDirectory(dir.resolve(BUILDINGS_SHARDS_DIR))
                || Files.isDirectory(dir.resolve(BOUNDARIES_DIR));
    }

    private DatasetHandle openDataset(String id, Path dir) {
        PaikkaMetadata metadata = loadMetadata(dir);
        S2CellUnion covering = buildCovering(metadata);

        OpenedDb poi = openReadOnlyDb(dir.resolve(POI_SHARDS_DIR), poiBlockCache, poiFilterPolicy, id + "/poi_shards");
        OpenedDb buildings = openReadOnlyDb(dir.resolve(BUILDINGS_SHARDS_DIR), buildingsBlockCache, buildingsFilterPolicy, id + "/buildings_shards");
        OpenedDb boundaries = openReadOnlyDb(dir.resolve(BOUNDARIES_DIR), boundariesBlockCache, boundariesFilterPolicy, id + "/boundaries");

        if (poi == null && buildings == null && boundaries == null) {
            return null;
        }

        logger.info("Opened dataset '{}' (version={}, regionOsmId={}, poi={}, buildings={}, boundaries={}, coveringCells={})",
                id,
                metadata != null && metadata.dataVersion() != null ? metadata.dataVersion() : "unknown",
                metadata != null && metadata.regionOsmId() != null ? metadata.regionOsmId() : "all",
                poi != null,
                buildings != null,
                boundaries != null,
                covering != null ? covering.size() : "unbounded");

        return new DatasetHandle(
                id,
                dir,
                metadata,
                covering,
                poi != null ? poi.db() : null,
                poi != null ? poi.options() : null,
                buildings != null ? buildings.db() : null,
                buildings != null ? buildings.options() : null,
                boundaries != null ? boundaries.db() : null,
                boundaries != null ? boundaries.options() : null
        );
    }

    private PaikkaMetadata loadMetadata(Path dir) {
        Path metadataPath = dir.resolve(METADATA_FILE_NAME);
        if (!Files.isRegularFile(metadataPath)) {
            return null;
        }
        try (InputStream is = Files.newInputStream(metadataPath)) {
            return objectMapper.readValue(is, PaikkaMetadata.class);
        } catch (IOException e) {
            logger.warn("Failed to read metadata from {}: {}", metadataPath, e.getMessage());
            return null;
        }
    }

    private S2CellUnion buildCovering(PaikkaMetadata metadata) {
        if (metadata == null || metadata.coveringCells() == null || metadata.coveringCells().isEmpty()) {
            return null;
        }
        ArrayList<S2CellId> cells = new ArrayList<>(metadata.coveringCells().size());
        for (Long id : metadata.coveringCells()) {
            if (id != null && id != 0L) {
                cells.add(new S2CellId(id));
            }
        }
        if (cells.isEmpty()) {
            return null;
        }
        S2CellUnion union = new S2CellUnion();
        union.initFromCellIds(cells);
        return union;
    }

    private OpenedDb openReadOnlyDb(Path dbPath, Cache cache, Filter filter, String label) {
        if (!Files.isDirectory(dbPath)) {
            return null;
        }
        Options options = null;
        try {
            BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                    .setBlockCache(cache)
                    .setFilterPolicy(filter)
                    .setBlockSize(BLOCK_SIZE)
                    .setCacheIndexAndFilterBlocks(true)
                    .setPinL0FilterAndIndexBlocksInCache(true)
                    .setWholeKeyFiltering(true);
            options = new Options()
                    .setCreateIfMissing(false)
                    .setTableFormatConfig(tableConfig)
                    .setMaxOpenFiles(-1);
            RocksDB db = RocksDB.openReadOnly(options, dbPath.toString());
            return new OpenedDb(db, options);
        } catch (Exception e) {
            logger.warn("Failed to open RocksDB {} at {}: {}", label, dbPath, e.getMessage());
            closeQuietly(options, label + " options");
            return null;
        }
    }

    private static void closeQuietly(AutoCloseable closeable, String label) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            logger.warn("Error closing {}: {}", label, e.getMessage());
        }
    }

    @FunctionalInterface
    public interface SnapshotFunction<T> {
        T apply(StoreSnapshot snapshot) throws Exception;
    }

    private record OpenedDb(RocksDB db, Options options) {
    }

    public record StoreSnapshot(List<DatasetHandle> datasets) {

        public static StoreSnapshot empty() {
            return new StoreSnapshot(List.of());
        }

        public boolean hasPoiDb() {
            for (DatasetHandle dataset : datasets) {
                if (dataset.poiDb() != null) {
                    return true;
                }
            }
            return false;
        }

        public boolean hasBuildingsDb() {
            for (DatasetHandle dataset : datasets) {
                if (dataset.buildingsDb() != null) {
                    return true;
                }
            }
            return false;
        }

        public boolean hasBoundariesDb() {
            for (DatasetHandle dataset : datasets) {
                if (dataset.boundariesDb() != null) {
                    return true;
                }
            }
            return false;
        }

        public boolean hasMixedDataVersions() {
            String first = null;
            for (DatasetHandle dataset : datasets) {
                String version = dataset.dataVersion();
                if (first == null) {
                    first = version;
                } else if (!first.equals(version)) {
                    return true;
                }
            }
            return false;
        }

        public void close() {
            for (DatasetHandle dataset : datasets) {
                dataset.close();
            }
        }
    }

    public record DatasetHandle(
            String id,
            Path directory,
            PaikkaMetadata metadata,
            S2CellUnion covering,
            RocksDB poiDb,
            Options poiOptions,
            RocksDB buildingsDb,
            Options buildingsOptions,
            RocksDB boundariesDb,
            Options boundariesOptions
    ) {
        public String dataVersion() {
            return metadata != null && metadata.dataVersion() != null ? metadata.dataVersion() : "unknown";
        }

        public boolean mightCoverShard(long shardId) {
            return covering == null || covering.contains(new S2CellId(shardId));
        }

        public void close() {
            closeQuietly(poiDb, id + "/poi_shards");
            closeQuietly(poiOptions, id + "/poi_shards options");
            closeQuietly(buildingsDb, id + "/buildings_shards");
            closeQuietly(buildingsOptions, id + "/buildings_shards options");
            closeQuietly(boundariesDb, id + "/boundaries");
            closeQuietly(boundariesOptions, id + "/boundaries options");
        }
    }
}
