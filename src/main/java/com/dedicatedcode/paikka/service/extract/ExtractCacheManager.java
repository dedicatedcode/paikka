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
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * Disk-bounded LRU cache for generated regional extract archives and manifests.
 * <p>
 * Layout:
 * <pre>
 *   <cacheDir>/
 *     .staging/                   (ephemeral build dirs, cleaned on startup)
 *     <dataVersion>/
 *       62422.tar
 *       62422.manifest.json
 * </pre>
 */
@Service
@ConditionalOnProperty(name = "paikka.extracts.enabled", havingValue = "true")
@ConditionalOnExpression("'${paikka.import-mode:false}' != 'true'")
public class ExtractCacheManager {

    private static final Logger logger = LoggerFactory.getLogger(ExtractCacheManager.class);
    private static final long GIGABYTE = 1024L * 1024L * 1024L;
    private static final String STAGING_DIR_NAME = ".staging";

    private final Path cacheRoot;
    private final long maxCacheBytes;
    private final ObjectMapper objectMapper;
    private final Map<CacheKey, Long> lastAccessNanos = new ConcurrentHashMap<>();
    private final Map<CacheKey, Long> lastAccessEpochMillis = new ConcurrentHashMap<>();
    private final Map<CacheKey, ExtractManifest> manifestIndex = new ConcurrentHashMap<>();
    private final Object evictionLock = new Object();

    @Autowired
    public ExtractCacheManager(PaikkaConfiguration config, ObjectMapper objectMapper) {
        this(Paths.get(config.getExtractsConfiguration().getCacheDir()).toAbsolutePath().normalize(),
                config.getExtractsConfiguration().getMaxCacheSizeGb() * GIGABYTE,
                objectMapper);
    }

    ExtractCacheManager(Path cacheRoot, long maxCacheBytes, ObjectMapper objectMapper) {
        this.cacheRoot = cacheRoot.toAbsolutePath().normalize();
        this.maxCacheBytes = maxCacheBytes;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void init() {
        try {
            Files.createDirectories(cacheRoot);
            deleteRecursively(cacheRoot.resolve(STAGING_DIR_NAME));
            scanExistingEntries();
        } catch (IOException e) {
            logger.warn("Failed to initialize extract cache directory {}: {}", cacheRoot, e.getMessage());
        }
    }

    private void scanExistingEntries() throws IOException {
        try (Stream<Path> versions = Files.list(cacheRoot)) {
            for (Path versionDir : versions.toList()) {
                if (!Files.isDirectory(versionDir) || versionDir.getFileName().toString().startsWith(".")) {
                    continue;
                }
                String version = versionDir.getFileName().toString();
                try (Stream<Path> files = Files.list(versionDir)) {
                    for (Path file : files.toList()) {
                        String name = file.getFileName().toString();
                        if (!name.endsWith(".tar") || !Files.isRegularFile(file)) {
                            continue;
                        }
                        Long osmId = parseOsmId(name.substring(0, name.length() - 4));
                        if (osmId == null) {
                            continue;
                        }
                        Path manifestFile = manifestPath(version, osmId);
                        if (Files.isRegularFile(manifestFile)) {
                            try {
                                ExtractManifest manifest = objectMapper.readValue(manifestFile.toFile(), ExtractManifest.class);
                                long mtimeMillis = Files.getLastModifiedTime(file).toMillis();
                                CacheKey key = new CacheKey(version, osmId);
                                lastAccessNanos.put(key, mtimeMillis * 1_000_000L);
                                lastAccessEpochMillis.put(key, mtimeMillis);
                                manifestIndex.put(key, manifest);
                            } catch (IOException e) {
                                logger.warn("Removing corrupt cached extract manifest {}: {}", manifestFile, e.getMessage());
                                Files.deleteIfExists(manifestFile);
                                Files.deleteIfExists(file);
                            }
                        } else {
                            Files.deleteIfExists(file);
                        }
                    }
                }
            }
        }
        evictIfNeeded(null);
    }

    public Optional<ExtractManifest> getManifest(String dataVersion, long osmId) {
        validateOsmId(osmId);
        Path manifestFile = manifestPath(dataVersion, osmId);
        Path archiveFile = archivePath(dataVersion, osmId);
        CacheKey key = new CacheKey(dataVersion, osmId);
        if (!Files.isRegularFile(manifestFile) || !Files.isRegularFile(archiveFile)) {
            manifestIndex.remove(key);
            lastAccessNanos.remove(key);
            lastAccessEpochMillis.remove(key);
            return Optional.empty();
        }
        ExtractManifest indexed = manifestIndex.get(key);
        if (indexed != null) {
            touch(dataVersion, osmId);
            return Optional.of(indexed);
        }
        try {
            ExtractManifest manifest = objectMapper.readValue(manifestFile.toFile(), ExtractManifest.class);
            manifestIndex.put(key, manifest);
            touch(dataVersion, osmId);
            return Optional.of(manifest);
        } catch (IOException e) {
            logger.warn("Failed to read extract manifest {}: {}", manifestFile, e.getMessage());
            return Optional.empty();
        }
    }

    public List<ExtractManifest> listCachedManifests(String dataVersion) {
        List<ExtractManifest> results = new ArrayList<>();
        for (Map.Entry<CacheKey, ExtractManifest> entry : manifestIndex.entrySet()) {
            if (!entry.getKey().dataVersion().equals(dataVersion)) {
                continue;
            }
            Path archiveFile = archivePath(dataVersion, entry.getKey().osmId());
            if (Files.isRegularFile(archiveFile)) {
                results.add(entry.getValue());
            } else {
                manifestIndex.remove(entry.getKey());
                lastAccessNanos.remove(entry.getKey());
                lastAccessEpochMillis.remove(entry.getKey());
            }
        }
        results.sort(Comparator.comparingLong(ExtractManifest::osmId));
        return List.copyOf(results);
    }

    public List<CachedEntryInfo> listAllCachedEntries() {
        List<CachedEntryInfo> results = new ArrayList<>();
        for (Map.Entry<CacheKey, ExtractManifest> entry : manifestIndex.entrySet()) {
            CacheKey key = entry.getKey();
            Path archiveFile = archivePath(key.dataVersion(), key.osmId());
            if (Files.isRegularFile(archiveFile)) {
                long lastAccess = lastAccessEpochMillis.getOrDefault(key, 0L);
                results.add(new CachedEntryInfo(key.dataVersion(), entry.getValue(), lastAccess));
            } else {
                manifestIndex.remove(key);
                lastAccessNanos.remove(key);
                lastAccessEpochMillis.remove(key);
            }
        }
        results.sort(Comparator
                .comparing(CachedEntryInfo::dataVersion, Comparator.reverseOrder())
                .thenComparing(e -> e.manifest().regionName() != null ? e.manifest().regionName() : "", String.CASE_INSENSITIVE_ORDER)
                .thenComparingLong(e -> e.manifest().osmId()));
        return List.copyOf(results);
    }

    public boolean deleteExtract(String dataVersion, long osmId) {
        validateOsmId(osmId);
        CacheKey key = new CacheKey(dataVersion, osmId);
        synchronized (evictionLock) {
            Path archive = archivePath(dataVersion, osmId);
            Path manifest = manifestPath(dataVersion, osmId);
            boolean existed = Files.exists(archive) || Files.exists(manifest) || manifestIndex.containsKey(key);
            try {
                Files.deleteIfExists(manifest);
                Files.deleteIfExists(archive);
            } catch (IOException e) {
                logger.warn("Failed to delete cached extract {}/{}: {}", dataVersion, osmId, e.getMessage());
                return false;
            }
            manifestIndex.remove(key);
            lastAccessNanos.remove(key);
            lastAccessEpochMillis.remove(key);
            if (existed) {
                logger.info("Deleted cached extract {}/{}", dataVersion, osmId);
            }
            return existed;
        }
    }

    public int purgeAll() {
        synchronized (evictionLock) {
            int removed = manifestIndex.size();
            if (Files.isDirectory(cacheRoot)) {
                try (Stream<Path> dirs = Files.list(cacheRoot)) {
                    for (Path dir : dirs.toList()) {
                        String name = dir.getFileName().toString();
                        if (!Files.isDirectory(dir) || name.startsWith(".")) {
                            continue;
                        }
                        deleteRecursively(dir);
                    }
                } catch (IOException e) {
                    logger.warn("Failed to purge extract cache directories: {}", e.getMessage());
                }
            }
            lastAccessNanos.clear();
            lastAccessEpochMillis.clear();
            manifestIndex.clear();
            logger.info("Purged all cached extracts ({} entries)", removed);
            return removed;
        }
    }

    public long getMaxCacheBytes() {
        return maxCacheBytes;
    }

    public Optional<Path> getArchivePath(String dataVersion, long osmId) {
        validateOsmId(osmId);
        Path archiveFile = archivePath(dataVersion, osmId);
        if (!Files.isRegularFile(archiveFile)) {
            CacheKey key = new CacheKey(dataVersion, osmId);
            manifestIndex.remove(key);
            lastAccessNanos.remove(key);
            return Optional.empty();
        }
        touch(dataVersion, osmId);
        return Optional.of(archiveFile);
    }

    public Path createStagingDir(long osmId) throws IOException {
        validateOsmId(osmId);
        Path staging = cacheRoot.resolve(STAGING_DIR_NAME).resolve(osmId + "-" + UUID.randomUUID());
        Files.createDirectories(staging);
        return staging;
    }

    public ExtractManifest commitExtract(String dataVersion,
                                         long osmId,
                                         Path tempArchivePath,
                                         ExtractManifest manifest) throws IOException {
        validateOsmId(osmId);
        Path versionDir = versionDir(dataVersion);
        Files.createDirectories(versionDir);

        Path targetArchive = archivePath(dataVersion, osmId);
        Path targetManifest = manifestPath(dataVersion, osmId);
        Path tempManifest = versionDir.resolve(osmId + ".manifest.json." + UUID.randomUUID() + ".tmp");

        synchronized (evictionLock) {
            moveAtomically(tempArchivePath, targetArchive);
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(tempManifest.toFile(), manifest);
            moveAtomically(tempManifest, targetManifest);
            CacheKey key = new CacheKey(dataVersion, osmId);
            lastAccessNanos.put(key, System.nanoTime());
            lastAccessEpochMillis.put(key, System.currentTimeMillis());
            manifestIndex.put(key, manifest);
            evictIfNeeded(key);
        }
        logger.info("Committed cached extract {}/{} ({} bytes, {} parts)",
                dataVersion, osmId, manifest.totalBytes(), manifest.parts() != null ? manifest.parts().size() : 0);
        return manifest;
    }

    public void purgeExceptVersion(String activeVersion) {
        synchronized (evictionLock) {
            if (!Files.isDirectory(cacheRoot)) {
                return;
            }
            try (Stream<Path> dirs = Files.list(cacheRoot)) {
                for (Path dir : dirs.toList()) {
                    String name = dir.getFileName().toString();
                    if (!Files.isDirectory(dir) || name.startsWith(".")) {
                        continue;
                    }
                    if (!name.equals(activeVersion)) {
                        logger.info("Purging stale extract cache directory for version {}", name);
                        deleteRecursively(dir);
                        lastAccessNanos.keySet().removeIf(k -> k.dataVersion().equals(name));
                        lastAccessEpochMillis.keySet().removeIf(k -> k.dataVersion().equals(name));
                        manifestIndex.keySet().removeIf(k -> k.dataVersion().equals(name));
                    }
                }
            } catch (IOException e) {
                logger.warn("Failed to purge stale extract cache directories: {}", e.getMessage());
            }
        }
    }

    public void evictIfNeeded(CacheKey pinned) {
        synchronized (evictionLock) {
            List<DiskEntry> entries = collectDiskEntries();
            long totalBytes = entries.stream().mapToLong(DiskEntry::sizeBytes).sum();
            if (totalBytes <= maxCacheBytes) {
                return;
            }
            entries.sort(Comparator.comparingLong(DiskEntry::lastAccessNanos));
            for (DiskEntry entry : entries) {
                if (totalBytes <= maxCacheBytes) {
                    break;
                }
                if (entry.key().equals(pinned)) {
                    continue;
                }
                try {
                    Files.deleteIfExists(entry.manifestFile());
                    Files.deleteIfExists(entry.archiveFile());
                    lastAccessNanos.remove(entry.key());
                    lastAccessEpochMillis.remove(entry.key());
                    manifestIndex.remove(entry.key());
                    totalBytes -= entry.sizeBytes();
                    logger.info("Evicted cached extract {}/{} ({} bytes) to stay within {} GB limit",
                            entry.key().dataVersion(), entry.key().osmId(), entry.sizeBytes(), maxCacheBytes / GIGABYTE);
                } catch (IOException e) {
                    logger.warn("Failed to evict extract {}/{}: {}",
                            entry.key().dataVersion(), entry.key().osmId(), e.getMessage());
                }
            }
        }
    }

    public long getCurrentCacheBytes() {
        return collectDiskEntries().stream().mapToLong(DiskEntry::sizeBytes).sum();
    }

    public Path getCacheRoot() {
        return cacheRoot;
    }

    public static void deleteRecursively(Path path) {
        if (path == null || !Files.exists(path)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(path)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }

    private List<DiskEntry> collectDiskEntries() {
        List<DiskEntry> entries = new ArrayList<>();
        if (!Files.isDirectory(cacheRoot)) {
            return entries;
        }
        try (Stream<Path> versions = Files.list(cacheRoot)) {
            for (Path versionDir : versions.toList()) {
                if (!Files.isDirectory(versionDir) || versionDir.getFileName().toString().startsWith(".")) {
                    continue;
                }
                String version = versionDir.getFileName().toString();
                try (Stream<Path> files = Files.list(versionDir)) {
                    for (Path file : files.toList()) {
                        String name = file.getFileName().toString();
                        if (!name.endsWith(".tar") || !Files.isRegularFile(file)) {
                            continue;
                        }
                        Long osmId = parseOsmId(name.substring(0, name.length() - 4));
                        if (osmId == null) {
                            continue;
                        }
                        CacheKey key = new CacheKey(version, osmId);
                        long size = Files.size(file);
                        long access = lastAccessNanos.getOrDefault(key, 0L);
                        entries.add(new DiskEntry(key, file, manifestPath(version, osmId), size, access));
                    }
                }
            }
        } catch (IOException e) {
            logger.warn("Failed to scan extract cache entries: {}", e.getMessage());
        }
        return entries;
    }

    private void touch(String dataVersion, long osmId) {
        CacheKey key = new CacheKey(dataVersion, osmId);
        lastAccessNanos.put(key, System.nanoTime());
        lastAccessEpochMillis.put(key, System.currentTimeMillis());
    }

    private Path versionDir(String dataVersion) {
        String safeVersion = sanitizePathSegment(dataVersion);
        return cacheRoot.resolve(safeVersion);
    }

    private Path archivePath(String dataVersion, long osmId) {
        return versionDir(dataVersion).resolve(osmId + ".tar");
    }

    private Path manifestPath(String dataVersion, long osmId) {
        return versionDir(dataVersion).resolve(osmId + ".manifest.json");
    }

    private static void validateOsmId(long osmId) {
        if (osmId <= 0L) {
            throw new IllegalArgumentException("Invalid region OSM ID: " + osmId);
        }
    }

    private static Long parseOsmId(String stem) {
        try {
            long parsed = Long.parseLong(stem);
            return parsed > 0L ? parsed : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String sanitizePathSegment(String value) {
        if (value == null || value.isBlank() || value.contains("/") || value.contains("\\") || value.contains("..")) {
            throw new IllegalArgumentException("Invalid path segment: " + value);
        }
        return value;
    }

    private static void moveAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    public record CacheKey(String dataVersion, long osmId) {
    }

    public record CachedEntryInfo(String dataVersion, ExtractManifest manifest, long lastAccessEpochMillis) {
    }

    private record DiskEntry(CacheKey key, Path archiveFile, Path manifestFile, long sizeBytes, long lastAccessNanos) {
    }
}
