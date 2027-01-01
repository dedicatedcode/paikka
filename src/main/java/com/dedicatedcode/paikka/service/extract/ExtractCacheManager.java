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
import java.util.Locale;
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
 *       DE.tar
 *       DE.manifest.json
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
    private final Object evictionLock = new Object();

    @org.springframework.beans.factory.annotation.Autowired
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
                        if (name.endsWith(".tar") && Files.isRegularFile(file)) {
                            String code = name.substring(0, name.length() - 4).toUpperCase(Locale.ROOT);
                            Path manifest = manifestPath(version, code);
                            if (Files.isRegularFile(manifest)) {
                                long mtime = Files.getLastModifiedTime(file).toMillis() * 1_000_000L;
                                lastAccessNanos.put(new CacheKey(version, code), mtime);
                            } else {
                                Files.deleteIfExists(file);
                            }
                        }
                    }
                }
            }
        }
        evictIfNeeded(null);
    }

    public Optional<ExtractManifest> getManifest(String dataVersion, String rawCode) {
        String code = normalizeCode(rawCode);
        Path manifestFile = manifestPath(dataVersion, code);
        Path archiveFile = archivePath(dataVersion, code);
        if (!Files.isRegularFile(manifestFile) || !Files.isRegularFile(archiveFile)) {
            return Optional.empty();
        }
        try {
            ExtractManifest manifest = objectMapper.readValue(manifestFile.toFile(), ExtractManifest.class);
            touch(dataVersion, code);
            return Optional.of(manifest);
        } catch (IOException e) {
            logger.warn("Failed to read extract manifest {}: {}", manifestFile, e.getMessage());
            return Optional.empty();
        }
    }

    public Optional<Path> getArchivePath(String dataVersion, String rawCode) {
        String code = normalizeCode(rawCode);
        Path archiveFile = archivePath(dataVersion, code);
        if (!Files.isRegularFile(archiveFile)) {
            return Optional.empty();
        }
        touch(dataVersion, code);
        return Optional.of(archiveFile);
    }

    public Path createStagingDir(String rawCode) throws IOException {
        String code = normalizeCode(rawCode);
        Path staging = cacheRoot.resolve(STAGING_DIR_NAME).resolve(code + "-" + UUID.randomUUID());
        Files.createDirectories(staging);
        return staging;
    }

    public ExtractManifest commitExtract(String dataVersion,
                                         String rawCode,
                                         Path tempArchivePath,
                                         ExtractManifest manifest) throws IOException {
        String code = normalizeCode(rawCode);
        Path versionDir = versionDir(dataVersion);
        Files.createDirectories(versionDir);

        Path targetArchive = archivePath(dataVersion, code);
        Path targetManifest = manifestPath(dataVersion, code);
        Path tempManifest = versionDir.resolve(code + ".manifest.json." + UUID.randomUUID() + ".tmp");

        synchronized (evictionLock) {
            moveAtomically(tempArchivePath, targetArchive);
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(tempManifest.toFile(), manifest);
            moveAtomically(tempManifest, targetManifest);
            CacheKey key = new CacheKey(dataVersion, code);
            lastAccessNanos.put(key, System.nanoTime());
            evictIfNeeded(key);
        }
        logger.info("Committed cached extract {}/{} ({} bytes, {} parts)",
                dataVersion, code, manifest.totalBytes(), manifest.parts().size());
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
                    totalBytes -= entry.sizeBytes();
                    logger.info("Evicted cached extract {}/{} ({} bytes) to stay within {} GB limit",
                            entry.key().dataVersion(), entry.key().code(), entry.sizeBytes(), maxCacheBytes / GIGABYTE);
                } catch (IOException e) {
                    logger.warn("Failed to evict extract {}/{}: {}",
                            entry.key().dataVersion(), entry.key().code(), e.getMessage());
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
                        String code = name.substring(0, name.length() - 4).toUpperCase(Locale.ROOT);
                        CacheKey key = new CacheKey(version, code);
                        long size = Files.size(file);
                        long access = lastAccessNanos.getOrDefault(key, 0L);
                        entries.add(new DiskEntry(key, file, manifestPath(version, code), size, access));
                    }
                }
            }
        } catch (IOException e) {
            logger.warn("Failed to scan extract cache entries: {}", e.getMessage());
        }
        return entries;
    }

    private void touch(String dataVersion, String code) {
        lastAccessNanos.put(new CacheKey(dataVersion, code), System.nanoTime());
    }

    private Path versionDir(String dataVersion) {
        String safeVersion = sanitizePathSegment(dataVersion);
        return cacheRoot.resolve(safeVersion);
    }

    private Path archivePath(String dataVersion, String code) {
        return versionDir(dataVersion).resolve(code + ".tar");
    }

    private Path manifestPath(String dataVersion, String code) {
        return versionDir(dataVersion).resolve(code + ".manifest.json");
    }

    private static String normalizeCode(String rawCode) {
        return rawCode.trim().toUpperCase(Locale.ROOT);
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

    public record CacheKey(String dataVersion, String code) {
    }

    private record DiskEntry(CacheKey key, Path archiveFile, Path manifestFile, long sizeBytes, long lastAccessNanos) {
    }
}
