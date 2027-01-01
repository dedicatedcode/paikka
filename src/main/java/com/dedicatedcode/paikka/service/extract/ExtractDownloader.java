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

import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.PaikkaMetadata;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CountrySummary;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractCatalog;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractPart;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Client for downloading, verifying, and unpacking chunked regional extracts from a
 * Paikka server into {@code <dataDir>/extracts/<REGION>/}.
 */
public class ExtractDownloader {

    private static final Logger logger = LoggerFactory.getLogger(ExtractDownloader.class);
    private static final int MAX_PART_ATTEMPTS = 3;
    private static final Duration DEFAULT_MAX_BUILD_WAIT = Duration.ofMinutes(30);
    private static final Duration DEFAULT_POLL_FALLBACK = Duration.ofSeconds(10);

    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final Duration maxBuildWait;
    private final Duration defaultPollInterval;

    public ExtractDownloader(ObjectMapper objectMapper) {
        this(objectMapper,
                HttpClient.newBuilder()
                        .followRedirects(HttpClient.Redirect.NORMAL)
                        .connectTimeout(Duration.ofSeconds(30))
                        .build(),
                DEFAULT_MAX_BUILD_WAIT,
                DEFAULT_POLL_FALLBACK);
    }

    public ExtractDownloader(ObjectMapper objectMapper,
                             HttpClient httpClient,
                             Duration maxBuildWait,
                             Duration defaultPollInterval) {
        this.objectMapper = objectMapper;
        this.httpClient = httpClient;
        this.maxBuildWait = maxBuildWait;
        this.defaultPollInterval = defaultPollInterval;
    }

    public SyncResult downloadExtracts(String sourceUrl, List<String> rawRegionCodes, Path dataDir)
            throws IOException, InterruptedException {
        return downloadExtracts(sourceUrl, rawRegionCodes, dataDir, null);
    }

    public SyncResult downloadExtracts(String sourceUrl,
                                       List<String> rawRegionCodes,
                                       Path dataDir,
                                       Runnable onRegionInstalled)
            throws IOException, InterruptedException {
        String baseUrl = normalizeBaseUrl(sourceUrl);
        Set<String> regionCodes = normalizeRegionCodes(rawRegionCodes);
        if (regionCodes.isEmpty()) {
            throw new IllegalArgumentException("At least one country code must be specified");
        }

        ExtractCatalog catalog = fetchCatalog(baseUrl);
        if (catalog.dataVersion() == null || catalog.dataVersion().isBlank() || "unknown".equals(catalog.dataVersion())) {
            throw new IOException("Upstream server does not have a valid dataVersion yet");
        }

        Set<String> availableCodes = new LinkedHashSet<>();
        if (catalog.countries() != null) {
            for (CountrySummary country : catalog.countries()) {
                if (country.code() != null) {
                    availableCodes.add(country.code().toUpperCase(Locale.ROOT));
                }
            }
        }
        for (String code : regionCodes) {
            if (!availableCodes.contains(code)) {
                throw new IllegalArgumentException("Country code '" + code + "' is not available on " + baseUrl);
            }
        }

        Path extractsRoot = dataDir.resolve(DataStoreManager.EXTRACTS_SUBDIR);
        Files.createDirectories(extractsRoot);

        List<String> downloaded = new ArrayList<>();
        List<String> skipped = new ArrayList<>();

        for (String code : regionCodes) {
            if (isAlreadyAtVersion(extractsRoot.resolve(code), catalog.dataVersion())) {
                logger.info("Extract {} is already at version {}, skipping download", code, catalog.dataVersion());
                skipped.add(code);
                continue;
            }

            logger.info("Syncing regional extract {} (version={}) from {}", code, catalog.dataVersion(), baseUrl);
            ExtractManifest manifest = fetchOrTriggerManifest(baseUrl, catalog.dataVersion(), code);
            downloadAndUnpack(baseUrl, extractsRoot, code, manifest);
            downloaded.add(code);
            if (onRegionInstalled != null) {
                onRegionInstalled.run();
            }
        }

        return new SyncResult(catalog.dataVersion(), List.copyOf(downloaded), List.copyOf(skipped));
    }

    private boolean isAlreadyAtVersion(Path regionDir, String expectedVersion) {
        Path metaFile = regionDir.resolve(DataStoreManager.METADATA_FILE_NAME);
        if (!Files.isRegularFile(metaFile)) {
            return false;
        }
        try {
            PaikkaMetadata local = objectMapper.readValue(metaFile.toFile(), PaikkaMetadata.class);
            return expectedVersion.equals(local.dataVersion());
        } catch (IOException e) {
            return false;
        }
    }

    private ExtractCatalog fetchCatalog(String baseUrl) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/api/v1/extracts"))
                .timeout(Duration.ofSeconds(60))
                .GET()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException("Failed to fetch extract catalog from " + baseUrl
                    + " (HTTP " + response.statusCode() + "): " + response.body());
        }
        return objectMapper.readValue(response.body(), ExtractCatalog.class);
    }

    private ExtractManifest fetchOrTriggerManifest(String baseUrl, String dataVersion, String code)
            throws IOException, InterruptedException {
        String manifestPath = String.format("%s/api/v1/extracts/%s/%s/manifest.json", baseUrl, dataVersion, code);
        String triggerPath = String.format("%s/api/v1/extracts/%s/%s", baseUrl, dataVersion, code);

        long deadlineNanos = System.nanoTime() + maxBuildWait.toNanos();
        boolean triggered = false;

        while (true) {
            HttpRequest getRequest = HttpRequest.newBuilder()
                    .uri(URI.create(manifestPath))
                    .timeout(Duration.ofSeconds(60))
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(getRequest, HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();

            if (status == 200) {
                return objectMapper.readValue(response.body(), ExtractManifest.class);
            }
            if (status == 410) {
                throw new IOException("Data version " + dataVersion + " is no longer available on upstream server");
            }
            if (status == 404) {
                if (triggered) {
                    throw new IOException("Extract " + code + " remained unavailable after triggering build");
                }
                logger.info("Extract {}/{} not cached upstream; requesting build...", dataVersion, code);
                HttpRequest postRequest = HttpRequest.newBuilder()
                        .uri(URI.create(triggerPath))
                        .timeout(Duration.ofSeconds(60))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build();
                HttpResponse<String> postResp = httpClient.send(postRequest, HttpResponse.BodyHandlers.ofString());
                int postStatus = postResp.statusCode();
                if (postStatus == 200) {
                    return objectMapper.readValue(postResp.body(), ExtractManifest.class);
                }
                if (postStatus == 202) {
                    triggered = true;
                    sleepBeforeRetry(postResp, deadlineNanos, code);
                    continue;
                }
                if (postStatus == 429 || postStatus == 503) {
                    logger.warn("Upstream returned HTTP {} for {}; retrying after backoff...", postStatus, code);
                    sleepBeforeRetry(postResp, deadlineNanos, code);
                    continue;
                }
                throw new IOException("Failed to trigger extract build for " + code
                        + " (HTTP " + postStatus + "): " + postResp.body());
            }
            if (status == 202) {
                triggered = true;
                sleepBeforeRetry(response, deadlineNanos, code);
                continue;
            }
            if (status == 429 || status == 503) {
                sleepBeforeRetry(response, deadlineNanos, code);
                continue;
            }
            throw new IOException("Unexpected response fetching manifest for " + code
                    + " (HTTP " + status + "): " + response.body());
        }
    }

    private void sleepBeforeRetry(HttpResponse<?> response, long deadlineNanos, String code)
            throws IOException, InterruptedException {
        if (System.nanoTime() >= deadlineNanos) {
            throw new IOException("Timed out waiting for extract " + code + " to finish building");
        }
        long waitMillis = defaultPollInterval.toMillis();
        String retryAfter = response.headers().firstValue("Retry-After").orElse(null);
        if (retryAfter != null) {
            try {
                waitMillis = Math.clamp(Long.parseLong(retryAfter.trim()) * 1000L, 100L, 60_000L);
            } catch (NumberFormatException ignored) {
            }
        }
        // Cap poll interval to defaultPollInterval when tests configure short intervals
        if (defaultPollInterval.toMillis() < waitMillis && defaultPollInterval.toMillis() < 1000L) {
            waitMillis = defaultPollInterval.toMillis();
        }
        Thread.sleep(waitMillis);
    }

    private void downloadAndUnpack(String baseUrl, Path extractsRoot, String code, ExtractManifest manifest)
            throws IOException, InterruptedException {
        String runId = UUID.randomUUID().toString();
        Path stagingDir = extractsRoot.resolve(".tmp-" + code + "-" + runId);
        Path tempChunkFile = extractsRoot.resolve(".chunk-" + code + "-" + runId + ".bin");
        Path targetDir = extractsRoot.resolve(code);

        Files.createDirectories(stagingDir);
        try {
            MessageDigest overallDigest = newSha256();
            long streamedBytes;
            try (ChunkedPartsInputStream partsStream = new ChunkedPartsInputStream(
                    baseUrl, manifest.parts(), tempChunkFile);
                 DigestInputStream digestIn = new DigestInputStream(partsStream, overallDigest);
                 TarArchiveInputStream tarIn = new TarArchiveInputStream(digestIn)) {

                unpackTarStream(tarIn, stagingDir);
                // Drain any trailing tar padding bytes so overall SHA-256 covers the full archive
                byte[] drainBuf = new byte[16 * 1024];
                while (digestIn.read(drainBuf) != -1) {
                    // draining
                }
                streamedBytes = partsStream.getTotalBytesRead();
            }

            if (streamedBytes != manifest.totalBytes()) {
                throw new IOException("Extract archive size mismatch for " + code
                        + ": expected " + manifest.totalBytes() + ", got " + streamedBytes);
            }
            String actualSha256 = HexFormat.of().formatHex(overallDigest.digest());
            if (!actualSha256.equalsIgnoreCase(manifest.sha256())) {
                throw new IOException("Extract archive SHA-256 mismatch for " + code
                        + ": expected " + manifest.sha256() + ", got " + actualSha256);
            }

            swapDirectory(stagingDir, targetDir);
            logger.info("Installed regional extract {} (version={}, {} bytes, {} parts)",
                    code, manifest.dataVersion(), manifest.totalBytes(), manifest.parts().size());
        } catch (IOException | RuntimeException e) {
            ExtractCacheManager.deleteRecursively(stagingDir);
            throw e;
        } finally {
            Files.deleteIfExists(tempChunkFile);
        }
    }

    private void unpackTarStream(TarArchiveInputStream tarIn, Path targetRoot) throws IOException {
        Path normalizedRoot = targetRoot.toAbsolutePath().normalize();
        TarArchiveEntry entry;
        byte[] buffer = new byte[64 * 1024];
        while ((entry = tarIn.getNextEntry()) != null) {
            Path resolved = normalizedRoot.resolve(entry.getName()).normalize();
            if (!resolved.startsWith(normalizedRoot)) {
                throw new IOException("Refusing to unpack tar entry outside target directory: " + entry.getName());
            }
            if (entry.isDirectory()) {
                Files.createDirectories(resolved);
            } else {
                Files.createDirectories(resolved.getParent());
                try (OutputStream out = Files.newOutputStream(resolved)) {
                    int read;
                    while ((read = tarIn.read(buffer)) != -1) {
                        out.write(buffer, 0, read);
                    }
                }
            }
        }
    }

    private void swapDirectory(Path stagingDir, Path targetDir) throws IOException {
        Path backupDir = null;
        if (Files.exists(targetDir)) {
            backupDir = targetDir.resolveSibling(".old-" + targetDir.getFileName() + "-" + UUID.randomUUID());
            moveDirectory(targetDir, backupDir);
        }
        try {
            moveDirectory(stagingDir, targetDir);
        } catch (IOException e) {
            if (backupDir != null && Files.exists(backupDir)) {
                try {
                    moveDirectory(backupDir, targetDir);
                } catch (IOException restoreError) {
                    logger.error("Failed to restore previous extract directory {}: {}", targetDir, restoreError.getMessage());
                }
            }
            throw e;
        }
        if (backupDir != null) {
            ExtractCacheManager.deleteRecursively(backupDir);
        }
    }

    private static void moveDirectory(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target);
        }
    }

    private static String normalizeBaseUrl(String sourceUrl) {
        if (sourceUrl == null || sourceUrl.isBlank()) {
            throw new IllegalArgumentException("Extract source URL must not be blank");
        }
        String trimmed = sourceUrl.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    private static Set<String> normalizeRegionCodes(List<String> rawRegionCodes) {
        Set<String> codes = new LinkedHashSet<>();
        if (rawRegionCodes == null) {
            return codes;
        }
        for (String raw : rawRegionCodes) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            for (String token : raw.split(",")) {
                String trimmed = token.trim().toUpperCase(Locale.ROOT);
                if (!trimmed.isEmpty()) {
                    codes.add(trimmed);
                }
            }
        }
        return codes;
    }

    private static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    public record SyncResult(String dataVersion, List<String> downloadedRegions, List<String> skippedRegions) {
    }

    /**
     * Streams extract parts sequentially into a tar reader while downloading and SHA-256
     * verifying each part into a single reusable temp file (bounded to 1 chunk on disk).
     */
    private final class ChunkedPartsInputStream extends InputStream {

        private final String baseUrl;
        private final List<ExtractPart> parts;
        private final Path tempChunkFile;

        private int nextPartIndex = 0;
        private InputStream currentPartStream;
        private long totalBytesRead = 0;

        private ChunkedPartsInputStream(String baseUrl, List<ExtractPart> parts, Path tempChunkFile) {
            this.baseUrl = baseUrl;
            this.parts = parts;
            this.tempChunkFile = tempChunkFile;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n == -1 ? -1 : (one[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            while (true) {
                if (currentPartStream == null) {
                    if (nextPartIndex >= parts.size()) {
                        return -1;
                    }
                    openNextVerifiedPart();
                }
                int read = currentPartStream.read(b, off, len);
                if (read != -1) {
                    totalBytesRead += read;
                    return read;
                }
                currentPartStream.close();
                currentPartStream = null;
            }
        }

        private void openNextVerifiedPart() throws IOException {
            ExtractPart part = parts.get(nextPartIndex++);
            URI partUri = part.url().startsWith("http://") || part.url().startsWith("https://")
                    ? URI.create(part.url())
                    : URI.create(baseUrl + (part.url().startsWith("/") ? part.url() : "/" + part.url()));

            IOException lastError = null;
            for (int attempt = 1; attempt <= MAX_PART_ATTEMPTS; attempt++) {
                try {
                    downloadAndVerifyPart(partUri, part);
                    currentPartStream = Files.newInputStream(tempChunkFile);
                    return;
                } catch (IOException e) {
                    lastError = e;
                    logger.warn("Attempt {}/{} failed for extract part {} ({}): {}",
                            attempt, MAX_PART_ATTEMPTS, part.index(), partUri, e.getMessage());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted downloading part " + part.index(), e);
                }
            }
            throw new IOException("Failed to download part " + part.index() + " after " + MAX_PART_ATTEMPTS + " attempts",
                    lastError);
        }

        private void downloadAndVerifyPart(URI partUri, ExtractPart part) throws IOException, InterruptedException {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(partUri)
                    .timeout(Duration.ofMinutes(5))
                    .GET()
                    .build();
            HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() != 200) {
                try (InputStream ignored = response.body()) {
                    throw new IOException("HTTP " + response.statusCode() + " downloading " + partUri);
                }
            }
            MessageDigest digest = newSha256();
            long written = 0;
            try (InputStream in = response.body();
                 OutputStream out = Files.newOutputStream(tempChunkFile)) {
                byte[] buf = new byte[64 * 1024];
                int read;
                while ((read = in.read(buf)) != -1) {
                    out.write(buf, 0, read);
                    digest.update(buf, 0, read);
                    written += read;
                }
            }
            if (written != part.sizeBytes()) {
                throw new IOException("Part " + part.index() + " size mismatch: expected "
                        + part.sizeBytes() + ", got " + written);
            }
            String actualHash = HexFormat.of().formatHex(digest.digest());
            if (!actualHash.equalsIgnoreCase(part.sha256())) {
                throw new IOException("Part " + part.index() + " SHA-256 mismatch: expected "
                        + part.sha256() + ", got " + actualHash);
            }
        }

        private long getTotalBytesRead() {
            return totalBytesRead;
        }

        @Override
        public void close() throws IOException {
            if (currentPartStream != null) {
                currentPartStream.close();
                currentPartStream = null;
            }
        }
    }
}
