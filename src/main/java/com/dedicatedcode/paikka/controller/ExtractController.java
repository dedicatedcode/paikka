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

package com.dedicatedcode.paikka.controller;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.extract.ExtractBuilderService;
import com.dedicatedcode.paikka.service.extract.ExtractCacheManager;
import com.dedicatedcode.paikka.service.extract.ExtractJobManager;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CachedExtractList;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CachedExtractSummary;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractCatalog;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractPart;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractStatusResponse;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionInfo;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionSummary;
import com.dedicatedcode.paikka.service.extract.RegionCatalogService;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Public REST API for discovering, listing cached, triggering, and downloading chunked
 * OSM-ID-keyed regional extracts. Designed to sit cleanly behind Cloudflare Free Tier
 * caching (immutable 64 MB chunks and immutable aggregate manifests).
 */
@RestController
@RequestMapping("/api/v1/extracts")
@ConditionalOnProperty(name = "paikka.extracts.enabled", havingValue = "true")
@ConditionalOnExpression("'${paikka.import-mode:false}' != 'true'")
public class ExtractController {

    private static final Logger logger = LoggerFactory.getLogger(ExtractController.class);
    private static final String IMMUTABLE_CACHE = "public, max-age=31536000, immutable";
    private static final String NO_STORE = "no-store";
    private static final int STREAM_BUFFER_BYTES = 64 * 1024;

    private final PaikkaConfiguration config;
    private final MetadataService metadataService;
    private final RegionCatalogService catalogService;
    private final ExtractCacheManager cacheManager;
    private final ExtractJobManager jobManager;
    private final ExtractBuilderService builderService;

    public ExtractController(PaikkaConfiguration config,
                             MetadataService metadataService,
                             RegionCatalogService catalogService,
                             ExtractCacheManager cacheManager,
                             ExtractJobManager jobManager,
                             ExtractBuilderService builderService) {
        this.config = config;
        this.metadataService = metadataService;
        this.catalogService = catalogService;
        this.cacheManager = cacheManager;
        this.jobManager = jobManager;
        this.builderService = builderService;
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> listRegions() {
        ResponseEntity<?> unavailable = checkCatalogAndVersionLoaded();
        if (unavailable != null) {
            return unavailable;
        }
        String dataVersion = metadataService.getDataVersion();
        int chunkSizeBytes = config.getExtractsConfiguration().getChunkSizeMb() * 1024 * 1024;
        List<RegionSummary> summaries = catalogService.listRegions().stream()
                .map(RegionInfo::toSummary)
                .toList();
        ExtractCatalog catalog = new ExtractCatalog(
                dataVersion,
                metadataService.isHistoryAvailable(),
                chunkSizeBytes,
                summaries
        );
        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "public, max-age=3600")
                .body(catalog);
    }

    @GetMapping(value = "/cached", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> listCachedExtractsCurrentVersion() {
        ResponseEntity<?> unavailable = checkCatalogAndVersionLoaded();
        if (unavailable != null) {
            return unavailable;
        }
        return buildCachedListResponse(metadataService.getDataVersion());
    }

    @GetMapping(value = "/{dataVersion}/cached", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> listCachedExtracts(@PathVariable String dataVersion) {
        ResponseEntity<?> versionError = checkVersionAndCatalog(dataVersion);
        if (versionError != null) {
            return versionError;
        }
        return buildCachedListResponse(dataVersion);
    }

    private ResponseEntity<CachedExtractList> buildCachedListResponse(String dataVersion) {
        List<CachedExtractSummary> summaries = cacheManager.listCachedManifests(dataVersion).stream()
                .map(m -> {
                    Optional<RegionInfo> info = catalogService.findRegion(m.osmId());
                    Long parentOsmId = info.map(RegionInfo::parentOsmId).orElse(null);
                    long totalBytes = m.totalBytes() != null ? m.totalBytes() : 0L;
                    int partCount = m.parts() != null ? m.parts().size() : 0;
                    return new CachedExtractSummary(
                            m.osmId(),
                            m.regionName(),
                            m.adminLevel(),
                            m.countryCode(),
                            parentOsmId,
                            totalBytes,
                            partCount,
                            m.historyEnabled(),
                            m.createdAt(),
                            m.bounds(),
                            manifestUrl(dataVersion, m.osmId())
                    );
                })
                .toList();
        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                .body(new CachedExtractList(dataVersion, summaries));
    }

    @GetMapping(value = "/{dataVersion}/{regionId}/manifest.json", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> getManifest(@PathVariable String dataVersion,
                                         @PathVariable String regionId) {
        ResponseEntity<?> versionError = checkVersionAndCatalog(dataVersion);
        if (versionError != null) {
            return versionError;
        }

        Optional<RegionInfo> regionOpt = catalogService.findRegion(regionId);
        if (regionOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, "public, max-age=300")
                    .body(Map.of("error", "Unknown region ID: " + regionId));
        }
        RegionInfo region = regionOpt.get();
        long osmId = region.osmId();

        if (!region.atomic()) {
            ExtractManifest aggregateManifest = catalogService.buildAggregateManifest(
                    dataVersion, region, metadataService.isHistoryAvailable());
            return ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, IMMUTABLE_CACHE)
                    .eTag("\"" + aggregateEtag(dataVersion, region) + "\"")
                    .body(aggregateManifest);
        }

        Optional<ExtractManifest> cached = cacheManager.getManifest(dataVersion, osmId);
        if (cached.isPresent()) {
            return ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, IMMUTABLE_CACHE)
                    .eTag("\"" + cached.get().sha256() + "\"")
                    .body(cached.get());
        }

        Optional<ExtractJobManager.JobSnapshot> job = jobManager.getJobStatus(dataVersion, osmId);
        if (job.isPresent()) {
            ExtractJobManager.JobSnapshot snap = job.get();
            if (snap.status() == ExtractJobManager.Status.FAILED) {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                        .body(new ExtractStatusResponse(
                                "failed", dataVersion, osmId, null,
                                manifestUrl(dataVersion, osmId),
                                triggerUrl(dataVersion, osmId),
                                snap.error()));
            }
            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .header(HttpHeaders.RETRY_AFTER, "10")
                    .body(new ExtractStatusResponse(
                            snap.status().name().toLowerCase(Locale.ROOT),
                            dataVersion, osmId, snap.queuePosition(),
                            manifestUrl(dataVersion, osmId),
                            null, null));
        }

        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                .body(new ExtractStatusResponse(
                        "not_cached", dataVersion, osmId, null,
                        manifestUrl(dataVersion, osmId),
                        triggerUrl(dataVersion, osmId),
                        null));
    }

    @PostMapping(value = "/{dataVersion}/{regionId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> triggerExtract(@PathVariable String dataVersion,
                                            @PathVariable String regionId,
                                            HttpServletRequest request) {
        ResponseEntity<?> versionError = checkVersionAndCatalog(dataVersion);
        if (versionError != null) {
            return versionError;
        }

        Optional<RegionInfo> regionOpt = catalogService.findRegion(regionId);
        if (regionOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", "Unknown region ID: " + regionId));
        }
        RegionInfo region = regionOpt.get();
        long osmId = region.osmId();

        // Aggregate regions need no build and do not consume per-IP build quota
        if (!region.atomic()) {
            ExtractManifest aggregateManifest = catalogService.buildAggregateManifest(
                    dataVersion, region, metadataService.isHistoryAvailable());
            return ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(aggregateManifest);
        }

        // Fast-path: already cached atomic extract does not need re-validation or rate-limit quota
        Optional<ExtractManifest> alreadyCached = cacheManager.getManifest(dataVersion, osmId);
        if (alreadyCached.isPresent()) {
            return ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(alreadyCached.get());
        }

        try {
            builderService.validateRegionForBuild(region);
        } catch (ExtractBuilderService.InvalidExtractRegionException e) {
            return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", e.getMessage()));
        }

        String clientIp = resolveClientIp(request);
        ExtractJobManager.TriggerResult result = jobManager.triggerBuild(dataVersion, region, clientIp);
        return switch (result.outcome()) {
            case READY -> ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(result.manifest());
            case ACCEPTED -> ResponseEntity.status(HttpStatus.ACCEPTED)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .header(HttpHeaders.RETRY_AFTER, "10")
                    .body(new ExtractStatusResponse(
                            result.jobStatus().name().toLowerCase(Locale.ROOT),
                            dataVersion, region.osmId(), result.queuePosition(),
                            manifestUrl(dataVersion, region.osmId()),
                            null, null));
            case RATE_LIMITED -> ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .header(HttpHeaders.RETRY_AFTER, "600")
                    .body(Map.of("error", "Extract build rate limit exceeded. Please retry later."));
            case QUEUE_FULL -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .header(HttpHeaders.RETRY_AFTER, "60")
                    .body(Map.of("error", "Extract build queue is currently full. Please retry later."));
        };
    }

    @GetMapping(value = "/{dataVersion}/{regionId}/parts/{partIndex}.bin",
            produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    public ResponseEntity<StreamingResponseBody> downloadPart(@PathVariable String dataVersion,
                                                              @PathVariable String regionId,
                                                              @PathVariable int partIndex) {
        String currentVersion = metadataService.getDataVersion();
        if ("unknown".equals(currentVersion) || !catalogService.isCatalogLoaded()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }
        if (!currentVersion.equals(dataVersion)) {
            return ResponseEntity.status(HttpStatus.GONE)
                    .header(HttpHeaders.CACHE_CONTROL, "public, max-age=3600")
                    .build();
        }

        Optional<RegionInfo> regionOpt = catalogService.findRegion(regionId);
        if (regionOpt.isEmpty() || !regionOpt.get().atomic()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }
        long osmId = regionOpt.get().osmId();

        Optional<ExtractManifest> manifestOpt = cacheManager.getManifest(dataVersion, osmId);
        Optional<Path> archiveOpt = cacheManager.getArchivePath(dataVersion, osmId);
        if (manifestOpt.isEmpty() || archiveOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }

        ExtractManifest manifest = manifestOpt.get();
        if (manifest.parts() == null || partIndex < 0 || partIndex >= manifest.parts().size()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }

        ExtractPart part = manifest.parts().get(partIndex);
        Path archivePath = archiveOpt.get();

        StreamingResponseBody body = outputStream -> {
            try (FileChannel channel = FileChannel.open(archivePath, StandardOpenOption.READ)) {
                ByteBuffer buf = ByteBuffer.allocate(STREAM_BUFFER_BYTES);
                long position = part.offset();
                long remaining = part.sizeBytes();
                while (remaining > 0) {
                    buf.clear();
                    if (remaining < buf.capacity()) {
                        buf.limit((int) remaining);
                    }
                    int read = channel.read(buf, position);
                    if (read <= 0) {
                        break;
                    }
                    outputStream.write(buf.array(), 0, read);
                    position += read;
                    remaining -= read;
                }
                outputStream.flush();
            } catch (Exception e) {
                logger.debug("Streaming extract part {}/{}/{} interrupted: {}",
                        dataVersion, osmId, partIndex, e.getMessage());
                throw e;
            }
        };

        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, IMMUTABLE_CACHE)
                .header(HttpHeaders.CONTENT_LENGTH, String.valueOf(part.sizeBytes()))
                .eTag("\"" + part.sha256() + "\"")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(body);
    }

    private ResponseEntity<?> checkCatalogAndVersionLoaded() {
        String currentVersion = metadataService.getDataVersion();
        if ("unknown".equals(currentVersion)) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", "Dataset metadata not loaded yet"));
        }
        if (!catalogService.isCatalogLoaded()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", "Extract catalog not loaded (extract_catalog.json missing)"));
        }
        return null;
    }

    private ResponseEntity<?> checkVersionAndCatalog(String requestedVersion) {
        String currentVersion = metadataService.getDataVersion();
        if ("unknown".equals(currentVersion)) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", "Dataset metadata not loaded yet"));
        }
        if (!currentVersion.equals(requestedVersion)) {
            return ResponseEntity.status(HttpStatus.GONE)
                    .header(HttpHeaders.CACHE_CONTROL, "public, max-age=3600")
                    .body(Map.of(
                            "error", "Extract data version is no longer available",
                            "requestedVersion", requestedVersion,
                            "currentVersion", currentVersion));
        }
        if (!catalogService.isCatalogLoaded()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", "Extract catalog not loaded (extract_catalog.json missing)"));
        }
        return null;
    }

    private String resolveClientIp(HttpServletRequest request) {
        if (config.getExtractsConfiguration().isTrustCloudflareIp()) {
            String cfIp = request.getHeader("CF-Connecting-IP");
            if (cfIp != null && !cfIp.isBlank()) {
                return cfIp.trim();
            }
        }
        return request.getRemoteAddr();
    }

    private static String aggregateEtag(String dataVersion, RegionInfo region) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update((dataVersion + ":" + region.osmId() + ":" + region.childOsmIds()).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private static String manifestUrl(String dataVersion, long osmId) {
        return String.format("/api/v1/extracts/%s/%d/manifest.json", dataVersion, osmId);
    }

    private static String triggerUrl(String dataVersion, long osmId) {
        return String.format("/api/v1/extracts/%s/%d", dataVersion, osmId);
    }
}
