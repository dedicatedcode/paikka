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
import com.dedicatedcode.paikka.service.extract.CountryCatalogService;
import com.dedicatedcode.paikka.service.extract.ExtractCacheManager;
import com.dedicatedcode.paikka.service.extract.ExtractJobManager;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CountryInfo;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CountrySummary;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractCatalog;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractPart;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractStatusResponse;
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
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Public REST API for discovering, triggering, and downloading chunked country extracts.
 * Designed to sit cleanly behind Cloudflare Free Tier caching (immutable 64 MB chunks).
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
    private final CountryCatalogService catalogService;
    private final ExtractCacheManager cacheManager;
    private final ExtractJobManager jobManager;

    public ExtractController(PaikkaConfiguration config,
                             MetadataService metadataService,
                             CountryCatalogService catalogService,
                             ExtractCacheManager cacheManager,
                             ExtractJobManager jobManager) {
        this.config = config;
        this.metadataService = metadataService;
        this.catalogService = catalogService;
        this.cacheManager = cacheManager;
        this.jobManager = jobManager;
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ExtractCatalog> listCountries() {
        String dataVersion = metadataService.getDataVersion();
        int chunkSizeBytes = config.getExtractsConfiguration().getChunkSizeMb() * 1024 * 1024;
        List<CountrySummary> summaries = catalogService.listCountries().stream()
                .map(c -> new CountrySummary(c.code(), c.name(), c.bounds()))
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

    @GetMapping(value = "/{dataVersion}/{code}/manifest.json", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> getManifest(@PathVariable String dataVersion,
                                         @PathVariable String code) {
        ResponseEntity<?> versionError = checkVersion(dataVersion);
        if (versionError != null) {
            return versionError;
        }

        Optional<CountryInfo> countryOpt = catalogService.findCountry(code);
        if (countryOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, "public, max-age=300")
                    .body(Map.of("error", "Unknown country code: " + code));
        }
        String normalizedCode = countryOpt.get().code();

        Optional<ExtractManifest> cached = cacheManager.getManifest(dataVersion, normalizedCode);
        if (cached.isPresent()) {
            return ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, IMMUTABLE_CACHE)
                    .eTag("\"" + cached.get().sha256() + "\"")
                    .body(cached.get());
        }

        Optional<ExtractJobManager.JobSnapshot> job = jobManager.getJobStatus(dataVersion, normalizedCode);
        if (job.isPresent()) {
            ExtractJobManager.JobSnapshot snap = job.get();
            if (snap.status() == ExtractJobManager.Status.FAILED) {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                        .body(new ExtractStatusResponse(
                                "failed", dataVersion, normalizedCode, null,
                                manifestUrl(dataVersion, normalizedCode),
                                triggerUrl(dataVersion, normalizedCode),
                                snap.error()));
            }
            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .header(HttpHeaders.RETRY_AFTER, "10")
                    .body(new ExtractStatusResponse(
                            snap.status().name().toLowerCase(Locale.ROOT),
                            dataVersion, normalizedCode, snap.queuePosition(),
                            manifestUrl(dataVersion, normalizedCode),
                            null, null));
        }

        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                .body(new ExtractStatusResponse(
                        "not_cached", dataVersion, normalizedCode, null,
                        manifestUrl(dataVersion, normalizedCode),
                        triggerUrl(dataVersion, normalizedCode),
                        null));
    }

    @PostMapping(value = "/{dataVersion}/{code}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> triggerExtract(@PathVariable String dataVersion,
                                            @PathVariable String code,
                                            HttpServletRequest request) {
        ResponseEntity<?> versionError = checkVersion(dataVersion);
        if (versionError != null) {
            return versionError;
        }

        Optional<CountryInfo> countryOpt = catalogService.findCountry(code);
        if (countryOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(Map.of("error", "Unknown country code: " + code));
        }
        CountryInfo country = countryOpt.get();
        String clientIp = resolveClientIp(request);

        ExtractJobManager.TriggerResult result = jobManager.triggerBuild(dataVersion, country, clientIp);
        return switch (result.outcome()) {
            case READY -> ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .body(result.manifest());
            case ACCEPTED -> ResponseEntity.status(HttpStatus.ACCEPTED)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .header(HttpHeaders.RETRY_AFTER, "10")
                    .body(new ExtractStatusResponse(
                            result.jobStatus().name().toLowerCase(Locale.ROOT),
                            dataVersion, country.code(), result.queuePosition(),
                            manifestUrl(dataVersion, country.code()),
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

    @GetMapping(value = "/{dataVersion}/{code}/parts/{partIndex}.bin",
            produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    public ResponseEntity<StreamingResponseBody> downloadPart(@PathVariable String dataVersion,
                                                              @PathVariable String code,
                                                              @PathVariable int partIndex) {
        String currentVersion = metadataService.getDataVersion();
        if ("unknown".equals(currentVersion)) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }
        if (!currentVersion.equals(dataVersion)) {
            return ResponseEntity.status(HttpStatus.GONE)
                    .header(HttpHeaders.CACHE_CONTROL, "public, max-age=3600")
                    .build();
        }

        Optional<CountryInfo> countryOpt = catalogService.findCountry(code);
        if (countryOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }
        String normalizedCode = countryOpt.get().code();

        Optional<ExtractManifest> manifestOpt = cacheManager.getManifest(dataVersion, normalizedCode);
        Optional<Path> archiveOpt = cacheManager.getArchivePath(dataVersion, normalizedCode);
        if (manifestOpt.isEmpty() || archiveOpt.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CACHE_CONTROL, NO_STORE)
                    .build();
        }

        ExtractManifest manifest = manifestOpt.get();
        if (partIndex < 0 || partIndex >= manifest.parts().size()) {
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
                        dataVersion, normalizedCode, partIndex, e.getMessage());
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

    private ResponseEntity<?> checkVersion(String requestedVersion) {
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

    private static String manifestUrl(String dataVersion, String code) {
        return String.format("/api/v1/extracts/%s/%s/manifest.json", dataVersion, code);
    }

    private static String triggerUrl(String dataVersion, String code) {
        return String.format("/api/v1/extracts/%s/%s", dataVersion, code);
    }
}
