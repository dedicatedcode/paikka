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

package com.dedicatedcode.paikka.controller;

import com.dedicatedcode.paikka.dto.GeoJsonGeometry;
import com.dedicatedcode.paikka.exception.POINotFoundException;
import com.dedicatedcode.paikka.service.BoundaryService;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.history.HistoryDateParser;
import com.dedicatedcode.paikka.service.history.HistoryMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Map;

/**
 * REST controller for geometry operations.
 */
@RestController
@RequestMapping("/api/v1")
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class GeometryController {
    
    private static final Logger logger = LoggerFactory.getLogger(GeometryController.class);
    
    private final BoundaryService boundaryService;
    private final MetadataService metadataService;
    private final com.dedicatedcode.paikka.config.PaikkaConfiguration config;
    
    public GeometryController(BoundaryService boundaryService, MetadataService metadataService,
                              com.dedicatedcode.paikka.config.PaikkaConfiguration config) {
        this.boundaryService = boundaryService;
        this.metadataService = metadataService;
        this.config = config;
    }

    /**
     * Redirects to the current versioned geometry endpoint.
     * This endpoint can be cached for a short duration.
     *
     * @param osmId OSM relation ID
     * @return Redirect to the versioned geometry
     */
    @GetMapping("/geometry/latest/{osmId}")
    public ResponseEntity<Void> getLatestGeometry(@PathVariable long osmId,
                                                  @RequestParam(required = false) String date,
                                                  @RequestParam(required = false) String history) {
        String currentDataVersion = metadataService.getDataVersion();
        String redirectUrl = String.format("/api/v1/geometry/%s/%d", currentDataVersion, osmId);
        List<String> params = new ArrayList<>();
        if (date != null && !date.isBlank()) {
            params.add("date=" + java.net.URLEncoder.encode(date, java.nio.charset.StandardCharsets.UTF_8));
        }
        if (history != null && !history.isBlank()) {
            params.add("history=" + java.net.URLEncoder.encode(history, java.nio.charset.StandardCharsets.UTF_8));
        }
        if (!params.isEmpty()) {
            redirectUrl += "?" + String.join("&", params);
        }
        logger.debug("Redirecting /geometry/latest/{} to {}", osmId, redirectUrl);
        return ResponseEntity.status(HttpStatus.FOUND)
                .location(URI.create(redirectUrl))
                .header("Cache-Control", "public, max-age=86400")
                .build();
    }
    
    /**
     * Get boundary geometry by OSM ID for a specific data version.
     * 
     * @param dataVersion The data version identifier (for cache busting)
     * @param osmId OSM relation ID
     * @param date Optional date snapshot
     * @param history Optional history mode (none, summary, full)
     * @return Boundary geometry in GeoJSON format, or a history wrapper
     */
    @GetMapping("/geometry/{dataVersion}/{osmId}")
    public ResponseEntity<?> getGeometry(@PathVariable String dataVersion,
                                         @PathVariable long osmId,
                                         @RequestParam(required = false) String date,
                                         @RequestParam(required = false) String history) {
        logger.debug("Geometry request for OSM ID: {} (version: {}, date: {}, history: {})",
                osmId, dataVersion, date, history);

        String currentDataVersion = metadataService.getDataVersion();
        if (!"unknown".equals(currentDataVersion) && !currentDataVersion.equals(dataVersion)) {
            logger.warn("Requested geometry for old data version {}. Current version is {}. Returning 410 Gone.", dataVersion, currentDataVersion);
            return ResponseEntity.status(HttpStatus.GONE).build();
        }

        Long epoch;
        HistoryMode historyMode;
        try {
            epoch = HistoryDateParser.parseEpochSeconds(date);
            historyMode = HistoryMode.parse(history);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().build();
        }
        if (epoch != null || historyMode != HistoryMode.NONE) {
            if (!config.getQueryConfiguration().isHistoryEnabled()) {
                return ResponseEntity.badRequest().build();
            }
            if (!metadataService.isHistoryAvailable()) {
                return ResponseEntity.badRequest().build();
            }
        }

        try {
            if (historyMode == HistoryMode.FULL) {
                BoundaryService.BoundaryVersionInfo current = boundaryService.getBoundaryVersion(osmId, epoch);
                List<BoundaryService.BoundaryVersionInfo> allVersions = boundaryService.getBoundaryHistory(osmId);
                if (current == null && epoch == null && !allVersions.isEmpty()) {
                    current = allVersions.getLast();
                }
                if (current == null) {
                    throw new POINotFoundException("No boundary version active for OSM ID: " + osmId);
                }
                Map<String, Object> response = new HashMap<>();
                response.put("current", current.geometry());
                response.put("valid_from", HistoryDateParser.formatNullableEpochSeconds(current.validFrom()));
                response.put("valid_to", HistoryDateParser.formatNullableEpochSeconds(current.validTo()));
                response.put("version", current.version());
                response.put("name", current.name());
                response.put("code", current.code());
                List<Map<String, Object>> versions = new ArrayList<>();
                for (BoundaryService.BoundaryVersionInfo info : allVersions) {
                    Map<String, Object> item = new HashMap<>();
                    item.put("valid_from", HistoryDateParser.formatNullableEpochSeconds(info.validFrom()));
                    item.put("valid_to", HistoryDateParser.formatNullableEpochSeconds(info.validTo()));
                    item.put("version", info.version());
                    item.put("level", info.level());
                    item.put("name", info.name());
                    item.put("code", info.code());
                    item.put("geometry", info.geometry());
                    versions.add(item);
                }
                response.put("history", versions);
                return ResponseEntity.ok()
                        .header("X-Result-Count", "1")
                        .header("Cache-Control", "public, max-age=3600")
                        .body(response);
            }

            GeoJsonGeometry geometry = boundaryService.getBoundaryGeometry(osmId, epoch);
            return ResponseEntity.ok()
                .header("X-Result-Count", "1")
                .header("Cache-Control", epoch == null
                        ? "public, max-age=31536000, immutable"
                        : "public, max-age=3600")
                .body(geometry);
        } catch (POINotFoundException e) {
            throw e;
        } catch (Exception e) {
            logger.error("Error retrieving geometry for OSM ID {} (version {}): {}", osmId, dataVersion, e.getMessage());
            throw new RuntimeException("Internal error retrieving geometry", e);
        }
    }
}
