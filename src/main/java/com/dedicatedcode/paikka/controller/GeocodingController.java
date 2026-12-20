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

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.dto.POIResponse;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.ReverseGeocodingService;
import com.dedicatedcode.paikka.service.history.HistoryDateParser;
import com.dedicatedcode.paikka.service.history.HistoryMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * REST controller for reverse geocoding operations.
 */
@RestController
@RequestMapping("/api/v1")
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class GeocodingController {
    
    private static final Logger logger = LoggerFactory.getLogger(GeocodingController.class);
    
    private final ReverseGeocodingService reverseGeocodingService;
    private final PaikkaConfiguration config;
    private final MetadataService metadataService;
    
    public GeocodingController(ReverseGeocodingService reverseGeocodingService, PaikkaConfiguration config, MetadataService metadataService) {
        this.reverseGeocodingService = reverseGeocodingService;
        this.config = config;
        this.metadataService = metadataService;
    }
    
    /**
     * Reverse geocode a coordinate to find nearby POIs.
     * 
     * @param lat Latitude in degrees
     * @param lon Longitude in degrees
     * @param lang Language code for localized names (optional)
     * @param limit Maximum number of results to return (optional, defaults to configured max)
     * @return POI information with hierarchy
     */
    @GetMapping("/reverse")
    public ResponseEntity<Map<String, Object>> reverse(
            @RequestParam(required = false) Double lat,
            @RequestParam(required = false) Double lon,
            @RequestParam(defaultValue = "en") String lang,
            @RequestParam(required = false) Integer limit,
            @RequestParam(required = false) Integer unnamedBuildings,
            @RequestParam(required = false) String date,
            @RequestParam(required = false) String history) {
        
        // Determine effective limit
        int effectiveLimit = (limit != null) ? Math.min(limit, config.getQueryConfiguration().getMaxResults()) : config.getQueryConfiguration().getDefaultResults();
        int maxUnnamedBuildings = config.getQueryConfiguration().getMaxUnnamedBuildings();
        int effectiveUnnamedBuildings = (unnamedBuildings != null)
                ? Math.min(unnamedBuildings, maxUnnamedBuildings)
                : Math.min(config.getQueryConfiguration().getDefaultUnnamedBuildings(), maxUnnamedBuildings);
        effectiveUnnamedBuildings = Math.min(effectiveUnnamedBuildings, effectiveLimit);
        
        logger.debug("Reverse geocoding request: lat={}, lon={}, lang={}, limit={}, unnamedBuildings={}, date={}, history={}",
                lat, lon, lang, effectiveLimit, effectiveUnnamedBuildings, date, history);

        if (lat == null || lon == null) {
            Map<String, Object> error = new HashMap<>();
            if (lat == null && lon == null) {
                error.put("error", "Missing required parameters: lat, lon");
            } else if (lat == null) {
                error.put("error", "Missing required parameter: lat");
            } else {
                error.put("error", "Missing required parameter: lon");
            }
            return ResponseEntity.badRequest().body(error);
        }

        // Validate coordinates
        if (lat < -90 || lat > 90) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", "Invalid latitude. Must be between -90 and 90.");
            return ResponseEntity.badRequest().body(error);
        }
        
        if (lon < -180 || lon > 180) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", "Invalid longitude. Must be between -180 and 180.");
            return ResponseEntity.badRequest().body(error);
        }
        
        // Validate limit parameter
        if (limit != null && limit <= 0) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", "Invalid limit. Must be a positive integer.");
            return ResponseEntity.badRequest().body(error);
        }

        // Validate unnamedBuildings parameter
        if (unnamedBuildings != null && unnamedBuildings < 0) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", "Invalid unnamedBuildings. Must be a non-negative integer.");
            return ResponseEntity.badRequest().body(error);
        }

        Long epochSeconds;
        HistoryMode historyMode;
        try {
            epochSeconds = HistoryDateParser.parseEpochSeconds(date);
            historyMode = history != null
                    ? HistoryMode.parse(history)
                    : config.getQueryConfiguration().getHistoryDefaultMode();
        } catch (IllegalArgumentException e) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(error);
        }

        if ((epochSeconds != null || historyMode != HistoryMode.NONE)
                && !config.getQueryConfiguration().isHistoryEnabled()) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", "Historical queries are disabled on this instance.");
            return ResponseEntity.badRequest().body(error);
        }
        if (epochSeconds != null && !metadataService.isHistoryAvailable()) {
            Map<String, Object> error = new HashMap<>();
            error.put("error", "This dataset does not contain historical data.");
            return ResponseEntity.badRequest().body(error);
        }

        List<POIResponse> results = reverseGeocodingService.findNearbyPOIs(
                lat, lon, lang, effectiveLimit, epochSeconds, historyMode, effectiveUnnamedBuildings);
        
        Map<String, Object> response = new HashMap<>();
        response.put("results", results);
        response.put("count", results.size());
        Map<String, Object> query = new HashMap<>();
        query.put("lat", lat);
        query.put("lon", lon);
        query.put("lang", lang);
        query.put("limit", effectiveLimit);
        query.put("unnamedBuildings", effectiveUnnamedBuildings);
        if (epochSeconds != null) {
            query.put("date", HistoryDateParser.formatEpochSeconds(epochSeconds));
        }
        if (historyMode != HistoryMode.NONE) {
            query.put("history", historyMode.name().toLowerCase(java.util.Locale.ROOT));
        }
        response.put("query", query);
        Map<String, Object> metadata = metadataService.getMetadata();
        response.put("metadata", metadata);
        response.put("dataSources", Map.of("OpenStreetMap", "https://openstreetmap.org/copyright"));

        return ResponseEntity.ok()
            .header("X-Result-Count", String.valueOf(results.size()))
            .header("Cache-Control", epochSeconds == null ? "max-age=86400" : "max-age=3600")
            .body(response);
    }
    
    /**
     * Health check endpoint.
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> response = new HashMap<>();
        response.put("status", "ok");
        response.put("service", "paikka");
        response.put("metadata", metadataService.getMetadata());
        return ResponseEntity.ok()
            .header("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate, max-age=0") // No caching
            .body(response);
    }
}
