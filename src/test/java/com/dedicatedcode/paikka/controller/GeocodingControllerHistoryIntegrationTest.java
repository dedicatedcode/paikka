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
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.controller;

import com.dedicatedcode.paikka.IntegrationTest;
import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.importer.GeometrySimplificationService;
import com.dedicatedcode.paikka.service.importer.ImportService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Collections;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@IntegrationTest
class GeocodingControllerHistoryIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private MetadataService metadataService;

    @Value("${paikka.data-dir}")
    private Path dataDirectory;

    @BeforeEach
    void importHistoryDataset() throws Exception {
        Path fixture = Files.createTempFile("paikka-history-api", ".osh.pbf");
        try (InputStream is = getClass().getClassLoader()
                .getResourceAsStream("history/monaco-history-sample.osh.pbf")) {
            Files.copy(is, fixture, StandardCopyOption.REPLACE_EXISTING);
        }

        PaikkaConfiguration config = new PaikkaConfiguration();
        config.setDataDir(dataDirectory.toString());
        PaikkaConfiguration.ImportConfiguration importConfiguration = new PaikkaConfiguration.ImportConfiguration();
        importConfiguration.setThreads(2);
        importConfiguration.setHistoryEnabled(true);
        // Default boundary history checkpoints (~yearly) keep the fixture's boundary geometry
        // version and timeline as distinct historical states for the geometry/history APIs.
        config.setImportConfiguration(importConfiguration);
        PaikkaConfiguration.SimplificationConfiguration simplification = new PaikkaConfiguration.SimplificationConfiguration();
        simplification.setContinentTolerance(0.005);
        simplification.setCountryTolerance(0.00045);
        simplification.setStateTolerance(0.00009);
        simplification.setPoiTolerance(0.000018);
        simplification.setDefaultTolerance(0.000045);
        config.setSimplificationConfiguration(simplification);
        PaikkaConfiguration.QueryConfiguration query = new PaikkaConfiguration.QueryConfiguration();
        query.setHistoryEnabled(true);
        config.setQueryConfiguration(query);

        new ImportService(new S2Helper(), new GeometrySimplificationService(config), config, "test")
                .importData(Collections.singletonList(fixture.toString()), dataDirectory.toString());

        mockMvc.perform(post("/admin/refresh-db").header("X-Admin-Token", "test")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk());
        Files.deleteIfExists(fixture);
    }

    @Test
    void dateQueryReturnsHistoricalState() throws Exception {
        mockMvc.perform(get("/api/v1/reverse")
                        .param("lat", "43.7310")
                        .param("lon", "7.4210")
                        .param("date", "2011-01-01")
                        .param("history", "summary"))
                .andExpectAll(
                        status().isOk(),
                        jsonPath("$.results").isNotEmpty(),
                        jsonPath("$.results[0].display_name").value("Old Restaurant"),
                        jsonPath("$.results[0].valid_from").value("2010-01-01T00:00:00Z"),
                        jsonPath("$.results[0].history").isArray(),
                        jsonPath("$.query.date").value("2011-01-01T00:00:00Z"));
    }

    @Test
    void extinctPoiIsExcludedAfterDeletion() throws Exception {
        mockMvc.perform(get("/api/v1/reverse")
                        .param("lat", "43.7310")
                        .param("lon", "7.4210")
                        .param("date", "2016-01-01"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.results[?(@.display_name == 'New Restaurant')]").isEmpty());
    }

    @Test
    void invalidDateReturnsBadRequest() throws Exception {
        mockMvc.perform(get("/api/v1/reverse")
                        .param("lat", "43.7310")
                        .param("lon", "7.4210")
                        .param("date", "not-a-date"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").exists());
    }

    @Test
    void geometryDateQueryReturnsHistoricalVersion() throws Exception {
        String version = metadataService.getDataVersion();
        mockMvc.perform(get("/api/v1/geometry/" + version + "/100")
                        .param("date", "2012-01-01"))
                .andExpectAll(
                        status().isOk(),
                        jsonPath("$.type").exists(),
                        jsonPath("$.coordinates").isNotEmpty());
    }

    @Test
    void geometryHistoryReturnsTimeline() throws Exception {
        String version = metadataService.getDataVersion();
        mockMvc.perform(get("/api/v1/geometry/" + version + "/100")
                        .param("history", "full"))
                .andExpectAll(
                        status().isOk(),
                        jsonPath("$.current").exists(),
                        jsonPath("$.history").isArray(),
                        jsonPath("$.history[0].valid_from").value("2010-01-01T00:00:00Z"));
    }

    @Test
    void mergedHistoryModeIsAccepted() throws Exception {
        mockMvc.perform(get("/api/v1/reverse")
                        .param("lat", "43.7310")
                        .param("lon", "7.4210")
                        .param("history", "merged"))
                .andExpectAll(
                        status().isOk(),
                        jsonPath("$.results[0].history").isArray(),
                        jsonPath("$.results[0].valid_from").exists());
    }

    @Test
    void modernQueryDoesNotIncludeHistoryByDefault() throws Exception {
        mockMvc.perform(get("/api/v1/reverse")
                        .param("lat", "43.7310")
                        .param("lon", "7.4210"))
                .andExpectAll(
                        status().isOk(),
                        jsonPath("$.results[0].valid_from").doesNotExist(),
                        jsonPath("$.results[0].history").doesNotExist());
    }

    @Test
    void historyFullReturnsValidityTimeline() throws Exception {
        mockMvc.perform(get("/api/v1/reverse")
                        .param("lat", "43.7310")
                        .param("lon", "7.4210")
                        .param("history", "full"))
                .andExpectAll(
                        status().isOk(),
                        jsonPath("$.results[0].history").isArray(),
                        jsonPath("$.results[0].valid_from").exists());
    }
}
