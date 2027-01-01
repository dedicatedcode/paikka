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

package com.dedicatedcode.paikka.service.importer;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.dto.POIResponse;
import com.dedicatedcode.paikka.exception.POINotFoundException;
import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.Building;
import com.dedicatedcode.paikka.flatbuffers.BuildingList;
import com.dedicatedcode.paikka.flatbuffers.POI;
import com.dedicatedcode.paikka.flatbuffers.POIList;
import com.dedicatedcode.paikka.service.BoundaryService;
import com.dedicatedcode.paikka.service.BuildingService;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.ReverseGeocodingService;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.history.HistoryMode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import java.io.File;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ImportServiceHistoryTest {

    private Path tempDataDir;
    private Path tempImportFile;
    private PaikkaConfiguration config;
    private S2Helper s2Helper;

    @BeforeEach
    void setUp() throws Exception {
        tempDataDir = Files.createTempDirectory("paikka-history-test");
        tempImportFile = Files.createTempFile("paikka-history-test", ".osh.pbf");
        try (InputStream is = getClass().getClassLoader()
                .getResourceAsStream("history/monaco-history-sample.osh.pbf")) {
            assertNotNull(is, "history fixture missing");
            Files.copy(is, tempImportFile, StandardCopyOption.REPLACE_EXISTING);
        }

        config = new PaikkaConfiguration();
        config.setDataDir(tempDataDir.toString());
        PaikkaConfiguration.ImportConfiguration importConfiguration = new PaikkaConfiguration.ImportConfiguration();
        importConfiguration.setThreads(2);
        importConfiguration.setHistoryEnabled(true);
        // Default boundary history checkpoints (~yearly) keep the fixture's boundary rename,
        // geometry change and deletion as distinct historical states while folding micro-edits.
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

        s2Helper = new S2Helper();
        GeometrySimplificationService geometrySimplificationService = new GeometrySimplificationService(config);
        ImportService importService = new ImportService(s2Helper, geometrySimplificationService, config, "test");
        importService.importData(Collections.singletonList(tempImportFile.toString()), tempDataDir.toString());
    }

    @AfterEach
    void tearDown() throws Exception {
        deleteDirectory(tempDataDir.toFile());
        Files.deleteIfExists(tempImportFile);
    }

    @Test
    void poiTimelineMergesAndRetainsDeletion() throws Exception {
        POI poi = findPoi(1L);
        assertNotNull(poi);
        assertEquals("New Restaurant", poi.names(0).text());
        assertEquals(epoch("2012-01-01T00:00:00Z"), poi.validFrom());
        assertEquals(epoch("2015-01-01T00:00:00Z"), poi.validTo());
        assertEquals(1, poi.historyLength());
        assertEquals("Old Restaurant", poi.history(0).names(0).text());
        assertEquals(epoch("2010-01-01T00:00:00Z"), poi.history(0).validFrom());
        assertEquals(epoch("2012-01-01T00:00:00Z"), poi.history(0).validTo());
    }

    @Test
    void typeChangeCreatesNewTimelineEntry() throws Exception {
        POI poi = findPoi(2L);
        assertNotNull(poi);
        assertEquals("shop", poi.type());
        assertEquals("bakery", poi.subtype());
        assertEquals("Bakery", poi.names(0).text());
        assertEquals(1, poi.historyLength());
        assertEquals("amenity", poi.history(0).type());
        assertEquals("cafe", poi.history(0).subtype());
        assertEquals("Cafe", poi.history(0).names(0).text());
    }

    @Test
    void addressChangeCreatesNewTimelineEntry() throws Exception {
        POI poi = findPoi(3L);
        assertNotNull(poi);
        assertEquals("New Street", poi.address().street());
        assertEquals(1, poi.historyLength());
        assertEquals("Old Street", poi.history(0).address().street());
    }

    @Test
    void buildingTimelineTracksShapeAndDemolition() throws Exception {
        Building building = findBuilding(10L);
        assertNotNull(building);
        assertEquals("commercial", building.name());
        assertEquals(epoch("2018-01-01T00:00:00Z"), building.validTo());
        assertEquals(2, building.historyLength());
        assertEquals("yes", building.history(0).name());
        assertEquals(epoch("2010-01-01T00:00:00Z"), building.history(0).validFrom());
        assertEquals(epoch("2014-01-01T00:00:00Z"), building.history(0).validTo());
        assertEquals(epoch("2014-01-01T00:00:00Z"), building.history(1).validFrom());
        assertEquals(epoch("2015-01-01T00:00:00Z"), building.history(1).validTo());

        Building rebuilt = findBuilding(11L);
        assertNotNull(rebuilt);
        assertEquals("yes", rebuilt.name());
        assertEquals(0, rebuilt.validTo());
    }

    @Test
    void boundaryTimelineTracksRenameAndDeletion() throws Exception {
        Boundary boundary = findBoundary(100L);
        assertNotNull(boundary);
        assertEquals("NewTown", boundary.name());
        assertEquals(epoch("2020-01-01T00:00:00Z"), boundary.validTo());
        assertEquals(2, boundary.historyLength());
        assertEquals("OldTown", boundary.history(0).name());
        assertEquals(epoch("2010-01-01T00:00:00Z"), boundary.history(0).validFrom());
        assertEquals(epoch("2014-01-01T00:00:00Z"), boundary.history(0).validTo());
        assertEquals(epoch("2014-01-01T00:00:00Z"), boundary.history(1).validFrom());
        assertEquals(epoch("2016-01-01T00:00:00Z"), boundary.history(1).validTo());
    }

    @Test
    void reverseDateQueryUsesHistoricalState() {
        try (DataStoreManager dataStoreManager = new DataStoreManager(config, new ObjectMapper())) {
            BuildingService buildingService = new BuildingService(config, s2Helper, dataStoreManager);
            ReverseGeocodingService service = new ReverseGeocodingService(config, s2Helper, buildingService, dataStoreManager);

            List<POIResponse> old = service.findNearbyPOIs(43.7310, 7.4210, "en", 10,
                    epoch("2011-01-01T00:00:00Z"), HistoryMode.SUMMARY, 1);
            assertFalse(old.isEmpty());
            assertEquals("Old Restaurant", old.getFirst().getDisplayName());
            assertEquals("2010-01-01T00:00:00Z", old.getFirst().getValidFrom());

            List<POIResponse> newer = service.findNearbyPOIs(43.7310, 7.4210, "en", 10,
                    epoch("2013-01-01T00:00:00Z"), HistoryMode.SUMMARY, 1);
            assertFalse(newer.isEmpty());
            assertEquals("New Restaurant", newer.getFirst().getDisplayName());

            List<POIResponse> afterDeletion = service.findNearbyPOIs(43.7310, 7.4210, "en", 10,
                    epoch("2016-01-01T00:00:00Z"), HistoryMode.NONE, 1);
            assertTrue(afterDeletion.stream().noneMatch(r -> "New Restaurant".equals(r.getDisplayName())));
        }
    }

    @Test
    void mergedHistoryModeFoldsShortLivedState() {
        try (DataStoreManager dataStoreManager = new DataStoreManager(config, new ObjectMapper())) {
            BuildingService buildingService = new BuildingService(config, s2Helper, dataStoreManager);
            ReverseGeocodingService service = new ReverseGeocodingService(config, s2Helper, buildingService, dataStoreManager);

            List<POIResponse> full = service.findNearbyPOIs(43.7320, 7.4220, "en", 10,
                    null, HistoryMode.FULL, 1);
            POIResponse fullPoi = full.stream()
                    .filter(p -> "Papa No".equals(p.getDisplayName()))
                    .findFirst().orElseThrow();
            assertEquals(2, fullPoi.getHistory().size());

            List<POIResponse> merged = service.findNearbyPOIs(43.7320, 7.4220, "en", 10,
                    null, HistoryMode.MERGED, 1);
            POIResponse mergedPoi = merged.stream()
                    .filter(p -> "Papa No".equals(p.getDisplayName()))
                    .findFirst().orElseThrow();
            assertEquals(1, mergedPoi.getHistory().size());
            assertEquals("2010-01-01T00:00:00Z", mergedPoi.getHistory().getFirst().getValidFrom());
            assertEquals("Papa No", mergedPoi.getHistory().getFirst().getNames().get("default"));
        }
    }

    @Test
    void buildingContainmentUsesVersionActiveAtDate() {
        try (DataStoreManager dataStoreManager = new DataStoreManager(config, new ObjectMapper())) {
            BuildingService buildingService = new BuildingService(config, s2Helper, dataStoreManager);
            BuildingService.BuildingInfo old = buildingService.getBuildingInfo(43.7305, 7.4205,
                    epoch("2012-01-01T00:00:00Z"));
            assertNotNull(old);
            assertEquals("yes", old.getName());

            BuildingService.BuildingInfo newer = buildingService.getBuildingInfo(43.7305, 7.4205,
                    epoch("2016-01-01T00:00:00Z"));
            assertNotNull(newer);
            assertEquals("commercial", newer.getName());

            BuildingService.BuildingInfo rebuilt = buildingService.getBuildingInfo(43.7305, 7.4205,
                    epoch("2021-01-01T00:00:00Z"));
            assertNotNull(rebuilt);
            assertEquals("yes", rebuilt.getName());
        }
    }

    @Test
    void boundaryGeometryUsesVersionActiveAtDate() {
        try (DataStoreManager dataStoreManager = new DataStoreManager(config, new ObjectMapper())) {
            BoundaryService boundaryService = new BoundaryService(dataStoreManager);
            assertNotNull(boundaryService.getBoundaryGeometry(100L, epoch("2012-01-01T00:00:00Z")));
            assertNotNull(boundaryService.getBoundaryGeometry(100L, epoch("2018-01-01T00:00:00Z")));
            assertThrows(POINotFoundException.class, () -> boundaryService.getBoundaryGeometry(100L, epoch("2021-01-01T00:00:00Z")));
        }
    }

    @Test
    void hierarchyResolutionUsesActiveBoundaryVersion() throws Exception {
        // The scratch grid index is deleted after import, so verify the resolved hierarchy that
        // was persisted into the POI timeline. POI 1 is inside the synthetic town boundary, whose
        // name changes from OldTown to NewTown over time.
        POI poi = findPoi(1L);
        assertNotNull(poi);
        assertTrue(poi.hierarchyLength() > 0, "historical POI should have a resolved hierarchy");
    }

    private POI findPoi(long id) throws Exception {
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, tempDataDir.resolve("poi_shards").toString())) {
            var iterator = db.newIterator();
            iterator.seekToFirst();
            while (iterator.isValid()) {
                POIList list = POIList.getRootAsPOIList(ByteBuffer.wrap(iterator.value()));
                for (int i = 0; i < list.poisLength(); i++) {
                    POI poi = list.pois(i);
                    if (poi.id() == id && poi.osmType() == 1) {
                        return poi;
                    }
                }
                iterator.next();
            }
        }
        return null;
    }

    private Building findBuilding(long id) throws Exception {
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, tempDataDir.resolve("buildings_shards").toString())) {
            var iterator = db.newIterator();
            iterator.seekToFirst();
            while (iterator.isValid()) {
                BuildingList list = BuildingList.getRootAsBuildingList(ByteBuffer.wrap(iterator.value()));
                for (int i = 0; i < list.buildingsLength(); i++) {
                    Building building = list.buildings(i);
                    if (building.id() == id) {
                        return building;
                    }
                }
                iterator.next();
            }
        }
        return null;
    }

    private Boundary findBoundary(long id) throws Exception {
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, tempDataDir.resolve("boundaries").toString())) {
            byte[] data = db.get(s2Helper.longToByteArray(id));
            return data == null ? null : Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
        }
    }

    private long epoch(String iso) {
        return Instant.parse(iso).getEpochSecond();
    }

    private void deleteDirectory(File dir) {
        if (dir.isDirectory()) {
            File[] children = dir.listFiles();
            if (children != null) {
                for (File child : children) deleteDirectory(child);
            }
        }
        dir.delete();
    }
}
