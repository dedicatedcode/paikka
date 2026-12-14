/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or
 *  modify it under the terms of the GNU Affero General Public License
 *  as published by the Free Software Foundation, either version 3 of
 *  the License, or (at your option) any later version.
 */

package com.dedicatedcode.paikka.service.importer;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression coverage for incremental historical boundary geometry.
 *
 * <p>The fixture is a square boundary made of four ways that share corner nodes. Node 3 moves
 * in 2012 and one member way is edited in 2014. Because the move does not create a way version,
 * a naive incremental rebuild resolves the edited way with the new node coordinate while its
 * neighbours keep the old one. The ring then fails to close and the boundary is stored as
 * fragments. The geometry must be assembled with endpoints resolved at the state timestamp.</p>
 */
class BoundaryGeometryHistoryTest {

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    private Path tempDataDir;
    private Path tempImportFile;
    private S2Helper s2Helper;

    @BeforeEach
    void setUp() throws Exception {
        tempDataDir = Files.createTempDirectory("paikka-boundary-geometry-test");
        tempImportFile = Files.createTempFile("paikka-boundary-geometry-test", ".osh.pbf");
        try (InputStream is = getClass().getClassLoader()
                .getResourceAsStream("history/boundary-shared-node-history.osh.pbf")) {
            assertNotNull(is, "boundary geometry history fixture missing");
            Files.copy(is, tempImportFile, StandardCopyOption.REPLACE_EXISTING);
        }

        PaikkaConfiguration config = new PaikkaConfiguration();
        config.setDataDir(tempDataDir.toString());
        PaikkaConfiguration.ImportConfiguration importConfiguration = new PaikkaConfiguration.ImportConfiguration();
        importConfiguration.setThreads(4);
        importConfiguration.setHistoryEnabled(true);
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
    void latestGeometryReflectsNodeMoveThatSpanAcrossWayEdit() throws Exception {
        org.locationtech.jts.geom.Geometry geometry = boundaryGeometry(100L);
        assertNotNull(geometry, "boundary geometry should be present");
        assertTrue(geometry.isValid(), "boundary geometry should be valid");

        // The moved node (1.2, 1.2) must be part of the final ring, not the stale (1.0, 1.0).
        assertEquals(1.2, geometry.getEnvelopeInternal().getMaxX(), 0.01,
                "geometry must include the moved node's longitude");
        assertEquals(1.2, geometry.getEnvelopeInternal().getMaxY(), 0.01,
                "geometry must include the moved node's latitude");

        // The closed ring spans roughly 0.79 square degrees after the inner ring is subtracted
        // from the ~1.15 outer ring. A fragmented or stale square is 1.0.
        assertTrue(geometry.getArea() > 0.70 && geometry.getArea() < 0.90,
                "ring should close over all four ways and subtract the inner ring, area=" + geometry.getArea());

        Point inside = GEOMETRY_FACTORY.createPoint(new Coordinate(0.1, 0.1));
        assertTrue(geometry.contains(inside), "boundary should contain a point in its interior");
    }

    @Test
    void innerRingIsSubtractedAsHole() throws Exception {
        org.locationtech.jts.geom.Geometry geometry = boundaryGeometry(100L);
        assertNotNull(geometry);
        assertTrue(geometry.isValid());

        Point inHole = GEOMETRY_FACTORY.createPoint(new Coordinate(0.5, 0.5));
        assertFalse(geometry.contains(inHole), "inner ring must be a hole, not filled");
        assertTrue(geometry.getArea() < 0.85, "hole area must be subtracted, area=" + geometry.getArea());
    }

    @Test
    void foldedEditWithinCheckpointWindowKeepsLiveBoundaryOpen() throws Exception {
        Path foldedDataDir = Files.createTempDirectory("paikka-boundary-folded-test");
        try {
            PaikkaConfiguration cfg = new PaikkaConfiguration();
            cfg.setDataDir(foldedDataDir.toString());
            PaikkaConfiguration.ImportConfiguration importCfg = new PaikkaConfiguration.ImportConfiguration();
            importCfg.setThreads(2);
            importCfg.setHistoryEnabled(true);
            // 10-year checkpoint interval forces the 2014 way edit inside the fold window of 2010.
            importCfg.setBoundaryHistoryCheckpointIntervalSeconds(10L * 365 * 86_400);
            cfg.setImportConfiguration(importCfg);
            PaikkaConfiguration.SimplificationConfiguration simp = new PaikkaConfiguration.SimplificationConfiguration();
            simp.setContinentTolerance(0.005);
            simp.setCountryTolerance(0.00045);
            simp.setStateTolerance(0.00009);
            simp.setPoiTolerance(0.000018);
            simp.setDefaultTolerance(0.000045);
            cfg.setSimplificationConfiguration(simp);

            new ImportService(s2Helper, new GeometrySimplificationService(cfg), cfg, "test")
                    .importData(Collections.singletonList(tempImportFile.toString()), foldedDataDir.toString());

            try (Options options = new Options();
                 RocksDB db = RocksDB.open(options, foldedDataDir.resolve("boundaries").toString())) {
                byte[] data = db.get(s2Helper.longToByteArray(100L));
                assertNotNull(data);
                Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
                assertEquals(0L, boundary.validTo(), "live boundary must keep validTo == 0 after folded edit");
                assertEquals(0, boundary.historyLength(), "edits within checkpoint window should fold into one state");

                Geometry geom = boundary.geometry();
                byte[] encoded = new byte[geom.dataLength()];
                for (int i = 0; i < encoded.length; i++) encoded[i] = (byte) geom.data(i);
                org.locationtech.jts.geom.Geometry jts = GeometryCodec.decode((byte) geom.format(), encoded);
                assertNotNull(jts);
                assertTrue(jts.isValid());
                assertEquals(1.2, jts.getEnvelopeInternal().getMaxX(), 0.01,
                        "live geometry must still reflect the latest moved node/way");
            }
        } finally {
            deleteDirectory(foldedDataDir.toFile());
        }
    }

    @Test
    void antimeridianUnwrappedBoundaryProducesValidGridCovering() {
        // Mirrors Russia (r60189) / USA (r148838): one part sits near +180 and an antimeridian-
        // crossing part is unwrapped past -180, making envelope width > 360 deg.
        Polygon eastPart = GEOMETRY_FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(175.0, 60.0),
                new Coordinate(180.0, 60.0),
                new Coordinate(180.0, 65.0),
                new Coordinate(175.0, 65.0),
                new Coordinate(175.0, 60.0)
        });
        Polygon unwrappedCrossingPart = GEOMETRY_FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(-182.0, 60.0),
                new Coordinate(-178.0, 60.0),
                new Coordinate(-178.0, 65.0),
                new Coordinate(-182.0, 65.0),
                new Coordinate(-182.0, 60.0)
        });
        org.locationtech.jts.geom.MultiPolygon russiaLike = GEOMETRY_FACTORY.createMultiPolygon(
                new Polygon[]{eastPart, unwrappedCrossingPart});
        assertTrue(russiaLike.getEnvelopeInternal().getWidth() > 360.0);

        PaikkaConfiguration cfg = new PaikkaConfiguration();
        ImportService service = new ImportService(s2Helper, new GeometrySimplificationService(cfg), cfg, "test");
        ImportStatistics stats = new ImportStatistics();

        var covering = service.boundaryGridCovering(russiaLike, 60189L, stats);
        assertNotNull(covering, "antimeridian-unwrapped boundary must still produce an S2 covering");
        assertFalse(covering.isEmpty());
        assertEquals(0, stats.getErrorsTotal(), "antimeridian-unwrapped boundary must not record grid errors");

        // Fallback S2LatLngRect conversion must also produce valid rects for >360 and crossing envelopes.
        var fullWrapRect = ImportService.envelopeToS2Rect(new Envelope(-181.9888775, 180.0, 41.185, 82.058));
        assertTrue(fullWrapRect.isValid());
        assertTrue(fullWrapRect.lng().isFull());

        var crossingRect = ImportService.envelopeToS2Rect(new Envelope(177.0, 182.0, -20.0, -15.0));
        assertTrue(crossingRect.isValid());
        assertTrue(crossingRect.lng().isInverted());
    }

    @Test
    void sentinelCoordinatesAreRejected() {
        assertFalse(ImportService.isValidLatLon(214.7483647, 214.7483647));
        assertFalse(ImportService.isValidLatLon(90.001, 10.0));
        assertFalse(ImportService.isValidLatLon(10.0, -180.001));
        assertFalse(ImportService.isValidLatLon(Double.NaN, 10.0));
        assertTrue(ImportService.isValidLatLon(52.52, 13.405));
        assertTrue(ImportService.isValidLatLon(-90.0, -180.0));
        assertTrue(ImportService.isValidLatLon(90.0, 180.0));
    }

    private org.locationtech.jts.geom.Geometry boundaryGeometry(long osmId) throws Exception {
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, tempDataDir.resolve("boundaries").toString())) {
            byte[] data = db.get(s2Helper.longToByteArray(osmId));
            assertNotNull(data, "boundary " + osmId + " should exist");
            Boundary boundary = Boundary.getRootAsBoundary(ByteBuffer.wrap(data));
            Geometry geometry = boundary.geometry();
            assertNotNull(geometry, "boundary should have a geometry");
            byte[] encoded = new byte[geometry.dataLength()];
            for (int i = 0; i < encoded.length; i++) {
                encoded[i] = (byte) geometry.data(i);
            }
            return GeometryCodec.decode((byte) geometry.format(), encoded);
        }
    }

    private void deleteDirectory(java.io.File dir) {
        if (dir.isDirectory()) {
            java.io.File[] children = dir.listFiles();
            if (children != null) {
                for (java.io.File child : children) deleteDirectory(child);
            }
        }
        dir.delete();
    }
}
