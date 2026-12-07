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
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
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
 * Regression coverage for enclaves modelled as {@code type=relation role=inner} members.
 * OSM uses this for e.g. Berlin inside Brandenburg; a way-only ring builder would leave the
 * enclave filled, so the stored parent geometry must have an interior ring after import.
 */
class BoundaryEnclaveHistoryTest {

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    private Path tempDataDir;
    private Path tempImportFile;
    private S2Helper s2Helper;

    @BeforeEach
    void setUp() throws Exception {
        tempDataDir = Files.createTempDirectory("paikka-boundary-enclave-test");
        tempImportFile = Files.createTempFile("paikka-boundary-enclave-test", ".osh.pbf");
        try (InputStream is = getClass().getClassLoader()
                .getResourceAsStream("history/boundary-enclave-history.osh.pbf")) {
            assertNotNull(is, "boundary enclave history fixture missing");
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
    void innerRelationMemberIsSubtractedFromParentGeometry() throws Exception {
        org.locationtech.jts.geom.Geometry outer = boundaryGeometry(100L);
        assertNotNull(outer, "outer boundary geometry should exist");
        assertTrue(outer.isValid(), "outer boundary geometry should be valid");

        // Outer square is 10x10, inner relation is a 2x2 square: 100 - 4 = 96.
        assertTrue(outer.getArea() > 90.0 && outer.getArea() < 100.0,
                "enclave area must be subtracted, area=" + outer.getArea());
        assertTrue(outer.contains(GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 1.0))),
                "point in the outer area should be contained");
        assertFalse(outer.contains(GEOMETRY_FACTORY.createPoint(new Coordinate(5.0, 5.0))),
                "point inside the inner relation enclave must not be contained");

        org.locationtech.jts.geom.Geometry inner = boundaryGeometry(200L);
        assertNotNull(inner, "inner boundary geometry should exist");
        assertTrue(inner.isValid());
        assertTrue(inner.contains(GEOMETRY_FACTORY.createPoint(new Coordinate(5.0, 5.0))),
                "inner boundary should contain its own center");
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
