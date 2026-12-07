/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or
 *  modify it under the terms of the GNU Affero General Public License
 *  as published by the Free Software Foundation, either version 3 of
 *  the License, or (at your option) any later version.
 */

package com.dedicatedcode.paikka.service.importer;

import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.geometry.EncodedGeometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.google.flatbuffers.FlatBufferBuilder;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HierarchyCacheHoleTest {

    private static final double CENTER_LON = 10.0;
    private static final double CENTER_LAT = 50.0;
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    @Test
    void holeExcludesContainedPointButOuterAreaStillResolves() throws Exception {
        Path dir = Files.createTempDirectory("paikka-hierarchy-hole-test");
        Path boundariesPath = dir.resolve("boundaries");
        Path gridPath = dir.resolve("grid_index");
        S2Helper s2 = new S2Helper();
        double outerLon = CENTER_LON + 0.010;
        double outerLat = CENTER_LAT + 0.010;

        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB boundaries = RocksDB.open(options, boundariesPath.toString());
             RocksDB grid = RocksDB.open(options, gridPath.toString())) {
            boundaries.put(longBytes(7L), boundaryWithHole(7L, "Holed"));

            long holeCell = s2.getS2CellId(CENTER_LON, CENTER_LAT, S2Helper.GRID_LEVEL);
            grid.put(longBytes(holeCell), s2.longArrayToByteArray(new long[]{7L}));
            long outerCell = s2.getS2CellId(outerLon, outerLat, S2Helper.GRID_LEVEL);
            grid.put(longBytes(outerCell), s2.longArrayToByteArray(new long[]{7L}));
        }

        try (Options options = new Options().setCreateIfMissing(false);
             RocksDB boundaries = RocksDB.openReadOnly(options, boundariesPath.toString());
             RocksDB grid = RocksDB.openReadOnly(options, gridPath.toString())) {
            HierarchyCache cache = new HierarchyCache(boundaries, grid, s2,
                    HierarchyCache.newBoundaryCache(100), HierarchyCache.newDecodedCache(1_000_000));

            List<HierarchyCache.SimpleHierarchyItem> inHole = cache.resolve(CENTER_LON, CENTER_LAT, 2_000_000_000L);
            assertTrue(inHole.isEmpty(), "point inside the hole must not resolve the boundary, got " + inHole);

            List<HierarchyCache.SimpleHierarchyItem> inShell = cache.resolve(outerLon, outerLat, 2_000_000_000L);
            assertEquals(1, inShell.size(), "point in the shell should resolve the boundary, got " + inShell);
            assertEquals("Holed", inShell.getFirst().name());
        } finally {
            deleteRecursively(dir);
        }
    }

    private static byte[] boundaryWithHole(long id, String name) {
        FlatBufferBuilder fbb = new FlatBufferBuilder(1024);

        LinearRing shell = GEOMETRY_FACTORY.createLinearRing(new Coordinate[]{
                new Coordinate(CENTER_LON - 0.02, CENTER_LAT - 0.02),
                new Coordinate(CENTER_LON + 0.02, CENTER_LAT - 0.02),
                new Coordinate(CENTER_LON + 0.02, CENTER_LAT + 0.02),
                new Coordinate(CENTER_LON - 0.02, CENTER_LAT + 0.02),
                new Coordinate(CENTER_LON - 0.02, CENTER_LAT - 0.02)
        });
        LinearRing hole = GEOMETRY_FACTORY.createLinearRing(new Coordinate[]{
                new Coordinate(CENTER_LON - 0.005, CENTER_LAT - 0.005),
                new Coordinate(CENTER_LON - 0.005, CENTER_LAT + 0.005),
                new Coordinate(CENTER_LON + 0.005, CENTER_LAT + 0.005),
                new Coordinate(CENTER_LON + 0.005, CENTER_LAT - 0.005),
                new Coordinate(CENTER_LON - 0.005, CENTER_LAT - 0.005)
        });
        Polygon polygon = GEOMETRY_FACTORY.createPolygon(shell, new LinearRing[]{hole});
        EncodedGeometry encoded = GeometryCodec.encode(polygon);

        int geomData = Geometry.createDataVector(fbb, encoded.data());
        int geom = Geometry.createGeometry(fbb, geomData, encoded.format());
        int nameOffset = fbb.createString(name);
        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, id);
        Boundary.addLevel(fbb, 8);
        Boundary.addName(fbb, nameOffset);
        Boundary.addMinX(fbb, polygon.getEnvelopeInternal().getMinX());
        Boundary.addMinY(fbb, polygon.getEnvelopeInternal().getMinY());
        Boundary.addMaxX(fbb, polygon.getEnvelopeInternal().getMaxX());
        Boundary.addMaxY(fbb, polygon.getEnvelopeInternal().getMaxY());
        Boundary.addGeometry(fbb, geom);
        Boundary.addValidFrom(fbb, 1_000_000_000L);
        Boundary.addValidTo(fbb, 0L);
        Boundary.addVersion(fbb, 1);
        int root = Boundary.endBoundary(fbb);
        fbb.finish(root);
        return fbb.sizedByteArray();
    }

    private static byte[] longBytes(long value) {
        return ByteBuffer.allocate(8).putLong(value).array();
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (var stream = Files.walk(path)) {
            stream.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                    .forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (Exception ignored) {
                        }
                    });
        }
    }
}
