package com.dedicatedcode.paikka.service.importer;

import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.BoundaryVersion;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.geometry.EncodedGeometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.google.flatbuffers.FlatBufferBuilder;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Polygon;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HierarchyCacheTest {

    private static final double LON = 7.4210;
    private static final double LAT = 43.7310;

    @Test
    void resolvesBoundaryVersionActiveAtEpoch() throws Exception {
        Path dir = Files.createTempDirectory("paikka-hierarchy-test");
        Path boundariesPath = dir.resolve("boundaries");
        Path gridPath = dir.resolve("grid_index");
        S2Helper s2 = new S2Helper();

        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB boundaries = RocksDB.open(options, boundariesPath.toString());
             RocksDB grid = RocksDB.open(options, gridPath.toString())) {
            boundaries.put(longBytes(1L), boundary(1L, "NewTown", 1_388_534_400L, 1_577_836_800L,
                    "OldTown", 1_262_304_000L, 1_388_534_400L));

            long cell = s2.getS2CellId(LON, LAT, S2Helper.GRID_LEVEL);
            grid.put(longBytes(cell), s2.longArrayToByteArray(new long[]{1L}));
        }

        try (Options options = new Options().setCreateIfMissing(false);
             RocksDB boundaries = RocksDB.openReadOnly(options, boundariesPath.toString());
             RocksDB grid = RocksDB.openReadOnly(options, gridPath.toString())) {
            HierarchyCache cache = new HierarchyCache(boundaries, grid, s2,
                    HierarchyCache.newBoundaryCache(1_000), HierarchyCache.newDecodedCache(1_000_000));

            List<HierarchyCache.SimpleHierarchyItem> old = cache.resolve(LON, LAT, 1_294_000_000L); // 2011
            assertEquals(1, old.size(), "expected the 2010-2014 version, got " + old);
            assertEquals("OldTown", old.getFirst().name());

            List<HierarchyCache.SimpleHierarchyItem> newer = cache.resolve(LON, LAT, 1_515_000_000L); // 2018
            assertEquals(1, newer.size(), "expected the 2014-2020 version, got " + newer);
            assertEquals("NewTown", newer.getFirst().name());

            List<HierarchyCache.SimpleHierarchyItem> after = cache.resolve(LON, LAT, 1_609_459_200L); // 2021
            assertTrue(after.isEmpty(), "expected no active boundary after 2020, got " + after);

            List<HierarchyCache.SimpleHierarchyItem> outside = cache.resolve(LON + 1.0, LAT + 1.0, 1_515_000_000L);
            assertTrue(outside.isEmpty(), "expected no boundary outside the polygon, got " + outside);

            List<HierarchyCache.SimpleHierarchyItem> unknown = cache.resolve(LON, LAT, 0L);
            assertEquals(1, unknown.size(), "unknown timestamp should use the earliest state, got " + unknown);
            assertEquals("OldTown", unknown.getFirst().name());
        } finally {
            deleteRecursively(dir);
        }
    }

    @Test
    void cellValidityWindowCacheInvalidatesAcrossVersionTransitions() throws Exception {
        Path dir = Files.createTempDirectory("paikka-hierarchy-window-test");
        Path boundariesPath = dir.resolve("boundaries");
        Path gridPath = dir.resolve("grid_index");
        S2Helper s2 = new S2Helper();

        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB boundaries = RocksDB.open(options, boundariesPath.toString());
             RocksDB grid = RocksDB.open(options, gridPath.toString())) {
            // Large polygon with a MIR covering the entire level-12 S2 cell so the cell fast-path activates.
            boundaries.put(longBytes(2L), boundaryWithMir(2L, "NewTown", 1_388_534_400L, 1_577_836_800L,
                    "OldTown", 1_262_304_000L, 1_388_534_400L));

            long cell = s2.getS2CellId(LON, LAT, S2Helper.GRID_LEVEL);
            grid.put(longBytes(cell), s2.longArrayToByteArray(new long[]{2L}));
        }

        try (Options options = new Options().setCreateIfMissing(false);
             RocksDB boundaries = RocksDB.openReadOnly(options, boundariesPath.toString());
             RocksDB grid = RocksDB.openReadOnly(options, gridPath.toString())) {
            HierarchyCache cache = new HierarchyCache(boundaries, grid, s2,
                    HierarchyCache.newByteWeightedBoundaryCache(4L * 1024 * 1024),
                    HierarchyCache.newDecodedCache(1_000_000));

            // Two different timestamps in the same cell and same validity window -> fast-path hit.
            assertEquals("OldTown", cache.resolve(LON, LAT, 1_270_000_000L).getFirst().name());
            assertEquals("OldTown", cache.resolve(LON + 0.0001, LAT + 0.0001, 1_300_000_000L).getFirst().name());

            // Crossing validTo into the next version in the same cell must NOT return stale OldTown.
            assertEquals("NewTown", cache.resolve(LON + 0.0002, LAT + 0.0002, 1_400_000_000L).getFirst().name());
            assertEquals("NewTown", cache.resolve(LON + 0.0003, LAT + 0.0003, 1_500_000_000L).getFirst().name());

            // Crossing deletion timestamp in the same cell must return empty.
            assertTrue(cache.resolve(LON + 0.0004, LAT + 0.0004, 1_600_000_000L).isEmpty());

            // Querying before earliest validFrom uses earliest fallback.
            assertEquals("OldTown", cache.resolve(LON, LAT, 1_000_000_000L).getFirst().name());
        } finally {
            deleteRecursively(dir);
        }
    }

    private static byte[] boundaryWithMir(long id, String latestName, long latestFrom, long latestTo,
                                          String oldName, long oldFrom, long oldTo) {
        FlatBufferBuilder fbb = new FlatBufferBuilder(1024);
        GeometryFactory factory = new GeometryFactory();
        Polygon polygon = factory.createPolygon(new Coordinate[]{
                new Coordinate(LON - 1.0, LAT - 1.0),
                new Coordinate(LON + 1.0, LAT - 1.0),
                new Coordinate(LON + 1.0, LAT + 1.0),
                new Coordinate(LON - 1.0, LAT + 1.0),
                new Coordinate(LON - 1.0, LAT - 1.0)
        });
        EncodedGeometry encoded = GeometryCodec.encode(polygon);

        int oldGeomData = Geometry.createDataVector(fbb, encoded.data());
        int oldGeom = Geometry.createGeometry(fbb, oldGeomData, encoded.format());
        int oldNameOffset = fbb.createString(oldName);
        int oldCodeOffset = fbb.createString("OT");
        BoundaryVersion.startBoundaryVersion(fbb);
        BoundaryVersion.addValidFrom(fbb, oldFrom);
        BoundaryVersion.addValidTo(fbb, oldTo);
        BoundaryVersion.addVersion(fbb, 1);
        BoundaryVersion.addLevel(fbb, 8);
        BoundaryVersion.addName(fbb, oldNameOffset);
        BoundaryVersion.addCode(fbb, oldCodeOffset);
        BoundaryVersion.addMinX(fbb, LON - 1.0);
        BoundaryVersion.addMinY(fbb, LAT - 1.0);
        BoundaryVersion.addMaxX(fbb, LON + 1.0);
        BoundaryVersion.addMaxY(fbb, LAT + 1.0);
        BoundaryVersion.addMirMinX(fbb, LON - 0.5);
        BoundaryVersion.addMirMinY(fbb, LAT - 0.5);
        BoundaryVersion.addMirMaxX(fbb, LON + 0.5);
        BoundaryVersion.addMirMaxY(fbb, LAT + 0.5);
        BoundaryVersion.addGeometry(fbb, oldGeom);
        int oldVersion = BoundaryVersion.endBoundaryVersion(fbb);
        int history = Boundary.createHistoryVector(fbb, new int[]{oldVersion});

        int geomData = Geometry.createDataVector(fbb, encoded.data());
        int geom = Geometry.createGeometry(fbb, geomData, encoded.format());
        int nameOffset = fbb.createString(latestName);
        int codeOffset = fbb.createString("NT");
        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, id);
        Boundary.addLevel(fbb, 8);
        Boundary.addName(fbb, nameOffset);
        Boundary.addCode(fbb, codeOffset);
        Boundary.addMinX(fbb, LON - 1.0);
        Boundary.addMinY(fbb, LAT - 1.0);
        Boundary.addMaxX(fbb, LON + 1.0);
        Boundary.addMaxY(fbb, LAT + 1.0);
        Boundary.addMirMinX(fbb, LON - 0.5);
        Boundary.addMirMinY(fbb, LAT - 0.5);
        Boundary.addMirMaxX(fbb, LON + 0.5);
        Boundary.addMirMaxY(fbb, LAT + 0.5);
        Boundary.addGeometry(fbb, geom);
        Boundary.addValidFrom(fbb, latestFrom);
        Boundary.addValidTo(fbb, latestTo);
        Boundary.addVersion(fbb, 2);
        Boundary.addHistory(fbb, history);
        int root = Boundary.endBoundary(fbb);
        fbb.finish(root);
        return fbb.sizedByteArray();
    }

    private static byte[] boundary(long id, String latestName, long latestFrom, long latestTo,
                                   String oldName, long oldFrom, long oldTo) {
        FlatBufferBuilder fbb = new FlatBufferBuilder(1024);
        Polygon polygon = square();
        EncodedGeometry encoded = GeometryCodec.encode(polygon);

        int oldGeomData = Geometry.createDataVector(fbb, encoded.data());
        int oldGeom = Geometry.createGeometry(fbb, oldGeomData, encoded.format());
        int oldNameOffset = fbb.createString(oldName);
        int oldCodeOffset = fbb.createString("OT");
        BoundaryVersion.startBoundaryVersion(fbb);
        BoundaryVersion.addValidFrom(fbb, oldFrom);
        BoundaryVersion.addValidTo(fbb, oldTo);
        BoundaryVersion.addVersion(fbb, 1);
        BoundaryVersion.addLevel(fbb, 8);
        BoundaryVersion.addName(fbb, oldNameOffset);
        BoundaryVersion.addCode(fbb, oldCodeOffset);
        BoundaryVersion.addMinX(fbb, polygon.getEnvelopeInternal().getMinX());
        BoundaryVersion.addMinY(fbb, polygon.getEnvelopeInternal().getMinY());
        BoundaryVersion.addMaxX(fbb, polygon.getEnvelopeInternal().getMaxX());
        BoundaryVersion.addMaxY(fbb, polygon.getEnvelopeInternal().getMaxY());
        BoundaryVersion.addGeometry(fbb, oldGeom);
        int oldVersion = BoundaryVersion.endBoundaryVersion(fbb);
        int history = Boundary.createHistoryVector(fbb, new int[]{oldVersion});

        int geomData = Geometry.createDataVector(fbb, encoded.data());
        int geom = Geometry.createGeometry(fbb, geomData, encoded.format());
        int nameOffset = fbb.createString(latestName);
        int codeOffset = fbb.createString("NT");
        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, id);
        Boundary.addLevel(fbb, 8);
        Boundary.addName(fbb, nameOffset);
        Boundary.addCode(fbb, codeOffset);
        Boundary.addMinX(fbb, polygon.getEnvelopeInternal().getMinX());
        Boundary.addMinY(fbb, polygon.getEnvelopeInternal().getMinY());
        Boundary.addMaxX(fbb, polygon.getEnvelopeInternal().getMaxX());
        Boundary.addMaxY(fbb, polygon.getEnvelopeInternal().getMaxY());
        Boundary.addGeometry(fbb, geom);
        Boundary.addValidFrom(fbb, latestFrom);
        Boundary.addValidTo(fbb, latestTo);
        Boundary.addVersion(fbb, 2);
        Boundary.addHistory(fbb, history);
        int root = Boundary.endBoundary(fbb);
        fbb.finish(root);
        return fbb.sizedByteArray();
    }

    private static Polygon square() {
        GeometryFactory factory = new GeometryFactory();
        Coordinate[] coords = new Coordinate[]{
                new Coordinate(LON - 0.01, LAT - 0.01),
                new Coordinate(LON + 0.01, LAT - 0.01),
                new Coordinate(LON + 0.01, LAT + 0.01),
                new Coordinate(LON - 0.01, LAT + 0.01),
                new Coordinate(LON - 0.01, LAT - 0.01)
        };
        return factory.createPolygon(coords);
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
