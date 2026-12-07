package com.dedicatedcode.paikka.service;

import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2Polygon;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S2GeometryTest {

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    @Test
    void clockwiseExteriorRingIsNotInverted() {
        // Clockwise square. Without orientation correction S2 treats this as the sphere
        // minus the square, which makes every containment check inverted.
        Polygon polygon = GEOMETRY_FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(0, 0),
                new Coordinate(0, 1),
                new Coordinate(1, 1),
                new Coordinate(1, 0),
                new Coordinate(0, 0)
        });

        List<S2Polygon> polygons = S2Geometry.toS2Polygons(polygon);

        assertEquals(1, polygons.size());
        S2Polygon s2 = polygons.getFirst();
        assertTrue(s2.getArea() < 0.01, "expected a small polygon, got area " + s2.getArea());
        assertTrue(s2.contains(S2LatLng.fromDegrees(0.5, 0.5).toPoint()));
        assertFalse(s2.contains(S2LatLng.fromDegrees(10, 10).toPoint()));
    }

    @Test
    void inconsistentHoleOrientationKeepsHoleEmpty() {
        LinearRing shell = GEOMETRY_FACTORY.createLinearRing(new Coordinate[]{
                new Coordinate(0, 0),
                new Coordinate(0, 3),
                new Coordinate(3, 3),
                new Coordinate(3, 0),
                new Coordinate(0, 0)
        });
        // Same orientation as the shell, which is inconsistent for an S2 hole.
        LinearRing hole = GEOMETRY_FACTORY.createLinearRing(new Coordinate[]{
                new Coordinate(1, 1),
                new Coordinate(1, 2),
                new Coordinate(2, 2),
                new Coordinate(2, 1),
                new Coordinate(1, 1)
        });
        Polygon polygon = GEOMETRY_FACTORY.createPolygon(shell, new LinearRing[]{hole});

        List<S2Polygon> polygons = S2Geometry.toS2Polygons(polygon);

        assertEquals(1, polygons.size());
        S2Polygon s2 = polygons.getFirst();
        assertTrue(s2.getArea() < 0.01, "expected a small polygon, got area " + s2.getArea());
        assertTrue(s2.contains(S2LatLng.fromDegrees(0.5, 0.5).toPoint()));
        assertFalse(s2.contains(S2LatLng.fromDegrees(1.5, 1.5).toPoint()));
    }

    @Test
    void selfIntersectingRingIsRepairedInsteadOfInverted() {
        // Real historical boundary ring from OSM. JTS tolerates the micro self-intersection,
        // but S2's exact predicates see it and initOriented then interprets the polygon as the
        // whole sphere minus the shape (full bound, tiny area).
        Polygon polygon = GEOMETRY_FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(6.072663700, 51.242560100),
                new Coordinate(6.094662586, 51.253929851),
                new Coordinate(6.085619700, 51.247626700),
                new Coordinate(6.072668483, 51.242553308),
                new Coordinate(6.083452500, 51.227238900),
                new Coordinate(6.072663700, 51.242560100)
        });

        List<S2Polygon> polygons = S2Geometry.toS2Polygons(polygon);

        assertFalse(polygons.isEmpty(), "expected the ring to survive repair");
        double area = 0;
        for (S2Polygon s2 : polygons) {
            area += s2.getArea();
            assertFalse(s2.getRectBound().isFull(), "repaired polygon must not cover the whole sphere");
            assertFalse(s2.contains(S2LatLng.fromDegrees(48.85, 2.35).toPoint()),
                    "repaired polygon must not contain Paris");
        }
        assertTrue(area < 0.01, "expected a small repaired polygon, got area " + area);
    }
}
