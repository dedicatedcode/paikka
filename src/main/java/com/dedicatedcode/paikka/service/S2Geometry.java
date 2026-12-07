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
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 * You should have received a copy of the GNU Affero General Public License
 * along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service;

import com.google.common.geometry.*;
import org.locationtech.jts.algorithm.Orientation;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class S2Geometry {

    /**
     * Repair distance in degrees (roughly 0.1 mm). OSM-derived rings can contain micro
     * self-intersections that JTS tolerates but S2's exact predicates do not. Buffering by a
     * negligible distance rebuilds the ring topology and removes them without changing the
     * shape at any meaningful scale.
     */
    private static final double REPAIR_EPSILON = 1e-9;

    public static List<S2Polygon> toS2Polygons(Geometry geom) {
        if (geom == null || geom.isEmpty()) {
            return Collections.emptyList();
        }
        List<S2Polygon> result = new ArrayList<>();
        collectPolygons(geom, result, true);
        return result;
    }

    private static void collectPolygons(Geometry geom, List<S2Polygon> result, boolean allowRepair) {
        if (geom instanceof Polygon poly) {
            S2Polygon polygon = convert(poly);
            if (polygon != null && !isPathological(polygon)) {
                result.add(polygon);
                return;
            }
            if (allowRepair) {
                Geometry repaired = repair(poly);
                if (!repaired.isEmpty()) {
                    collectPolygons(repaired, result, false);
                }
            }
            return;
        }
        if (geom instanceof GeometryCollection) {
            for (int i = 0; i < geom.getNumGeometries(); i++) {
                collectPolygons(geom.getGeometryN(i), result, allowRepair);
            }
        }
    }

    private static Geometry repair(Polygon poly) {
        try {
            return poly.buffer(REPAIR_EPSILON).buffer(0);
        } catch (RuntimeException ignored) {
            return poly.getFactory().createPolygon();
        }
    }

    private static S2Polygon convert(Polygon poly) {
        try {
            List<S2Loop> loops = new ArrayList<>();
            S2Loop shell = createLoop(poly.getExteriorRing(), true);
            if (shell == null) {
                return null;
            }
            loops.add(shell);
            for (int i = 0; i < poly.getNumInteriorRing(); i++) {
                S2Loop hole = createLoop(poly.getInteriorRingN(i), false);
                if (hole != null) {
                    loops.add(hole);
                }
            }
            S2Polygon polygon = new S2Polygon();
            // Loops are already oriented (shells counter-clockwise, holes clockwise) in
            // createLoop. initOriented would recompute turning angles and build a shape index,
            // which is very expensive when decoding hundreds of thousands of versions.
            polygon.initNested(loops);
            return polygon;
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    /**
     * A self-intersecting or degenerate ring can make S2 interpret the polygon as the whole
     * sphere minus the shape. That shows up as a full latitude/longitude bound, either with a
     * tiny area (the small region was kept) or with an area close to 4*pi (the complement was
     * kept). Such a polygon inverts containment and makes the grid coverer enumerate the sphere.
     * Administrative boundaries and buildings never legitimately span both poles.
     */
    private static boolean isPathological(S2Polygon polygon) {
        return polygon.getRectBound().isFull();
    }

    /**
     * S2Loop treats the region to the left of the ring as its interior, so every loop must be
     * counter-clockwise before initNested. Holes are identified by nesting depth, not by a
     * reversed ring (a clockwise loop would otherwise denote the sphere minus the ring).
     */
    private static S2Loop createLoop(LinearRing ring, boolean shell) {
        Coordinate[] coords = ring.getCoordinates();
        int count = Math.max(0, coords.length - 1);
        boolean reverse = !Orientation.isCCW(coords);

        List<S2Point> points = new ArrayList<>(count);
        S2Point previous = null;
        for (int k = 0; k < count; k++) {
            int i = reverse ? count - 1 - k : k;
            S2Point point = S2LatLng.fromDegrees(coords[i].y, coords[i].x).toPoint();
            if (!point.equals(previous)) {
                points.add(point);
                previous = point;
            }
        }
        if (points.size() < 3) {
            return null;
        }
        return new S2Loop(points);
    }
}
