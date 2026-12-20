/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU Affero General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  Paikka is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service;

import com.dedicatedcode.paikka.service.ReverseGeocodingService.AddressData;
import com.dedicatedcode.paikka.service.ReverseGeocodingService.HierarchyData;
import com.dedicatedcode.paikka.service.ReverseGeocodingService.POIData;
import com.dedicatedcode.paikka.service.ReverseGeocodingService.POIWithDistance;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ReverseGeocodingSelectionTest {

    @Test
    void prefersNamedAndAddressedPoisOverAnonymousCluster() {
        List<POIWithDistance> candidates = new ArrayList<>();
        candidates.add(candidate(anonymous(1), 0.000));
        candidates.add(candidate(anonymous(2), 0.005));
        candidates.add(candidate(anonymous(3), 0.010));
        candidates.add(candidate(anonymous(4), 0.015));
        candidates.add(candidate(anonymous(5), 0.020));
        candidates.add(candidate(addressed(20, "Kanalstraße", "84", "23552", "Lübeck"), 0.030));
        candidates.add(candidate(named(30, "Praxis am Kanal"), 0.040));
        candidates.add(candidate(named(40, "Kanalstraße / Hundestraße"), 0.050));
        candidates.add(candidate(named(10, "P4"), 0.060));
        candidates.add(candidate(named(50, "Landwege"), 0.070));

        List<POIData> selected = ReverseGeocodingService.selectPOIs(candidates, 5, 1, 0.05);

        assertThat(selected).hasSize(5);
        assertThat(selected).extracting(POIData::id).containsExactly(20L, 30L, 40L, 10L, 50L);
        assertThat(selected).allMatch(ReverseGeocodingService::isMeaningful);
        assertThat(selected).noneMatch(poi -> poi.id() <= 5L);
    }

    @Test
    void fillsRemainingSlotsWithAnonymousPoisWhenNeeded() {
        List<POIWithDistance> candidates = List.of(
                candidate(anonymous(1), 0.001),
                candidate(anonymous(2), 0.002),
                candidate(named(20, "P4"), 0.030),
                candidate(anonymous(3), 0.003),
                candidate(anonymous(4), 0.004));

        List<POIData> selected = ReverseGeocodingService.selectPOIs(candidates, 5, 1, 0.05);

        assertThat(selected).hasSize(5);
        assertThat(selected).extracting(POIData::id).containsExactly(20L, 1L, 2L, 3L, 4L);
    }

    @Test
    void includesClosestUnnamedBuildingWithinRadiusInDistanceOrder() {
        List<POIWithDistance> candidates = List.of(
                candidate(unnamedBuilding(100), 0.020),
                candidate(unnamedBuilding(101), 0.030),
                candidate(unnamedBuilding(102), 0.045),
                candidate(unnamedBuilding(103), 0.060),
                candidate(named(1, "Dutch Bros Coffee"), 0.140),
                candidate(named(2, "Elevated Eyecare"), 0.170),
                candidate(named(3, "Runway 35 Pool"), 0.180),
                candidate(named(4, "Old Navy"), 0.190),
                candidate(named(5, "JCPenney"), 0.210));

        List<POIData> selectedDefault = ReverseGeocodingService.selectPOIs(candidates, 5, 1, 0.05);
        assertThat(selectedDefault).extracting(POIData::id)
                .containsExactly(100L, 1L, 2L, 3L, 4L);

        List<POIData> selectedThree = ReverseGeocodingService.selectPOIs(candidates, 5, 3, 0.05);
        assertThat(selectedThree).extracting(POIData::id)
                .containsExactly(100L, 101L, 102L, 1L, 2L);

        List<POIData> selectedNone = ReverseGeocodingService.selectPOIs(candidates, 5, 0, 0.05);
        assertThat(selectedNone).extracting(POIData::id)
                .containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void preservesDistanceOrderBetweenMeaningfulPoisAndNearbyUnnamedBuildings() {
        List<POIWithDistance> candidates = List.of(
                candidate(named(1, "Closer Cafe"), 0.010),
                candidate(unnamedBuilding(100), 0.020),
                candidate(addressedBuilding(200, "Main Street", "12"), 0.025),
                candidate(unnamedBuilding(101), 0.035),
                candidate(named(2, "Farther Shop"), 0.100));

        // Addressed building (200) is meaningful and must not consume the unnamed building allowance.
        List<POIData> selected = ReverseGeocodingService.selectPOIs(candidates, 5, 1, 0.05);
        assertThat(selected).extracting(POIData::id)
                .containsExactly(1L, 100L, 200L, 2L, 101L);

        List<POIData> limited = ReverseGeocodingService.selectPOIs(candidates, 4, 1, 0.05);
        assertThat(limited).extracting(POIData::id)
                .containsExactly(1L, 100L, 200L, 2L);
    }

    @Test
    void ignoresUnnamedBuildingsOutsideRadiusWhenEnoughMeaningfulPoisExist() {
        List<POIWithDistance> candidates = List.of(
                candidate(unnamedBuilding(100), 0.051),
                candidate(named(1, "Cafe"), 0.100),
                candidate(named(2, "Bakery"), 0.120));

        List<POIData> selected = ReverseGeocodingService.selectPOIs(candidates, 2, 1, 0.05);
        assertThat(selected).extracting(POIData::id)
                .containsExactly(1L, 2L);
    }

    @Test
    void formatsAddressAsDisplayName() {
        AddressData address = new AddressData("Kanalstraße", "84", "23552", "Lübeck", "DE");

        assertThat(ReverseGeocodingService.formatAddress(address))
                .isEqualTo("Kanalstraße 84, 23552 Lübeck");
        assertThat(ReverseGeocodingService.formatAddress(
                new AddressData("Kanalstraße", null, "23552", "Lübeck", null)))
                .isEqualTo("Kanalstraße, 23552 Lübeck");
        assertThat(ReverseGeocodingService.formatAddress(
                new AddressData(null, "84", "23552", "Lübeck", null)))
                .isEqualTo("84, 23552 Lübeck");
        assertThat(ReverseGeocodingService.formatAddress(
                new AddressData(null, null, null, "Lübeck", null)))
                .isEqualTo("Lübeck");
        assertThat(ReverseGeocodingService.formatAddress(null)).isNull();
    }

    @Test
    void treatsAddressOnlyPoisAsMeaningful() {
        assertThat(ReverseGeocodingService.isMeaningful(anonymous(1))).isFalse();
        assertThat(ReverseGeocodingService.isMeaningful(named(2, "P4"))).isTrue();
        assertThat(ReverseGeocodingService.isMeaningful(
                addressed(3, "Kanalstraße", "84", "23552", "Lübeck"))).isTrue();
    }

    private static POIWithDistance candidate(POIData poi, double distance) {
        return new POIWithDistance(poi, distance);
    }

    private static POIData anonymous(long id) {
        return poi(id, Map.of(), null);
    }

    private static POIData named(long id, String name) {
        return poi(id, Map.of("default", name), null);
    }

    private static POIData addressed(long id, String street, String houseNumber, String postcode, String city) {
        return poi(id, Map.of(), new AddressData(street, houseNumber, postcode, city, "DE"));
    }

    private static POIData unnamedBuilding(long id) {
        return new POIData(id, 39.78122f, -104.886575f, "building", "yes",
                           Map.of(), null, List.<HierarchyData>of(), 0L, null);
    }

    private static POIData addressedBuilding(long id, String street, String houseNumber) {
        return new POIData(id, 39.78122f, -104.886575f, "building", "yes",
                           Map.of(), new AddressData(street, houseNumber, null, null, null),
                           List.<HierarchyData>of(), 0L, null);
    }

    private static POIData poi(long id, Map<String, String> names, AddressData address) {
        return new POIData(id, 53.8676f, 10.6958f, "amenity", "charging_station",
                           names, address, List.<HierarchyData>of(), 0L, null);
    }
}
