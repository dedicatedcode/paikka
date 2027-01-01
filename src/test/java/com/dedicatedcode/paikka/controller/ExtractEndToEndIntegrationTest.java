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
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *  See the GNU Affero General Public License for more details.
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.controller;

import com.dedicatedcode.paikka.TestHelper;
import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.dto.POIResponse;
import com.dedicatedcode.paikka.exception.POINotFoundException;
import com.dedicatedcode.paikka.flatbuffers.Boundary;
import com.dedicatedcode.paikka.flatbuffers.Building;
import com.dedicatedcode.paikka.flatbuffers.BuildingList;
import com.dedicatedcode.paikka.flatbuffers.Geometry;
import com.dedicatedcode.paikka.flatbuffers.HierarchyItem;
import com.dedicatedcode.paikka.flatbuffers.Name;
import com.dedicatedcode.paikka.flatbuffers.POI;
import com.dedicatedcode.paikka.flatbuffers.POIList;
import com.dedicatedcode.paikka.flatbuffers.PoiVersion;
import com.dedicatedcode.paikka.service.BoundaryService;
import com.dedicatedcode.paikka.service.BuildingService;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.dedicatedcode.paikka.service.FileMetaDataProvider;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.PaikkaMetadata;
import com.dedicatedcode.paikka.service.ReverseGeocodingService;
import com.dedicatedcode.paikka.service.S2Helper;
import com.dedicatedcode.paikka.service.extract.ExtractCacheManager;
import com.dedicatedcode.paikka.service.extract.ExtractDownloader;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CachedExtractList;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractCatalog;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionSummary;
import com.dedicatedcode.paikka.service.extract.RegionCatalogBuilder;
import com.dedicatedcode.paikka.service.geometry.EncodedGeometry;
import com.dedicatedcode.paikka.service.geometry.GeometryCodec;
import com.dedicatedcode.paikka.service.history.EntityKey;
import com.dedicatedcode.paikka.service.history.HistoryMode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.flatbuffers.FlatBufferBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@TestPropertySource(properties = {
        "paikka.data-dir=${java.io.tmpdir}/paikka-extract-e2e-data",
        "paikka.extracts.enabled=true",
        "paikka.extracts.cache-dir=${java.io.tmpdir}/paikka-extract-e2e-cache",
        "paikka.extracts.max-cache-size-gb=1",
        "paikka.extracts.chunk-size-mb=1",
        "paikka.extracts.builds-per-ip-per-hour=3",
        "paikka.extracts.trust-cloudflare-ip=true",
        "paikka.extracts.max-covering-area-km2=250000.0",
        "paikka.extracts.min-subdivision-area-km2=1000.0",
        "paikka.extracts.min-subdivision-coverage-ratio=0.5",
        "paikka.rocksdb.poi-block-cache-size-mb=16",
        "paikka.rocksdb.buildings-block-cache-size-mb=16",
        "paikka.rocksdb.boundaries-block-cache-size-mb=16"
})
class ExtractEndToEndIntegrationTest {

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    @LocalServerPort
    private int port;

    @Value("${paikka.data-dir}")
    private Path serverDataDir;

    @Autowired
    private PaikkaConfiguration serverConfig;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private ExtractCacheManager cacheManager;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @Test
    void extractsRealMonacoDatasetAndServesViaHttpAndConsumer(@TempDir Path consumerDataDir) throws Exception {
        TestHelper.unpack(serverDataDir, "data-monaco.zip");
        // Without extract_catalog.json, extract endpoints return 503 with no-store
        refreshServer();
        String baseUrl = "http://localhost:" + port;
        HttpResponse<String> missingCatalogResp = sendGet(baseUrl + "/api/v1/extracts");
        assertThat(missingCatalogResp.statusCode()).isEqualTo(503);
        assertThat(missingCatalogResp.headers().firstValue("Cache-Control")).contains("no-store");

        // Build extract_catalog.json from the unpacked Monaco boundaries DB (simulating import-time generation)
        RegionCatalogBuilder.writeCatalog(serverDataDir, serverConfig.getExtractsConfiguration(), objectMapper);
        refreshServer();

        // 1. Discover catalog (with CORS header for external browser apps)
        HttpResponse<String> catalogResp = httpClient.send(
                HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + "/api/v1/extracts"))
                        .header("Origin", "https://offline-sync.example.com")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(catalogResp.statusCode()).isEqualTo(200);
        assertThat(catalogResp.headers().firstValue("Cache-Control")).contains("public, max-age=3600");
        assertThat(catalogResp.headers().firstValue("Access-Control-Allow-Origin")).contains("*");
        ExtractCatalog catalog = objectMapper.readValue(catalogResp.body(), ExtractCatalog.class);
        assertThat(catalog.dataVersion()).isEqualTo("20260310-051652");

        // Monaco is a micro-state (level 2, no level-4 subdivisions) -> atomic level-2 pack
        RegionSummary monaco = catalog.regions().stream()
                .filter(r -> "MC".equals(r.countryCode()) && r.adminLevel() == 2)
                .findFirst()
                .orElseThrow();
        assertThat(monaco.atomic()).isTrue();
        assertThat(monaco.osmId()).isPositive();
        long monacoOsmId = monaco.osmId();

        // Cached list is empty before any build
        HttpResponse<String> emptyCachedResp = sendGet(baseUrl + "/api/v1/extracts/cached");
        assertThat(emptyCachedResp.statusCode()).isEqualTo(200);
        assertThat(emptyCachedResp.headers().firstValue("Cache-Control")).contains("no-store");
        CachedExtractList emptyCached = objectMapper.readValue(emptyCachedResp.body(), CachedExtractList.class);
        assertThat(emptyCached.dataVersion()).isEqualTo("20260310-051652");
        assertThat(emptyCached.extracts()).isEmpty();

        // 2. GET manifest before build returns 404 not_cached (and does NOT trigger a build)
        HttpResponse<String> uncachedManifest = sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/" + monacoOsmId + "/manifest.json");
        assertThat(uncachedManifest.statusCode()).isEqualTo(404);
        assertThat(uncachedManifest.headers().firstValue("Cache-Control")).contains("no-store");
        assertThat(uncachedManifest.body()).contains("not_cached");

        // 3. Stale dataVersion returns 410 Gone; unknown OSM ID or unknown ISO code returns 404
        assertThat(sendGet(baseUrl + "/api/v1/extracts/19990101-000000/" + monacoOsmId + "/manifest.json").statusCode()).isEqualTo(410);
        assertThat(sendGet(baseUrl + "/api/v1/extracts/19990101-000000/cached").statusCode()).isEqualTo(410);
        assertThat(sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/999999999/manifest.json").statusCode()).isEqualTo(404);
        assertThat(sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/ZZ/manifest.json").statusCode()).isEqualTo(404);

        // 4. Download via real ExtractDownloader using lowercase ISO country code alias ("mc")
        ExtractDownloader downloader = new ExtractDownloader(
                objectMapper, httpClient, Duration.ofSeconds(60), Duration.ofMillis(100));
        ExtractDownloader.SyncResult firstSync = downloader.downloadExtracts(
                baseUrl, List.of("mc"), consumerDataDir);
        assertThat(firstSync.dataVersion()).isEqualTo("20260310-051652");
        assertThat(firstSync.downloadedRegions()).containsExactly(monacoOsmId);
        assertThat(firstSync.skippedRegions()).isEmpty();

        // Country code alias also resolves directly on manifest and parts endpoints
        HttpResponse<String> aliasManifestResp = sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/MC/manifest.json");
        assertThat(aliasManifestResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readValue(aliasManifestResp.body(), ExtractManifest.class).osmId()).isEqualTo(monacoOsmId);
        assertThat(sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/mc/parts/0.bin").statusCode()).isEqualTo(200);

        // 5. Verify cached endpoint now lists Monaco with exact size and manifestUrl
        HttpResponse<String> populatedCachedResp = sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/cached");
        assertThat(populatedCachedResp.statusCode()).isEqualTo(200);
        CachedExtractList populatedCached = objectMapper.readValue(populatedCachedResp.body(), CachedExtractList.class);
        assertThat(populatedCached.extracts()).hasSize(1);
        assertThat(populatedCached.extracts().getFirst().osmId()).isEqualTo(monacoOsmId);
        assertThat(populatedCached.extracts().getFirst().countryCode()).isEqualTo("MC");
        assertThat(populatedCached.extracts().getFirst().totalBytes()).isPositive();
        assertThat(populatedCached.extracts().getFirst().partCount()).isPositive();
        assertThat(populatedCached.extracts().getFirst().manifestUrl())
                .isEqualTo("/api/v1/extracts/20260310-051652/" + monacoOsmId + "/manifest.json");

        // 6. Verify immutable cache headers on cached manifest and chunk
        HttpResponse<String> cachedManifestResp = sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/" + monacoOsmId + "/manifest.json");
        assertThat(cachedManifestResp.statusCode()).isEqualTo(200);
        assertThat(cachedManifestResp.headers().firstValue("Cache-Control"))
                .contains("public, max-age=31536000, immutable");
        assertThat(cachedManifestResp.headers().firstValue("ETag")).isPresent();
        ExtractManifest manifest = objectMapper.readValue(cachedManifestResp.body(), ExtractManifest.class);
        assertThat(manifest.aggregate()).isFalse();
        assertThat(manifest.parts()).isNotEmpty();

        HttpResponse<byte[]> partResp = httpClient.send(
                HttpRequest.newBuilder().uri(URI.create(baseUrl + manifest.parts().getFirst().url())).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertThat(partResp.statusCode()).isEqualTo(200);
        assertThat(partResp.headers().firstValue("Cache-Control"))
                .contains("public, max-age=31536000, immutable");
        String partHash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(partResp.body()));
        assertThat(partHash).isEqualTo(manifest.parts().getFirst().sha256());

        // 7. Second sync skips already-up-to-date region
        ExtractDownloader.SyncResult secondSync = downloader.downloadExtracts(
                baseUrl, List.of(String.valueOf(monacoOsmId)), consumerDataDir);
        assertThat(secondSync.downloadedRegions()).isEmpty();
        assertThat(secondSync.skippedRegions()).containsExactly(monacoOsmId);

        // 7b. Verify admin extracts management UI (/admin/extracts)
        // Unauthenticated request redirects to /login
        HttpResponse<String> unauthAdmin = sendGet(baseUrl + "/admin/extracts");
        assertThat(unauthAdmin.statusCode()).isEqualTo(302);

        // Authenticated admin request lists Monaco and its size
        HttpResponse<String> adminPage = httpClient.send(
                HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + "/admin/extracts"))
                        .header("X-Admin-Token", "test")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(adminPage.statusCode()).isEqualTo(200);
        assertThat(adminPage.body()).contains("Regional Extracts", "Monaco", String.valueOf(monacoOsmId), "20260310-051652");

        // Admin delete removes Monaco from cache; admin trigger re-queues via ISO alias
        HttpResponse<String> deleteResp = httpClient.send(
                HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + "/admin/extracts/" + catalog.dataVersion() + "/" + monacoOsmId))
                        .header("X-Admin-Token", "test")
                        .DELETE()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(deleteResp.statusCode()).isEqualTo(200);
        assertThat(cacheManager.getManifest(catalog.dataVersion(), monacoOsmId)).isEmpty();

        HttpResponse<String> adminTrigger = httpClient.send(
                HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + "/admin/extracts/trigger"))
                        .header("X-Admin-Token", "test")
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(HttpRequest.BodyPublishers.ofString("regionId=MC"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(adminTrigger.statusCode()).isEqualTo(200);
        assertThat(adminTrigger.body()).contains("Monaco");

        // 8. Consumer Paikka queries the downloaded extract
        PaikkaConfiguration consumerConfig = newConsumerConfig(consumerDataDir);
        DataStoreManager consumerStores = new DataStoreManager(consumerConfig, objectMapper);
        try {
            BuildingService buildingService = new BuildingService(consumerConfig, new S2Helper(), consumerStores);
            ReverseGeocodingService geocodingService = new ReverseGeocodingService(
                    consumerConfig, new S2Helper(), buildingService, consumerStores);
            BoundaryService boundaryService = new BoundaryService(consumerStores);
            MetadataService metadataService = new MetadataService(
                    new FileMetaDataProvider(consumerConfig), objectMapper, consumerStores);
            metadataService.init();

            List<POIResponse> results = geocodingService.findNearbyPOIs(
                    43.728410, 7.417274, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(results).isNotEmpty();
            assertThat(results.getFirst().getDisplayName()).isEqualTo("Promethee sculpture");
            assertThat(results.getFirst().getHierarchy()).isNotEmpty();

            // Every referenced hierarchy boundary must exist in the extracted boundaries DB
            for (POIResponse.HierarchyItem item : results.getFirst().getHierarchy()) {
                assertThat(boundaryService.getBoundaryGeometry(item.getOsmId(), null)).isNotNull();
            }
            assertThat(metadataService.getDataVersion()).isEqualTo("20260310-051652");
            assertThat(metadataService.getMetadata().get("regionOsmId")).isEqualTo(monacoOsmId);
            assertThat(metadataService.getMetadata().get("countryCode")).isEqualTo("MC");
        } finally {
            consumerStores.close();
        }
    }

    @Test
    void aggregateStatesMultiPolygonGuardsIsolationAndRateLimit(@TempDir Path consumerDataDir) throws Exception {
        String dataVersion = "20261226-120000";
        writeSyntheticMultiRegionPlanet(serverDataDir, dataVersion);
        RegionCatalogBuilder.writeCatalog(serverDataDir, serverConfig.getExtractsConfiguration(), objectMapper);
        refreshServer();

        String baseUrl = "http://localhost:" + port;

        // 1. Inspect catalog: Alpha (1001) is aggregate with 2 states (1011, 1012);
        // Beta (2001) is atomic micro-country; Francia (7001) is atomic multi-polygon;
        // Geometry-less country 8001 is excluded!
        ExtractCatalog catalog = objectMapper.readValue(
                sendGet(baseUrl + "/api/v1/extracts").body(), ExtractCatalog.class);
        Map<Long, RegionSummary> byId = new HashMap<>();
        for (RegionSummary r : catalog.regions()) {
            byId.put(r.osmId(), r);
        }
        assertThat(byId).containsKeys(1001L, 1011L, 1012L, 2001L, 7001L, 9999L);
        assertThat(byId).doesNotContainKey(8001L); // geometry-less boundary excluded
        assertThat(byId).doesNotContainKey(1098L); // clipped border fragment (60% overlap) excluded
        assertThat(byId).doesNotContainKey(1099L); // tiny clipped sliver (<10 km^2) excluded

        assertThat(byId.get(1001L).atomic()).isFalse();
        assertThat(byId.get(1001L).childOsmIds()).containsExactlyInAnyOrder(1011L, 1012L);
        assertThat(byId.get(1011L).atomic()).isTrue();
        assertThat(byId.get(1011L).parentOsmId()).isEqualTo(1001L);
        assertThat(byId.get(1011L).countryCode()).isEqualTo("AA");
        assertThat(byId.get(2001L).atomic()).isTrue();

        // 2. Aggregate manifest for Alpha (1001 or alias "aa") is immediately immutable 200 with children[] and no parts
        HttpResponse<String> aggResp = sendGet(baseUrl + "/api/v1/extracts/" + dataVersion + "/aa/manifest.json");
        assertThat(aggResp.statusCode()).isEqualTo(200);
        assertThat(aggResp.headers().firstValue("Cache-Control")).contains("public, max-age=31536000, immutable");
        ExtractManifest aggManifest = objectMapper.readValue(aggResp.body(), ExtractManifest.class);
        assertThat(aggManifest.osmId()).isEqualTo(1001L);
        assertThat(aggManifest.aggregate()).isTrue();
        assertThat(aggManifest.parts()).isNull();
        assertThat(aggManifest.children()).extracting(c -> c.osmId()).containsExactlyInAnyOrder(1011L, 1012L);

        // Downloading parts on an aggregate region returns 404
        assertThat(sendGet(baseUrl + "/api/v1/extracts/" + dataVersion + "/1001/parts/0.bin").statusCode()).isEqualTo(404);
        assertThat(sendGet(baseUrl + "/api/v1/extracts/" + dataVersion + "/AA/parts/0.bin").statusCode()).isEqualTo(404);

        // 3. Oversized atomic region (9999, > max-covering-area-km2=250000) is synchronously rejected with 422
        HttpResponse<String> oversizedResp = sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/9999", "198.51.100.77");
        assertThat(oversizedResp.statusCode()).isEqualTo(422);

        // 4. Triggering via downloader with country alias "aa" (aggregate, deduplicated with "1011") + "BB" (atomic) + 7001 (multi-polygon)
        // Use a dedicated CF IP for initial build triggers so loopback doesn't hit the test's 3/hr limit
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/1011", "198.51.100.10").statusCode()).isIn(200, 202);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/1012", "198.51.100.10").statusCode()).isIn(200, 202);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/2001", "198.51.100.11").statusCode()).isIn(200, 202);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/7001", "198.51.100.11").statusCode()).isIn(200, 202);

        ExtractDownloader downloader = new ExtractDownloader(
                objectMapper, httpClient, Duration.ofSeconds(60), Duration.ofMillis(100));
        ExtractDownloader.SyncResult sync = downloader.downloadExtracts(
                baseUrl, List.of("aa", "1011", "BB", "7001"), consumerDataDir);
        assertThat(sync.downloadedRegions()).containsExactlyInAnyOrder(1011L, 1012L, 2001L, 7001L);

        // Country 1001 itself is NOT materialized as a directory; its two atomic states are
        assertThat(Files.exists(consumerDataDir.resolve("extracts/1001"))).isFalse();
        assertThat(Files.isDirectory(consumerDataDir.resolve("extracts/1011"))).isTrue();
        assertThat(Files.isDirectory(consumerDataDir.resolve("extracts/1012"))).isTrue();
        assertThat(Files.isDirectory(consumerDataDir.resolve("extracts/2001"))).isTrue();
        assertThat(Files.isDirectory(consumerDataDir.resolve("extracts/7001"))).isTrue();

        // 5. Verify per-IP rate limiting (limit=3/hr/IP):
        // Aggregate POST (1001) and already-cached atomic POST (1011) do NOT consume rate-limit quota
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/1001", "198.51.100.42").statusCode()).isEqualTo(200);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/1011", "198.51.100.42").statusCode()).isEqualTo(200);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/3001", "198.51.100.42").statusCode()).isIn(200, 202);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/4001", "198.51.100.42").statusCode()).isIn(200, 202);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/5001", "198.51.100.42").statusCode()).isIn(200, 202);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/6001", "198.51.100.42").statusCode()).isEqualTo(429);
        // Cached extract and aggregate manifest remain accessible after hitting build rate limit
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/1011", "198.51.100.42").statusCode()).isEqualTo(200);
        assertThat(sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/1001", "198.51.100.42").statusCode()).isEqualTo(200);

        // 6. Consumer queries across loaded state + country extracts (modern, building enhancement, history)
        PaikkaConfiguration consumerConfig = newConsumerConfig(consumerDataDir);
        DataStoreManager consumerStores = new DataStoreManager(consumerConfig, objectMapper);
        try {
            BuildingService buildingService = new BuildingService(consumerConfig, new S2Helper(), consumerStores);
            ReverseGeocodingService geocodingService = new ReverseGeocodingService(
                    consumerConfig, new S2Helper(), buildingService, consumerStores);
            BoundaryService boundaryService = new BoundaryService(consumerStores);
            MetadataService metadataService = new MetadataService(
                    new FileMetaDataProvider(consumerConfig), objectMapper, consumerStores);
            metadataService.init();

            // Query in Alpha North (state 1011): modern + building + historical
            List<POIResponse> northResults = geocodingService.findNearbyPOIs(
                    48.6005, 10.5005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(northResults).hasSize(1);
            assertThat(northResults.getFirst().getDisplayName()).isEqualTo("Alpha Modern Cafe");
            assertThat(northResults.getFirst().getBoundary()).isNotNull();

            long epoch2012 = Instant.parse("2012-01-01T00:00:00Z").getEpochSecond();
            List<POIResponse> northHistory = geocodingService.findNearbyPOIs(
                    48.6005, 10.5005, "en", 5, epoch2012, HistoryMode.SUMMARY, 3);
            assertThat(northHistory).hasSize(1);
            assertThat(northHistory.getFirst().getDisplayName()).isEqualTo("Alpha Historic Bakery");

            // Query in Alpha South (state 1012)
            List<POIResponse> southResults = geocodingService.findNearbyPOIs(
                    48.1005, 10.5005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(southResults).hasSize(1);
            assertThat(southResults.getFirst().getDisplayName()).isEqualTo("Alpha South Museum");

            // Query in Beta (micro-country 2001)
            List<POIResponse> betaResults = geocodingService.findNearbyPOIs(
                    52.1005, 13.1005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(betaResults).hasSize(1);
            assertThat(betaResults.getFirst().getDisplayName()).isEqualTo("Beta Tech Hub");
            assertThat(betaResults.getFirst().getBoundary()).isNotNull();

            // Multi-polygon Francia (7001): mainland + overseas island present; ocean gap POI EXCLUDED!
            List<POIResponse> mainlandResults = geocodingService.findNearbyPOIs(
                    48.1005, 2.1005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(mainlandResults).extracting(POIResponse::getDisplayName).containsExactly("Paris Bistro");

            List<POIResponse> overseasResults = geocodingService.findNearbyPOIs(
                    16.1005, -60.9005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(overseasResults).extracting(POIResponse::getDisplayName).containsExactly("Island Market");

            List<POIResponse> oceanGapResults = geocodingService.findNearbyPOIs(
                    32.0005, -25.0005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(oceanGapResults).isEmpty();

            // Referenced parent country (1001) and state/city boundaries are present
            assertThat(boundaryService.getBoundaryGeometry(1001L, null)).isNotNull();
            assertThat(boundaryService.getBoundaryGeometry(1011L, null)).isNotNull();
            assertThat(boundaryService.getBoundaryGeometry(1002L, null)).isNotNull();
            assertThat(boundaryService.getBoundaryGeometry(2001L, null)).isNotNull();

            // Metadata exposes loaded atomic regions by osmId
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> regions = (List<Map<String, Object>>) metadataService.getMetadata().get("regions");
            assertThat(regions).hasSize(4);
            assertThat(regions).extracting(r -> r.get("osmId"))
                    .containsExactlyInAnyOrder(1011L, 1012L, 2001L, 7001L);
        } finally {
            consumerStores.close();
        }

        // 7. Boundary isolation: state 1011 extract has its own + parent country 1001, NOT Beta's 2001/2002
        PaikkaConfiguration northOnlyConfig = newConsumerConfig(consumerDataDir.resolve("extracts/1011"));
        DataStoreManager northOnlyStores = new DataStoreManager(northOnlyConfig, objectMapper);
        try {
            BoundaryService northBoundaryService = new BoundaryService(northOnlyStores);
            assertThat(northBoundaryService.getBoundaryGeometry(1001L, null)).isNotNull();
            assertThat(northBoundaryService.getBoundaryGeometry(1011L, null)).isNotNull();
            assertThat(northBoundaryService.getBoundaryGeometry(1002L, null)).isNotNull();
            assertThatThrownBy(() -> northBoundaryService.getBoundaryGeometry(2001L, null))
                    .isInstanceOf(POINotFoundException.class);
            assertThatThrownBy(() -> northBoundaryService.getBoundaryGeometry(2002L, null))
                    .isInstanceOf(POINotFoundException.class);
        } finally {
            northOnlyStores.close();
        }
    }

    @Test
    void multiPartChunkedDownloadReassemblesAcrossChunkBoundaries(@TempDir Path consumerDataDir) throws Exception {
        String dataVersion = "20261226-130000";
        writeLargeSingleRegionDataset(serverDataDir, dataVersion);
        RegionCatalogBuilder.writeCatalog(serverDataDir, serverConfig.getExtractsConfiguration(), objectMapper);
        refreshServer();

        String baseUrl = "http://localhost:" + port;
        ExtractDownloader downloader = new ExtractDownloader(
                objectMapper, httpClient, Duration.ofSeconds(60), Duration.ofMillis(100));

        HttpResponse<String> trigger = sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/9001", "198.51.100.99");
        assertThat(trigger.statusCode()).isIn(200, 202);

        ExtractDownloader.SyncResult result = downloader.downloadExtracts(baseUrl, List.of("9001"), consumerDataDir);
        assertThat(result.downloadedRegions()).containsExactly(9001L);

        HttpResponse<String> manifestResp = sendGet(baseUrl + "/api/v1/extracts/" + dataVersion + "/9001/manifest.json");
        assertThat(manifestResp.statusCode()).isEqualTo(200);
        ExtractManifest manifest = objectMapper.readValue(manifestResp.body(), ExtractManifest.class);
        assertThat(manifest.parts().size()).isGreaterThanOrEqualTo(3);

        PaikkaConfiguration consumerConfig = newConsumerConfig(consumerDataDir);
        DataStoreManager consumerStores = new DataStoreManager(consumerConfig, objectMapper);
        try {
            BuildingService buildingService = new BuildingService(consumerConfig, new S2Helper(), consumerStores);
            ReverseGeocodingService geocodingService = new ReverseGeocodingService(
                    consumerConfig, new S2Helper(), buildingService, consumerStores);
            List<POIResponse> found = geocodingService.findNearbyPOIs(
                    49.1005, 11.1005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(found).isNotEmpty();
            assertThat(found.getFirst().getDisplayName()).isEqualTo("Multi-Part Landmark");
        } finally {
            consumerStores.close();
        }
    }

    private void writeLargeSingleRegionDataset(Path dir, String dataVersion) throws Exception {
        ExtractCacheManager.deleteRecursively(dir);
        Files.createDirectories(dir);
        RocksDB.loadLibrary();
        S2Helper s2 = new S2Helper();

        try (Options opts = new Options().setCreateIfMissing(true);
             RocksDB poiDb = RocksDB.open(opts, dir.resolve("poi_shards").toString());
             RocksDB buildingsDb = RocksDB.open(opts, dir.resolve("buildings_shards").toString());
             RocksDB boundariesDb = RocksDB.open(opts, dir.resolve("boundaries").toString())) {

            boundariesDb.put(s2.longToByteArray(9001L), buildBoundary(9001L, 2, "Multia", "MM", 11.0, 49.0, 11.2, 49.2));

            long shard = s2.getShardId(49.1005, 11.1005);
            poiDb.put(s2.longToByteArray(shard), buildPoiListWithHistory(
                    95001L, 49.1005f, 11.1005f, "Multi-Part Landmark", null,
                    9001L, "MM", "Multia", 9001L, "Multia"));

            Random rng = new Random(42L);
            for (int i = 0; i < 60; i++) {
                double lat = 49.02 + (i / 10) * 0.025;
                double lon = 11.02 + (i % 10) * 0.015;
                long bShard = s2.getShardId(lat, lon);
                byte[] randomBytes = new byte[36 * 1024];
                rng.nextBytes(randomBytes);
                String randomName = Base64.getEncoder().encodeToString(randomBytes);
                buildingsDb.put(s2.longToByteArray(bShard), buildBuildingList(
                        70000L + i, randomName, lon, lat, lon + 0.001, lat + 0.001));
            }
        }

        PaikkaMetadata metadata = new PaikkaMetadata(
                Instant.now().toString(),
                dataVersion,
                List.of("large-synthetic.osm.pbf"),
                S2Helper.GRID_LEVEL,
                "1.1.7",
                GeometryCodec.FORMAT_NAME,
                false,
                0
        );
        objectMapper.writeValue(dir.resolve("paikka_metadata.json").toFile(), metadata);
    }

    private void refreshServer() throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/admin/refresh-db"))
                .header("X-Admin-Token", "test")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> sendGet(String url) throws Exception {
        return httpClient.send(
                HttpRequest.newBuilder().uri(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> sendPost(String url, String cfClientIp) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .POST(HttpRequest.BodyPublishers.noBody());
        if (cfClientIp != null) {
            builder.header("CF-Connecting-IP", cfClientIp);
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private PaikkaConfiguration newConsumerConfig(Path dataDir) {
        PaikkaConfiguration config = new PaikkaConfiguration();
        config.setDataDir(dataDir.toString());
        PaikkaConfiguration.RocksDbConfiguration rocks = new PaikkaConfiguration.RocksDbConfiguration();
        rocks.setPoiBlockCacheSizeMb(8);
        rocks.setBuildingsBlockCacheSizeMb(8);
        rocks.setBoundariesBlockCacheSizeMb(8);
        config.setRocksDbConfiguration(rocks);
        return config;
    }

    private void writeSyntheticMultiRegionPlanet(Path dir, String dataVersion) throws Exception {
        ExtractCacheManager.deleteRecursively(dir);
        Files.createDirectories(dir);
        RocksDB.loadLibrary();
        S2Helper s2 = new S2Helper();

        try (Options opts = new Options().setCreateIfMissing(true);
             RocksDB poiDb = RocksDB.open(opts, dir.resolve("poi_shards").toString());
             RocksDB buildingsDb = RocksDB.open(opts, dir.resolve("buildings_shards").toString());
             RocksDB boundariesDb = RocksDB.open(opts, dir.resolve("boundaries").toString())) {

            // Country AA (1001, ~8,000 km^2 > 1,000 km^2 threshold) split into two level-4 states:
            // Alpha South (1012: lat 48.0..48.5) and Alpha North (1011: lat 48.5..49.0)
            boundariesDb.put(s2.longToByteArray(1001L), buildBoundary(1001L, 2, "Alpha", "AA", 10.0, 48.0, 11.0, 49.0));
            boundariesDb.put(s2.longToByteArray(1011L), buildBoundary(1011L, 4, "Alpha North", "", 10.0, 48.5, 11.0, 49.0));
            boundariesDb.put(s2.longToByteArray(1012L), buildBoundary(1012L, 4, "Alpha South", "", 10.0, 48.0, 11.0, 48.5));
            boundariesDb.put(s2.longToByteArray(1002L), buildBoundary(1002L, 8, "Alpha City", "", 10.45, 48.55, 10.55, 48.65));
            // Clipped foreign border fragment overlapping AA by only 60% (interior point lands in AA) -> must NOT attach to AA
            boundariesDb.put(s2.longToByteArray(1098L), buildBoundary(1098L, 4, "Clipped Border Fragment", "", 9.6, 48.1, 10.6, 48.4));
            // Tiny clipped border sliver (< 10 km^2) inside AA -> must be excluded
            boundariesDb.put(s2.longToByteArray(1099L), buildBoundary(1099L, 4, "Tiny Border Sliver", "", 10.01, 48.01, 10.02, 48.02));

            // Micro-country BB (2001) without level-4 subdivisions -> atomic level-2
            boundariesDb.put(s2.longToByteArray(2001L), buildBoundary(2001L, 2, "Beta", "BB", 13.0, 52.0, 13.2, 52.2));
            boundariesDb.put(s2.longToByteArray(2002L), buildBoundary(2002L, 8, "Beta City", "", 13.05, 52.05, 13.15, 52.15));

            // Countries CC, DD, EE, FF (for rate-limit tests)
            boundariesDb.put(s2.longToByteArray(3001L), buildBoundary(3001L, 2, "Gamma", "CC", 16.0, 46.0, 16.2, 46.2));
            boundariesDb.put(s2.longToByteArray(4001L), buildBoundary(4001L, 2, "Delta", "DD", 19.0, 44.0, 19.2, 44.2));
            boundariesDb.put(s2.longToByteArray(5001L), buildBoundary(5001L, 2, "Epsilon", "EE", 22.0, 42.0, 22.2, 42.2));
            boundariesDb.put(s2.longToByteArray(6001L), buildBoundary(6001L, 2, "Zeta", "FF", 25.0, 40.0, 25.2, 40.2));

            // Multi-polygon France-like country (7001): mainland + distant overseas island
            MultiPolygon frMulti = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[]{
                    polygon(2.0, 48.0, 2.2, 48.2),
                    polygon(-61.0, 16.0, -60.8, 16.2)
            });
            boundariesDb.put(s2.longToByteArray(7001L),
                    buildBoundaryWithGeometry(7001L, 2, "Francia", "FR", frMulti, -61.0, 16.0, 2.2, 48.2));

            // Geometry-less country (8001) -> must be excluded from catalog, never fall back to bbox
            boundariesDb.put(s2.longToByteArray(8001L), buildBoundaryWithoutGeometry(8001L, 2, "Ghostia", "GG", 30.0, 30.0, 31.0, 31.0));

            // Oversized country (9999, 6x6 deg near equator ~440,000 km^2 > test cap 250,000 km^2)
            boundariesDb.put(s2.longToByteArray(9999L), buildBoundary(9999L, 2, "Giantland", "XL", 0.0, 0.0, 6.0, 6.0));

            // POI + Building in Alpha North (state 1011, with history)
            long northShard = s2.getShardId(48.6005, 10.5005);
            poiDb.put(s2.longToByteArray(northShard), buildPoiListWithHistory(
                    50001L, 48.6005f, 10.5005f, "Alpha Modern Cafe", "Alpha Historic Bakery",
                    1001L, "AA", "Alpha", 1002L, "Alpha City"));
            buildingsDb.put(s2.longToByteArray(northShard), buildBuildingList(
                    60001L, "commercial", 10.5000, 48.6000, 10.5010, 48.6010));

            // POI in Alpha South (state 1012)
            long southShard = s2.getShardId(48.1005, 10.5005);
            poiDb.put(s2.longToByteArray(southShard), buildPoiListWithHistory(
                    50003L, 48.1005f, 10.5005f, "Alpha South Museum", null,
                    1001L, "AA", "Alpha", 1012L, "Alpha South"));

            // POI + Building in Beta (2001)
            long bbShard = s2.getShardId(52.1005, 13.1005);
            poiDb.put(s2.longToByteArray(bbShard), buildPoiListWithHistory(
                    50002L, 52.1005f, 13.1005f, "Beta Tech Hub", null,
                    2001L, "BB", "Beta", 2002L, "Beta City"));
            buildingsDb.put(s2.longToByteArray(bbShard), buildBuildingList(
                    60002L, "office", 13.1000, 52.1000, 13.1010, 52.1010));

            // POIs in Francia mainland, overseas island, AND the ocean gap inside Francia's bbox
            long parisShard = s2.getShardId(48.1005, 2.1005);
            poiDb.put(s2.longToByteArray(parisShard), buildPoiListWithHistory(
                    50010L, 48.1005f, 2.1005f, "Paris Bistro", null,
                    7001L, "FR", "Francia", 7001L, "Francia"));

            long islandShard = s2.getShardId(16.1005, -60.9005);
            poiDb.put(s2.longToByteArray(islandShard), buildPoiListWithHistory(
                    50011L, 16.1005f, -60.9005f, "Island Market", null,
                    7001L, "FR", "Francia", 7001L, "Francia"));

            long oceanGapShard = s2.getShardId(32.0005, -25.0005);
            poiDb.put(s2.longToByteArray(oceanGapShard), buildPoiListWithHistory(
                    50012L, 32.0005f, -25.0005f, "Mid-Atlantic Buoy", null,
                    7001L, "FR", "Francia", 7001L, "Francia"));
        }

        PaikkaMetadata metadata = new PaikkaMetadata(
                Instant.now().toString(),
                dataVersion,
                List.of("synthetic-planet.osm.pbf"),
                S2Helper.GRID_LEVEL,
                "1.1.7",
                GeometryCodec.FORMAT_NAME,
                true,
                1
        );
        objectMapper.writeValue(dir.resolve("paikka_metadata.json").toFile(), metadata);
    }

    private byte[] buildBoundary(long osmId, int level, String name, String code,
                                 double minLon, double minLat, double maxLon, double maxLat) {
        return buildBoundaryWithGeometry(osmId, level, name, code, polygon(minLon, minLat, maxLon, maxLat),
                minLon, minLat, maxLon, maxLat);
    }

    private byte[] buildBoundaryWithGeometry(long osmId, int level, String name, String code,
                                             org.locationtech.jts.geom.Geometry geom,
                                             double minLon, double minLat, double maxLon, double maxLat) {
        EncodedGeometry encoded = GeometryCodec.encode(geom);
        FlatBufferBuilder fbb = new FlatBufferBuilder();
        int nameOff = fbb.createString(name);
        int codeOff = fbb.createString(code);
        int dataOff = Geometry.createDataVector(fbb, encoded.data());
        int geomOff = Geometry.createGeometry(fbb, dataOff, encoded.format());
        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, osmId);
        Boundary.addLevel(fbb, level);
        Boundary.addName(fbb, nameOff);
        Boundary.addCode(fbb, codeOff);
        Boundary.addMinX(fbb, minLon);
        Boundary.addMinY(fbb, minLat);
        Boundary.addMaxX(fbb, maxLon);
        Boundary.addMaxY(fbb, maxLat);
        Boundary.addGeometry(fbb, geomOff);
        fbb.finish(Boundary.endBoundary(fbb));
        return fbb.sizedByteArray();
    }

    private byte[] buildBoundaryWithoutGeometry(long osmId, int level, String name, String code,
                                                double minLon, double minLat, double maxLon, double maxLat) {
        FlatBufferBuilder fbb = new FlatBufferBuilder();
        int nameOff = fbb.createString(name);
        int codeOff = fbb.createString(code);
        Boundary.startBoundary(fbb);
        Boundary.addOsmId(fbb, osmId);
        Boundary.addLevel(fbb, level);
        Boundary.addName(fbb, nameOff);
        Boundary.addCode(fbb, codeOff);
        Boundary.addMinX(fbb, minLon);
        Boundary.addMinY(fbb, minLat);
        Boundary.addMaxX(fbb, maxLon);
        Boundary.addMaxY(fbb, maxLat);
        fbb.finish(Boundary.endBoundary(fbb));
        return fbb.sizedByteArray();
    }

    private byte[] buildPoiListWithHistory(long id, float lat, float lon,
                                           String modernName, String historicName,
                                           long countryOsmId, String countryCode, String countryName,
                                           long cityOsmId, String cityName) {
        FlatBufferBuilder fbb = new FlatBufferBuilder();

        int typeOff = fbb.createString("amenity");
        int subOff = fbb.createString("cafe");
        int nameLang = fbb.createString("default");
        int nameText = fbb.createString(modernName);
        int nameOff = Name.createName(fbb, nameLang, nameText);
        int namesVec = POI.createNamesVector(fbb, new int[]{nameOff});

        int hCountry = HierarchyItem.createHierarchyItem(
                fbb, 2, fbb.createString("country"), fbb.createString(countryName), countryOsmId, fbb.createString(countryCode));
        int hCity = HierarchyItem.createHierarchyItem(
                fbb, 8, fbb.createString("city"), fbb.createString(cityName), cityOsmId, fbb.createString(""));
        int hierarchyVec = POI.createHierarchyVector(fbb, new int[]{hCountry, hCity});

        int historyVec = 0;
        long validFrom = 0;
        if (historicName != null) {
            long t2010 = Instant.parse("2010-01-01T00:00:00Z").getEpochSecond();
            long t2020 = Instant.parse("2020-01-01T00:00:00Z").getEpochSecond();
            validFrom = t2020;

            int histNameOff = Name.createName(fbb, fbb.createString("default"), fbb.createString(historicName));
            int histNamesVec = PoiVersion.createNamesVector(fbb, new int[]{histNameOff});
            int histHCountry = HierarchyItem.createHierarchyItem(
                    fbb, 2, fbb.createString("country"), fbb.createString(countryName), countryOsmId, fbb.createString(countryCode));
            int histHierarchyVec = PoiVersion.createHierarchyVector(fbb, new int[]{histHCountry});

            int vOff = PoiVersion.createPoiVersion(
                    fbb, t2010, t2020, 1, lat, lon,
                    fbb.createString("shop"), fbb.createString("bakery"),
                    histNamesVec, 0, histHierarchyVec, 0);
            historyVec = POI.createHistoryVector(fbb, new int[]{vOff});
        }

        POI.startPOI(fbb);
        POI.addId(fbb, id);
        POI.addLat(fbb, lat);
        POI.addLon(fbb, lon);
        POI.addType(fbb, typeOff);
        POI.addSubtype(fbb, subOff);
        POI.addNames(fbb, namesVec);
        POI.addHierarchy(fbb, hierarchyVec);
        POI.addOsmType(fbb, EntityKey.NODE);
        POI.addValidFrom(fbb, validFrom);
        POI.addValidTo(fbb, 0L);
        POI.addVersion(fbb, historicName != null ? 2 : 1);
        if (historyVec != 0) {
            POI.addHistory(fbb, historyVec);
        }
        int poiOff = POI.endPOI(fbb);
        int poisVec = POIList.createPoisVector(fbb, new int[]{poiOff});
        fbb.finish(POIList.createPOIList(fbb, poisVec));
        return fbb.sizedByteArray();
    }

    private byte[] buildBuildingList(long id, String name,
                                     double minLon, double minLat, double maxLon, double maxLat) {
        FlatBufferBuilder fbb = new FlatBufferBuilder();
        EncodedGeometry encoded = GeometryCodec.encode(polygon(minLon, minLat, maxLon, maxLat));
        int geomData = Geometry.createDataVector(fbb, encoded.data());
        int geomOff = Geometry.createGeometry(fbb, geomData, encoded.format());
        int nameOff = fbb.createString(name);
        int codeOff = fbb.createString("building");
        Building.startBuilding(fbb);
        Building.addId(fbb, id);
        Building.addName(fbb, nameOff);
        Building.addCode(fbb, codeOff);
        Building.addGeometry(fbb, geomOff);
        int bOff = Building.endBuilding(fbb);
        int vec = BuildingList.createBuildingsVector(fbb, new int[]{bOff});
        fbb.finish(BuildingList.createBuildingList(fbb, vec));
        return fbb.sizedByteArray();
    }

    private Polygon polygon(double minLon, double minLat, double maxLon, double maxLat) {
        return GEOMETRY_FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(minLon, minLat),
                new Coordinate(maxLon, minLat),
                new Coordinate(maxLon, maxLat),
                new Coordinate(minLon, maxLat),
                new Coordinate(minLon, minLat)
        });
    }
}
