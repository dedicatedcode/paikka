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
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractCatalog;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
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
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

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
    private ObjectMapper objectMapper;

    @Autowired
    private ExtractCacheManager cacheManager;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @Test
    void extractsRealMonacoDatasetAndServesViaHttpAndConsumer(@TempDir Path consumerDataDir) throws Exception {
        TestHelper.unpack(serverDataDir, "data-monaco.zip");
        refreshServer();

        String baseUrl = "http://localhost:" + port;

        // 1. Discover catalog
        HttpResponse<String> catalogResp = sendGet(baseUrl + "/api/v1/extracts");
        assertThat(catalogResp.statusCode()).isEqualTo(200);
        assertThat(catalogResp.headers().firstValue("Cache-Control")).contains("public, max-age=3600");
        ExtractCatalog catalog = objectMapper.readValue(catalogResp.body(), ExtractCatalog.class);
        assertThat(catalog.dataVersion()).isEqualTo("20260310-051652");
        assertThat(catalog.countries()).extracting(c -> c.code()).contains("MC");

        // 2. GET manifest before build returns 404 not_cached (and does NOT trigger a build)
        HttpResponse<String> uncachedManifest = sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/MC/manifest.json");
        assertThat(uncachedManifest.statusCode()).isEqualTo(404);
        assertThat(uncachedManifest.headers().firstValue("Cache-Control")).contains("no-store");
        assertThat(uncachedManifest.body()).contains("not_cached");

        // 3. Stale dataVersion returns 410 Gone; unknown country returns 404
        assertThat(sendGet(baseUrl + "/api/v1/extracts/19990101-000000/MC/manifest.json").statusCode()).isEqualTo(410);
        assertThat(sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/ZZ/manifest.json").statusCode()).isEqualTo(404);

        // 4. Download via real ExtractDownloader (triggers POST, polls, verifies SHA-256, unpacks)
        ExtractDownloader downloader = new ExtractDownloader(
                objectMapper, httpClient, Duration.ofSeconds(60), Duration.ofMillis(100));
        ExtractDownloader.SyncResult firstSync = downloader.downloadExtracts(baseUrl, List.of("MC"), consumerDataDir);
        assertThat(firstSync.dataVersion()).isEqualTo("20260310-051652");
        assertThat(firstSync.downloadedRegions()).containsExactly("MC");
        assertThat(firstSync.skippedRegions()).isEmpty();

        // 5. Verify immutable cache headers on cached manifest and chunk
        HttpResponse<String> cachedManifestResp = sendGet(baseUrl + "/api/v1/extracts/" + catalog.dataVersion() + "/MC/manifest.json");
        assertThat(cachedManifestResp.statusCode()).isEqualTo(200);
        assertThat(cachedManifestResp.headers().firstValue("Cache-Control"))
                .contains("public, max-age=31536000, immutable");
        assertThat(cachedManifestResp.headers().firstValue("ETag")).isPresent();
        ExtractManifest manifest = objectMapper.readValue(cachedManifestResp.body(), ExtractManifest.class);
        assertThat(manifest.parts()).isNotEmpty();

        HttpResponse<byte[]> partResp = httpClient.send(
                HttpRequest.newBuilder().uri(URI.create(baseUrl + manifest.parts().getFirst().url())).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertThat(partResp.statusCode()).isEqualTo(200);
        assertThat(partResp.headers().firstValue("Cache-Control"))
                .contains("public, max-age=31536000, immutable");
        String partHash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(partResp.body()));
        assertThat(partHash).isEqualTo(manifest.parts().getFirst().sha256());

        // 6. Second sync skips already-up-to-date region
        ExtractDownloader.SyncResult secondSync = downloader.downloadExtracts(baseUrl, List.of("MC"), consumerDataDir);
        assertThat(secondSync.downloadedRegions()).isEmpty();
        assertThat(secondSync.skippedRegions()).containsExactly("MC");

        // 7. Consumer Paikka queries the downloaded extract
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
            assertThat(metadataService.getMetadata().get("regionCode")).isEqualTo("MC");
        } finally {
            consumerStores.close();
        }
    }

    @Test
    void multiCountryExtractRoundTripWithBuildingsHistoryIsolationAndRateLimit(@TempDir Path consumerDataDir) throws Exception {
        String dataVersion = "20261226-120000";
        writeSyntheticMultiCountryPlanet(serverDataDir, dataVersion);
        refreshServer();

        // Previous version's cache directory (if any from another test) must have been purged on reload
        assertThat(cacheManager.getManifest("20260310-051652", "MC")).isEmpty();

        String baseUrl = "http://localhost:" + port;
        ExtractDownloader downloader = new ExtractDownloader(
                objectMapper, httpClient, Duration.ofSeconds(60), Duration.ofMillis(100));

        // Download two countries into one consumer instance
        ExtractDownloader.SyncResult sync = downloader.downloadExtracts(
                baseUrl, List.of("AA", "BB"), consumerDataDir);
        assertThat(sync.downloadedRegions()).containsExactly("AA", "BB");

        // Verify per-IP rate limiting (limit is 3 builds/hour/IP):
        // Already-cached country returns 200 OK and does NOT consume rate limit
        String triggerAaUrl = baseUrl + "/api/v1/extracts/" + dataVersion + "/AA";
        String triggerCcUrl = baseUrl + "/api/v1/extracts/" + dataVersion + "/CC";
        String triggerDdUrl = baseUrl + "/api/v1/extracts/" + dataVersion + "/DD";
        String triggerEeUrl = baseUrl + "/api/v1/extracts/" + dataVersion + "/EE";
        String triggerFfUrl = baseUrl + "/api/v1/extracts/" + dataVersion + "/FF";

        HttpResponse<String> cachedTrigger = sendPost(triggerAaUrl, "198.51.100.42");
        assertThat(cachedTrigger.statusCode()).isEqualTo(200);

        // 3 uncached builds from CF-Connecting-IP 198.51.100.42 succeed; the 4th is rate-limited (429)
        assertThat(sendPost(triggerCcUrl, "198.51.100.42").statusCode()).isIn(200, 202);
        assertThat(sendPost(triggerDdUrl, "198.51.100.42").statusCode()).isIn(200, 202);
        assertThat(sendPost(triggerEeUrl, "198.51.100.42").statusCode()).isIn(200, 202);
        assertThat(sendPost(triggerFfUrl, "198.51.100.42").statusCode()).isEqualTo(429);
        // Cached extract is still accessible even after exhausting build rate limit
        assertThat(sendPost(triggerAaUrl, "198.51.100.42").statusCode()).isEqualTo(200);

        // Verify consumer loads BOTH extracts (AA + BB) with zero root DBs
        assertThat(Files.exists(consumerDataDir.resolve("poi_shards"))).isFalse();
        assertThat(Files.isDirectory(consumerDataDir.resolve("extracts/AA"))).isTrue();
        assertThat(Files.isDirectory(consumerDataDir.resolve("extracts/BB"))).isTrue();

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

            // Query in AA (modern + building enhancement)
            List<POIResponse> aaResults = geocodingService.findNearbyPOIs(
                    48.1005, 10.1005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(aaResults).hasSize(1);
            assertThat(aaResults.getFirst().getDisplayName()).isEqualTo("Alpha Modern Cafe");
            assertThat(aaResults.getFirst().getBoundary()).isNotNull(); // enhanced from buildings_shards!

            // Query in AA at historical date (2012-01-01)
            long epoch2012 = Instant.parse("2012-01-01T00:00:00Z").getEpochSecond();
            List<POIResponse> aaHistory = geocodingService.findNearbyPOIs(
                    48.1005, 10.1005, "en", 5, epoch2012, HistoryMode.SUMMARY, 3);
            assertThat(aaHistory).hasSize(1);
            assertThat(aaHistory.getFirst().getDisplayName()).isEqualTo("Alpha Historic Bakery");

            // Query in BB (modern + building enhancement)
            List<POIResponse> bbResults = geocodingService.findNearbyPOIs(
                    52.1005, 13.1005, "en", 5, null, HistoryMode.NONE, 3);
            assertThat(bbResults).hasSize(1);
            assertThat(bbResults.getFirst().getDisplayName()).isEqualTo("Beta Tech Hub");
            assertThat(bbResults.getFirst().getBoundary()).isNotNull();

            // Both countries' boundaries are served
            assertThat(boundaryService.getBoundaryGeometry(1001L, null)).isNotNull();
            assertThat(boundaryService.getBoundaryGeometry(1002L, null)).isNotNull();
            assertThat(boundaryService.getBoundaryGeometry(2001L, null)).isNotNull();
            assertThat(boundaryService.getBoundaryGeometry(2002L, null)).isNotNull();

            // Metadata exposes both loaded regions and version
            assertThat(metadataService.isDataVersionLoaded(dataVersion)).isTrue();
            assertThat(metadataService.isDataVersionLoaded("stale-version")).isFalse();
            assertThat(metadataService.isHistoryAvailable()).isTrue();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> regions = (List<Map<String, Object>>) metadataService.getMetadata().get("regions");
            assertThat(regions).hasSize(2);
            assertThat(regions).extracting(r -> r.get("code")).containsExactlyInAnyOrder("AA", "BB");
        } finally {
            consumerStores.close();
        }

        // Verify boundary isolation: AA extract alone has 1001/1002 and does NOT have BB's 2001/2002
        PaikkaConfiguration aaOnlyConfig = newConsumerConfig(consumerDataDir.resolve("extracts/AA"));
        DataStoreManager aaOnlyStores = new DataStoreManager(aaOnlyConfig, objectMapper);
        try {
            BoundaryService aaBoundaryService = new BoundaryService(aaOnlyStores);
            assertThat(aaBoundaryService.getBoundaryGeometry(1001L, null)).isNotNull();
            assertThat(aaBoundaryService.getBoundaryGeometry(1002L, null)).isNotNull();
            assertThatThrownBy(() -> aaBoundaryService.getBoundaryGeometry(2001L, null))
                    .isInstanceOf(POINotFoundException.class);
            assertThatThrownBy(() -> aaBoundaryService.getBoundaryGeometry(2002L, null))
                    .isInstanceOf(POINotFoundException.class);
        } finally {
            aaOnlyStores.close();
        }
    }

    @Test
    void multiPartChunkedDownloadReassemblesAcrossChunkBoundaries(@TempDir Path consumerDataDir) throws Exception {
        // Build a country whose compressed SST exceeds 2 MB so chunk-size-mb=1 produces 3+ chunks
        String dataVersion = "20261226-130000";
        writeLargeSingleCountryDataset(serverDataDir, dataVersion);
        refreshServer();

        String baseUrl = "http://localhost:" + port;
        ExtractDownloader downloader = new ExtractDownloader(
                objectMapper, httpClient, Duration.ofSeconds(60), Duration.ofMillis(100));

        // Use a dedicated client IP header? ExtractDownloader uses loopback, which may have used quota
        // in other test methods if builds-per-ip-per-hour is small — bump builds-per-ip-per-hour or trigger via CF IP first
        HttpResponse<String> trigger = sendPost(baseUrl + "/api/v1/extracts/" + dataVersion + "/MM", "198.51.100.99");
        assertThat(trigger.statusCode()).isIn(200, 202);

        ExtractDownloader.SyncResult result = downloader.downloadExtracts(baseUrl, List.of("MM"), consumerDataDir);
        assertThat(result.downloadedRegions()).containsExactly("MM");

        HttpResponse<String> manifestResp = sendGet(baseUrl + "/api/v1/extracts/" + dataVersion + "/MM/manifest.json");
        assertThat(manifestResp.statusCode()).isEqualTo(200);
        ExtractManifest manifest = objectMapper.readValue(manifestResp.body(), ExtractManifest.class);
        assertThat(manifest.parts().size()).isGreaterThanOrEqualTo(3);

        // Verify the unpacked multi-part RocksDB serves queries cleanly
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

    private void writeLargeSingleCountryDataset(Path dir, String dataVersion) throws Exception {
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

            // Populate >2.5 MB of incompressible valid BuildingList FlatBuffers inside MM's covering
            // so even ZSTD-compressed SSTs span >= 3 chunks of 1 MB each.
            java.util.Random rng = new java.util.Random(42L);
            for (int i = 0; i < 60; i++) {
                double lat = 49.02 + (i / 10) * 0.025;
                double lon = 11.02 + (i % 10) * 0.015;
                long bShard = s2.getShardId(lat, lon);
                byte[] randomBytes = new byte[36 * 1024];
                rng.nextBytes(randomBytes);
                String randomName = java.util.Base64.getEncoder().encodeToString(randomBytes);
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

    private void writeSyntheticMultiCountryPlanet(Path dir, String dataVersion) throws Exception {
        ExtractCacheManager.deleteRecursively(dir);
        Files.createDirectories(dir);
        RocksDB.loadLibrary();
        S2Helper s2 = new S2Helper();

        try (Options opts = new Options().setCreateIfMissing(true);
             RocksDB poiDb = RocksDB.open(opts, dir.resolve("poi_shards").toString());
             RocksDB buildingsDb = RocksDB.open(opts, dir.resolve("buildings_shards").toString());
             RocksDB boundariesDb = RocksDB.open(opts, dir.resolve("boundaries").toString())) {

            // Country AA + sub-boundary
            boundariesDb.put(s2.longToByteArray(1001L), buildBoundary(1001L, 2, "Alpha", "AA", 10.0, 48.0, 10.2, 48.2));
            boundariesDb.put(s2.longToByteArray(1002L), buildBoundary(1002L, 8, "Alpha City", "", 10.05, 48.05, 10.15, 48.15));

            // Country BB + sub-boundary
            boundariesDb.put(s2.longToByteArray(2001L), buildBoundary(2001L, 2, "Beta", "BB", 13.0, 52.0, 13.2, 52.2));
            boundariesDb.put(s2.longToByteArray(2002L), buildBoundary(2002L, 8, "Beta City", "", 13.05, 52.05, 13.15, 52.15));

            // Countries CC, DD, EE, FF (for rate limit tests)
            boundariesDb.put(s2.longToByteArray(3001L), buildBoundary(3001L, 2, "Gamma", "CC", 16.0, 46.0, 16.2, 46.2));
            boundariesDb.put(s2.longToByteArray(4001L), buildBoundary(4001L, 2, "Delta", "DD", 19.0, 44.0, 19.2, 44.2));
            boundariesDb.put(s2.longToByteArray(5001L), buildBoundary(5001L, 2, "Epsilon", "EE", 22.0, 42.0, 22.2, 42.2));
            boundariesDb.put(s2.longToByteArray(6001L), buildBoundary(6001L, 2, "Zeta", "FF", 25.0, 40.0, 25.2, 40.2));

            // POI + Building in AA (with history)
            long aaShard = s2.getShardId(48.1005, 10.1005);
            poiDb.put(s2.longToByteArray(aaShard), buildPoiListWithHistory(
                    50001L, 48.1005f, 10.1005f, "Alpha Modern Cafe", "Alpha Historic Bakery",
                    1001L, "AA", "Alpha", 1002L, "Alpha City"));
            buildingsDb.put(s2.longToByteArray(aaShard), buildBuildingList(
                    60001L, "commercial", 10.1000, 48.1000, 10.1010, 48.1010));

            // POI + Building in BB
            long bbShard = s2.getShardId(52.1005, 13.1005);
            poiDb.put(s2.longToByteArray(bbShard), buildPoiListWithHistory(
                    50002L, 52.1005f, 13.1005f, "Beta Tech Hub", null,
                    2001L, "BB", "Beta", 2002L, "Beta City"));
            buildingsDb.put(s2.longToByteArray(bbShard), buildBuildingList(
                    60002L, "office", 13.1000, 52.1000, 13.1010, 52.1010));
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
        org.locationtech.jts.geom.Geometry poly = polygon(minLon, minLat, maxLon, maxLat);
        EncodedGeometry encoded = GeometryCodec.encode(poly);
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

    private org.locationtech.jts.geom.Geometry polygon(double minLon, double minLat, double maxLon, double maxLat) {
        return GEOMETRY_FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(minLon, minLat),
                new Coordinate(maxLon, minLat),
                new Coordinate(maxLon, maxLat),
                new Coordinate(minLon, maxLat),
                new Coordinate(minLon, minLat)
        });
    }
}
