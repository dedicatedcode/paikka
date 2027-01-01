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
 * You should have received a copy of the GNU Affero General Public License
 * along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.Name;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

import com.dedicatedcode.paikka.service.history.HistoryMode;

@Configuration
@ConfigurationProperties(prefix = "paikka")
public class PaikkaConfiguration {
    
    private String dataDir = "./data";

    private String statsDbPath = "./data/stats.db";
    @Name("import")
    private ImportConfiguration importConfiguration = new ImportConfiguration();
    @Name("query")
    private QueryConfiguration queryConfiguration = new QueryConfiguration();
    @Name("simplification")
    private SimplificationConfiguration simplificationConfiguration = new SimplificationConfiguration();
    @Name("rocksdb")
    private RocksDbConfiguration rocksDbConfiguration = new RocksDbConfiguration();
    @Name("extracts")
    private ExtractsConfiguration extractsConfiguration = new ExtractsConfiguration();

    public ImportConfiguration getImportConfiguration() {
        return importConfiguration;
    }

    public void setImportConfiguration(ImportConfiguration importConfiguration) {
        this.importConfiguration = importConfiguration;
    }

    public QueryConfiguration getQueryConfiguration() {
        return queryConfiguration;
    }

    public void setQueryConfiguration(QueryConfiguration queryConfiguration) {
        this.queryConfiguration = queryConfiguration;
    }

    public String getDataDir() {
        return dataDir;
    }
    
    public void setDataDir(String dataDir) {
        this.dataDir = dataDir;
    }

    public String getStatsDbPath() {
        return statsDbPath;
    }
    
    public void setStatsDbPath(String statsDbPath) {
        this.statsDbPath = statsDbPath;
    }

    public SimplificationConfiguration getSimplificationConfiguration() {
        return simplificationConfiguration;
    }

    public void setSimplificationConfiguration(SimplificationConfiguration simplificationConfiguration) {
        this.simplificationConfiguration = simplificationConfiguration;
    }

    public RocksDbConfiguration getRocksDbConfiguration() {
        return rocksDbConfiguration;
    }

    public void setRocksDbConfiguration(RocksDbConfiguration rocksDbConfiguration) {
        this.rocksDbConfiguration = rocksDbConfiguration;
    }

    public ExtractsConfiguration getExtractsConfiguration() {
        return extractsConfiguration;
    }

    public void setExtractsConfiguration(ExtractsConfiguration extractsConfiguration) {
        this.extractsConfiguration = extractsConfiguration;
    }

    public static class ImportConfiguration {

        private int threads = Math.max(1, Runtime.getRuntime().availableProcessors() / 2);
        private int chunkSize = 500_000;

        /**
         * Store inline historical timelines for POIs, buildings and boundaries.
         */
        private boolean historyEnabled = false;

        /**
         * Maximum significant states stored per entity. 0 means unlimited.
         */
        private int historyMaxEntries = 0;

        /**
         * Geometry changes above this tolerance (degrees) are significant.
         */
        private double historyGeometryTolerance = 0.000001;

        /**
         * A point POI must move at least this many meters to create a new state.
         */
        private double historyNodeMoveThresholdMeters = 10.0;

        /**
         * Admin boundaries are rebuilt (expensive geometry) at most this often per boundary.
         * Boundaries rarely change, so a ~1-year cadence keeps real historical states (renames,
         * boundary adjustments, deletions) while avoiding per-event polygon builds. Defaults to
         * one year.
         */
        private long boundaryHistoryCheckpointIntervalSeconds = 31_536_000L;

        public long getBoundaryHistoryCheckpointIntervalSeconds() {
            return boundaryHistoryCheckpointIntervalSeconds;
        }

        public void setBoundaryHistoryCheckpointIntervalSeconds(long boundaryHistoryCheckpointIntervalSeconds) {
            this.boundaryHistoryCheckpointIntervalSeconds = Math.max(1, boundaryHistoryCheckpointIntervalSeconds);
        }

        public int getThreads() {
            return threads;
        }

        public void setThreads(int threads) {
            this.threads = threads;
        }

        public int getChunkSize() {
            return chunkSize;
        }

        public void setChunkSize(int chunkSize) {
            this.chunkSize = chunkSize;
        }

        public boolean isHistoryEnabled() {
            return historyEnabled;
        }

        public void setHistoryEnabled(boolean historyEnabled) {
            this.historyEnabled = historyEnabled;
        }

        public int getHistoryMaxEntries() {
            return historyMaxEntries;
        }

        public void setHistoryMaxEntries(int historyMaxEntries) {
            this.historyMaxEntries = Math.max(0, historyMaxEntries);
        }

        public double getHistoryGeometryTolerance() {
            return historyGeometryTolerance;
        }

        public void setHistoryGeometryTolerance(double historyGeometryTolerance) {
            this.historyGeometryTolerance = Math.max(0, historyGeometryTolerance);
        }

        public double getHistoryNodeMoveThresholdMeters() {
            return historyNodeMoveThresholdMeters;
        }

        public void setHistoryNodeMoveThresholdMeters(double historyNodeMoveThresholdMeters) {
            this.historyNodeMoveThresholdMeters = Math.max(0, historyNodeMoveThresholdMeters);
        }

    }

    public static class SimplificationConfiguration {
        private double continentTolerance;
        private double countryTolerance;
        private double stateTolerance;
        private double poiTolerance;
        private double defaultTolerance;

        public double getContinentTolerance() {
            return continentTolerance;
        }

        public void setContinentTolerance(double continentTolerance) {
            this.continentTolerance = continentTolerance;
        }

        public double getCountryTolerance() {
            return countryTolerance;
        }

        public void setCountryTolerance(double countryTolerance) {
            this.countryTolerance = countryTolerance;
        }

        public double getStateTolerance() {
            return stateTolerance;
        }

        public void setStateTolerance(double stateTolerance) {
            this.stateTolerance = stateTolerance;
        }

        public double getPoiTolerance() {
            return poiTolerance;
        }

        public void setPoiTolerance(double poiTolerance) {
            this.poiTolerance = poiTolerance;
        }

        public double getDefaultTolerance() {
            return defaultTolerance;
        }

        public void setDefaultTolerance(double defaultTolerance) {
            this.defaultTolerance = defaultTolerance;
        }
    }

    public static class RocksDbConfiguration {

        private long poiBlockCacheSizeMb = 768;
        private long buildingsBlockCacheSizeMb = 1024;
        private long boundariesBlockCacheSizeMb = 256;

        public long getPoiBlockCacheSizeMb() {
            return poiBlockCacheSizeMb;
        }

        public void setPoiBlockCacheSizeMb(long poiBlockCacheSizeMb) {
            this.poiBlockCacheSizeMb = Math.max(8, poiBlockCacheSizeMb);
        }

        public long getBuildingsBlockCacheSizeMb() {
            return buildingsBlockCacheSizeMb;
        }

        public void setBuildingsBlockCacheSizeMb(long buildingsBlockCacheSizeMb) {
            this.buildingsBlockCacheSizeMb = Math.max(8, buildingsBlockCacheSizeMb);
        }

        public long getBoundariesBlockCacheSizeMb() {
            return boundariesBlockCacheSizeMb;
        }

        public void setBoundariesBlockCacheSizeMb(long boundariesBlockCacheSizeMb) {
            this.boundariesBlockCacheSizeMb = Math.max(8, boundariesBlockCacheSizeMb);
        }
    }

    public static class QueryConfiguration {

        /**
         * Maximum number of results to return from reverse geocoding queries at most.
         */
        private int maxResults = 10;
        /**
         * Default number of results to return from reverse geocoding queries when now limit is given.
         */
        private int defaultResults = 10;

        /**
         * Default number of unnamed buildings within nearby-building-radius-km to include in results.
         */
        private int defaultUnnamedBuildings = 3;

        /**
         * Maximum number of unnamed buildings within nearby-building-radius-km allowed per query.
         */
        private int maxUnnamedBuildings = 5;

        /**
         * Maximum distance in kilometers for unnamed buildings to be included alongside named/addressed POIs.
         */
        private double nearbyBuildingRadiusKm = 0.05;

        /**
         * Base URL for the application, used for generating absolute URLs in responses.
         */
        private String baseUrl = "http://localhost:8080";

        /**
         * Maximum number of building shards kept in one request's lookup context.
         */
        private int buildingIndexMaxShards = 64;

        /**
         * Maximum estimated bytes kept in one request's building lookup context.
         */
        private long buildingIndexMaxBytes = 16L * 1024 * 1024;

        /**
         * Queries taking at least this long are logged with phase timings.
         */
        private long slowQueryThresholdMs = 200;

        /**
         * Server-wide switch for date snapshot and history mode queries.
         */
        private boolean historyEnabled = true;

        /**
         * Default history mode when the client does not send the history parameter.
         */
        private HistoryMode historyDefaultMode = HistoryMode.NONE;

        /**
         * Maximum history entries serialized into one result.
         */
        private int historyMaxEntries = 50;

        /**
         * Intervals shorter than this are folded into the following state when
         * history=merged is requested. Stored timelines are not changed.
         */
        private long historyMergeThresholdSeconds = 60;

        public int getMaxResults() {
            return maxResults;
        }

        public void setMaxResults(int maxResults) {
            this.maxResults = Math.max(1, maxResults);
        }

        public int getDefaultResults() {
            return defaultResults;
        }

        public void setDefaultResults(int defaultResults) {
            this.defaultResults = Math.max(1, defaultResults);
        }

        public int getDefaultUnnamedBuildings() {
            return defaultUnnamedBuildings;
        }

        public void setDefaultUnnamedBuildings(int defaultUnnamedBuildings) {
            this.defaultUnnamedBuildings = Math.max(0, defaultUnnamedBuildings);
        }

        public int getMaxUnnamedBuildings() {
            return maxUnnamedBuildings;
        }

        public void setMaxUnnamedBuildings(int maxUnnamedBuildings) {
            this.maxUnnamedBuildings = Math.max(0, maxUnnamedBuildings);
        }

        public double getNearbyBuildingRadiusKm() {
            return nearbyBuildingRadiusKm;
        }

        public void setNearbyBuildingRadiusKm(double nearbyBuildingRadiusKm) {
            this.nearbyBuildingRadiusKm = Math.max(0.0, nearbyBuildingRadiusKm);
        }

        public String getBaseUrl() {
            return baseUrl;
        }

        public void setBaseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
        }

        public int getBuildingIndexMaxShards() {
            return buildingIndexMaxShards;
        }

        public void setBuildingIndexMaxShards(int buildingIndexMaxShards) {
            this.buildingIndexMaxShards = Math.max(1, buildingIndexMaxShards);
        }

        public long getBuildingIndexMaxBytes() {
            return buildingIndexMaxBytes;
        }

        public void setBuildingIndexMaxBytes(long buildingIndexMaxBytes) {
            this.buildingIndexMaxBytes = Math.max(1024 * 1024, buildingIndexMaxBytes);
        }

        public long getSlowQueryThresholdMs() {
            return slowQueryThresholdMs;
        }

        public void setSlowQueryThresholdMs(long slowQueryThresholdMs) {
            this.slowQueryThresholdMs = Math.max(0, slowQueryThresholdMs);
        }

        public boolean isHistoryEnabled() {
            return historyEnabled;
        }

        public void setHistoryEnabled(boolean historyEnabled) {
            this.historyEnabled = historyEnabled;
        }

        public HistoryMode getHistoryDefaultMode() {
            return historyDefaultMode;
        }

        public void setHistoryDefaultMode(HistoryMode historyDefaultMode) {
            this.historyDefaultMode = historyDefaultMode == null ? HistoryMode.NONE : historyDefaultMode;
        }

        public int getHistoryMaxEntries() {
            return historyMaxEntries;
        }

        public void setHistoryMaxEntries(int historyMaxEntries) {
            this.historyMaxEntries = Math.max(1, historyMaxEntries);
        }

        public long getHistoryMergeThresholdSeconds() {
            return historyMergeThresholdSeconds;
        }

        public void setHistoryMergeThresholdSeconds(long historyMergeThresholdSeconds) {
            this.historyMergeThresholdSeconds = Math.max(0, historyMergeThresholdSeconds);
        }
    }

    public static class ExtractsConfiguration {

        private boolean enabled = false;
        private String cacheDir = "./extract-cache";
        private long maxCacheSizeGb = 20;
        private int chunkSizeMb = 64;
        private int maxQueueSize = 32;
        private int buildsPerIpPerHour = 60;
        private boolean trustCloudflareIp = false;
        private double maxCoveringAreaKm2 = 5_000_000.0;
        private double minSubdivisionAreaKm2 = 10_000.0;
        private double minSubdivisionCoverageRatio = 0.5;
        @Name("sync")
        private SyncConfiguration sync = new SyncConfiguration();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getCacheDir() {
            return cacheDir;
        }

        public void setCacheDir(String cacheDir) {
            this.cacheDir = cacheDir;
        }

        public long getMaxCacheSizeGb() {
            return maxCacheSizeGb;
        }

        public void setMaxCacheSizeGb(long maxCacheSizeGb) {
            this.maxCacheSizeGb = Math.max(1, maxCacheSizeGb);
        }

        public int getChunkSizeMb() {
            return chunkSizeMb;
        }

        public void setChunkSizeMb(int chunkSizeMb) {
            this.chunkSizeMb = Math.clamp(chunkSizeMb, 1, 256);
        }

        public int getMaxQueueSize() {
            return maxQueueSize;
        }

        public void setMaxQueueSize(int maxQueueSize) {
            this.maxQueueSize = Math.max(1, maxQueueSize);
        }

        public int getBuildsPerIpPerHour() {
            return buildsPerIpPerHour;
        }

        public void setBuildsPerIpPerHour(int buildsPerIpPerHour) {
            this.buildsPerIpPerHour = Math.max(1, buildsPerIpPerHour);
        }

        public boolean isTrustCloudflareIp() {
            return trustCloudflareIp;
        }

        public void setTrustCloudflareIp(boolean trustCloudflareIp) {
            this.trustCloudflareIp = trustCloudflareIp;
        }

        public double getMaxCoveringAreaKm2() {
            return maxCoveringAreaKm2;
        }

        public void setMaxCoveringAreaKm2(double maxCoveringAreaKm2) {
            this.maxCoveringAreaKm2 = Math.max(1.0, maxCoveringAreaKm2);
        }

        public double getMinSubdivisionAreaKm2() {
            return minSubdivisionAreaKm2;
        }

        public void setMinSubdivisionAreaKm2(double minSubdivisionAreaKm2) {
            this.minSubdivisionAreaKm2 = Math.max(0.0, minSubdivisionAreaKm2);
        }

        public double getMinSubdivisionCoverageRatio() {
            return minSubdivisionCoverageRatio;
        }

        public void setMinSubdivisionCoverageRatio(double minSubdivisionCoverageRatio) {
            this.minSubdivisionCoverageRatio = Math.clamp(minSubdivisionCoverageRatio, 0.0, 1.0);
        }

        public SyncConfiguration getSync() {
            return sync;
        }

        public void setSync(SyncConfiguration sync) {
            this.sync = sync == null ? new SyncConfiguration() : sync;
        }
    }

    public static class SyncConfiguration {

        private String sourceUrl = "";
        private List<String> regions = new ArrayList<>();

        public String getSourceUrl() {
            return sourceUrl;
        }

        public void setSourceUrl(String sourceUrl) {
            this.sourceUrl = sourceUrl == null ? "" : sourceUrl.trim();
        }

        public List<String> getRegions() {
            return regions;
        }

        public void setRegions(List<String> regions) {
            this.regions = regions == null ? new ArrayList<>() : new ArrayList<>(regions);
        }

        public boolean isConfigured() {
            return !sourceUrl.isBlank() && regions.stream().anyMatch(r -> r != null && !r.isBlank());
        }
    }
}
