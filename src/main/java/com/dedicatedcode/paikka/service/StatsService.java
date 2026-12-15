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

package com.dedicatedcode.paikka.service;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.dto.StatsAggregationResponse;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.File;
import java.sql.*;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class StatsService {
    
    private static final Logger logger = LoggerFactory.getLogger(StatsService.class);
    
    private final PaikkaConfiguration config;
    private final ObjectMapper objectMapper;
    private final Queue<StatsRecord> pendingStats = new ConcurrentLinkedQueue<>();
    private final Map<LocationKey, Long> pendingLocations = new ConcurrentHashMap<>();
    private final Object dbLock = new Object();
    
    private Connection connection;
    
    public StatsService(PaikkaConfiguration config) {
        this.config = config;
        this.objectMapper = new ObjectMapper();
    }
    
    @PostConstruct
    public void initialize() {
        try {
            initializeDatabase();
            logger.info("Stats service initialized with database at: {}", config.getStatsDbPath());
        } catch (Exception e) {
            logger.error("Failed to initialize stats service", e);
        }
    }
    
    @PreDestroy
    public void cleanup() {
        try {
            flushPendingStats();
            synchronized (dbLock) {
                if (connection != null && !connection.isClosed()) {
                    connection.close();
                }
            }
        } catch (SQLException e) {
            logger.error("Error closing stats database connection", e);
        }
    }
    
    private void initializeDatabase() throws SQLException {
        if (config.getStatsDbPath().equals("memory")) {
            connection = DriverManager.getConnection("jdbc:sqlite::memory:");
        } else {
            File dbFile = new File(config.getStatsDbPath());
            dbFile.getParentFile().mkdirs();
            String url = "jdbc:sqlite:" + config.getStatsDbPath();
            connection = DriverManager.getConnection(url);
        }

        synchronized (dbLock) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("PRAGMA busy_timeout = 5000");
                stmt.execute("PRAGMA synchronous = NORMAL");
                if (!config.getStatsDbPath().equals("memory")) {
                    try (ResultSet rs = stmt.executeQuery("PRAGMA journal_mode = WAL")) {
                        if (rs.next()) {
                            logger.info("Stats database journal mode: {}", rs.getString(1));
                        }
                    }
                }
            } catch (SQLException e) {
                logger.warn("Failed to apply SQLite performance pragmas: {}", e.getMessage());
            }
        }

        // Create table if not exists
        String createTableSQL = """
            CREATE TABLE IF NOT EXISTS query_stats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                endpoint VARCHAR(100),
                parameters TEXT,
                response_time_ms INTEGER,
                result_count INTEGER,
                date_only DATE,
                hour_bucket INTEGER,
                status_code INTEGER
            )
            """;
        
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(createTableSQL);
            
            // Add status_code column if it doesn't exist (for existing databases)
            try {
                stmt.execute("ALTER TABLE query_stats ADD COLUMN status_code INTEGER DEFAULT 200");
            } catch (SQLException e) {
                // Column already exists, ignore
                logger.debug("status_code column already exists or could not be added: {}", e.getMessage());
            }
            
            // Create indexes
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_stats_date ON query_stats(date_only)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_stats_endpoint_date ON query_stats(endpoint, date_only)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_stats_hour ON query_stats(date_only, hour_bucket)");
        }
        
        // Create location stats table
        String createLocationTableSQL = """
            CREATE TABLE IF NOT EXISTS location_stats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                rounded_lat REAL NOT NULL,
                rounded_lon REAL NOT NULL,
                query_count INTEGER DEFAULT 1,
                last_queried DATETIME DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(rounded_lat, rounded_lon)
            )
            """;
        
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(createLocationTableSQL);
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_location_coords ON location_stats(rounded_lat, rounded_lon)");
        }
    }
    
    @Async
    public void recordQuery(String endpoint, Map<String, String> sortedParams,
                            long responseTimeMs, int resultCount, int statusCode) {
        try {
            String parametersJson = objectMapper.writeValueAsString(sortedParams);
            LocalDateTime now = LocalDateTime.now();
            
            StatsRecord record = new StatsRecord(
                endpoint,
                parametersJson,
                responseTimeMs,
                resultCount,
                now.toLocalDate(),
                now.getHour(),
                statusCode
            );
            
            pendingStats.offer(record);
            
            if ("/api/v1/reverse".equals(endpoint) && sortedParams.containsKey("lat") && sortedParams.containsKey("lon")) {
                try {
                    double lat = Double.parseDouble(sortedParams.get("lat"));
                    double lon = Double.parseDouble(sortedParams.get("lon"));
                    queueLocation(lat, lon);
                } catch (NumberFormatException e) {
                    logger.debug("Invalid lat/lon parameters for location tracking: {}", e.getMessage());
                }
            }
            
        } catch (JsonProcessingException e) {
            logger.error("Failed to serialize parameters for stats", e);
        } catch (Exception e) {
            logger.error("Failed to record query stats", e);
        }
    }
    
    private void queueLocation(double lat, double lon) {
        // Round coordinates to ~50km precision (approximately 0.5 degrees).
        // Location updates are accumulated in memory and written together with the
        // next stats flush instead of issuing a synchronous SQLite write per query.
        LocationKey key = new LocationKey(Math.round(lat * 2.0), Math.round(lon * 2.0));
        synchronized (pendingLocations) {
            pendingLocations.merge(key, 1L, Long::sum);
        }
    }

    @Scheduled(cron = "${paikka.stats-db.flush}") // Every 10 seconds
    public void flushPendingStats() {
        if (connection == null || (pendingStats.isEmpty() && pendingLocations.isEmpty())) {
            return;
        }
        synchronized (pendingStats) {

            List<StatsRecord> batch = new ArrayList<>();
            StatsRecord record;
            while ((record = pendingStats.poll()) != null && batch.size() < 1000) {
                batch.add(record);
            }

            List<LocationDelta> locationBatch = new ArrayList<>();
            synchronized (pendingLocations) {
                for (Map.Entry<LocationKey, Long> entry : pendingLocations.entrySet()) {
                    locationBatch.add(new LocationDelta(entry.getKey(), entry.getValue()));
                }
                pendingLocations.clear();
            }

            if (batch.isEmpty() && locationBatch.isEmpty()) {
                return;
            }

            String insertSQL = """
                    INSERT INTO query_stats (endpoint, parameters, response_time_ms, result_count, 
                                           date_only, hour_bucket, status_code) 
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """;
            String upsertLocationSQL = """
                    INSERT INTO location_stats (rounded_lat, rounded_lon, query_count, last_queried)
                    VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                    ON CONFLICT(rounded_lat, rounded_lon)
                    DO UPDATE SET
                        query_count = query_count + excluded.query_count,
                        last_queried = CURRENT_TIMESTAMP
                    """;

            synchronized (dbLock) {
                boolean originalAutoCommit = true;
                try {
                    if (connection.isClosed()) {
                        throw new SQLException("Stats database connection is closed");
                    }
                    originalAutoCommit = connection.getAutoCommit();
                    connection.setAutoCommit(false);

                    if (!batch.isEmpty()) {
                        try (PreparedStatement pstmt = connection.prepareStatement(insertSQL)) {
                            for (StatsRecord statsRecord : batch) {
                                pstmt.setString(1, statsRecord.endpoint);
                                pstmt.setString(2, statsRecord.parametersJson);
                                pstmt.setLong(3, statsRecord.responseTimeMs);
                                pstmt.setInt(4, statsRecord.resultCount);
                                pstmt.setString(5, statsRecord.dateOnly.toString());
                                pstmt.setInt(6, statsRecord.hourBucket);
                                pstmt.setInt(7, statsRecord.statusCode);
                                pstmt.addBatch();
                            }
                            pstmt.executeBatch();
                        }
                    }

                    if (!locationBatch.isEmpty()) {
                        try (PreparedStatement pstmt = connection.prepareStatement(upsertLocationSQL)) {
                            for (LocationDelta delta : locationBatch) {
                                pstmt.setDouble(1, delta.key().latHalf() / 2.0);
                                pstmt.setDouble(2, delta.key().lonHalf() / 2.0);
                                pstmt.setLong(3, delta.count());
                                pstmt.addBatch();
                            }
                            pstmt.executeBatch();
                        }
                    }

                    connection.commit();
                    logger.debug("Flushed {} stats records and {} location updates to database",
                            batch.size(), locationBatch.size());
                } catch (SQLException e) {
                    logger.error("Failed to flush stats to database", e);
                    try {
                        connection.rollback();
                    } catch (SQLException rollbackException) {
                        logger.debug("Failed to roll back stats transaction", rollbackException);
                    }
                    // Re-add failed records to their queues
                    batch.forEach(pendingStats::offer);
                    if (!locationBatch.isEmpty()) {
                        synchronized (pendingLocations) {
                            for (LocationDelta delta : locationBatch) {
                                pendingLocations.merge(delta.key(), delta.count(), Long::sum);
                            }
                        }
                    }
                } finally {
                    try {
                        connection.setAutoCommit(originalAutoCommit);
                    } catch (SQLException e) {
                        logger.debug("Failed to restore stats database auto-commit", e);
                    }
                }
            }
        }

    }
    
    public List<StatsAggregationResponse> getDailyStats(LocalDate startDate, LocalDate endDate, String endpoint) {
        String sql = """
            SELECT date_only, COUNT(*) as query_count, 
                   AVG(response_time_ms) as avg_response_time,
                   AVG(result_count) as avg_result_count,
                   MAX(response_time_ms) as max_response_time,
                   MIN(response_time_ms) as min_response_time,
                   SUM(CASE WHEN status_code >= 200 AND status_code < 300 THEN 1 ELSE 0 END) as success_count,
                   SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as error_count
            FROM query_stats 
            WHERE date_only BETWEEN ? AND ?
            """ + (endpoint != null && !endpoint.isEmpty() ? " AND endpoint = ?" : "") + """
            GROUP BY date_only
            ORDER BY date_only
            """;
        
        List<StatsAggregationResponse> results = new ArrayList<>();
        
        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
                pstmt.setString(1, startDate.toString());
                pstmt.setString(2, endDate.toString());
                if (endpoint != null && !endpoint.isEmpty()) {
                    pstmt.setString(3, endpoint);
                }
                
                try (ResultSet rs = pstmt.executeQuery()) {
                    while (rs.next()) {
                        results.add(new StatsAggregationResponse(
                            LocalDate.parse(rs.getString("date_only")),
                            null,
                            rs.getLong("query_count"),
                            rs.getDouble("avg_response_time"),
                            rs.getDouble("avg_result_count"),
                            rs.getLong("max_response_time"),
                            rs.getLong("min_response_time"),
                            rs.getLong("success_count"),
                            rs.getLong("error_count")
                        ));
                    }
                }
            } catch (SQLException e) {
                logger.error("Failed to retrieve daily stats", e);
            }
        }
        
        return results;
    }
    
    public List<StatsAggregationResponse> getHourlyStats(LocalDate startDate, LocalDate endDate, String endpoint) {
        String sql = """
            SELECT date_only, hour_bucket, COUNT(*) as query_count, 
                   AVG(response_time_ms) as avg_response_time,
                   AVG(result_count) as avg_result_count,
                   MAX(response_time_ms) as max_response_time,
                   MIN(response_time_ms) as min_response_time,
                   SUM(CASE WHEN status_code >= 200 AND status_code < 300 THEN 1 ELSE 0 END) as success_count,
                   SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as error_count
            FROM query_stats 
            WHERE date_only BETWEEN ? AND ?
            """ + (endpoint != null && !endpoint.isEmpty() ? " AND endpoint = ?" : "") + """
            GROUP BY date_only, hour_bucket
            ORDER BY date_only, hour_bucket
            """;
        
        List<StatsAggregationResponse> results = new ArrayList<>();
        
        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
                pstmt.setString(1, startDate.toString());
                pstmt.setString(2, endDate.toString());
                if (endpoint != null && !endpoint.isEmpty()) {
                    pstmt.setString(3, endpoint);
                }
                
                try (ResultSet rs = pstmt.executeQuery()) {
                    while (rs.next()) {
                        results.add(new StatsAggregationResponse(
                            LocalDate.parse(rs.getString("date_only")),
                            rs.getInt("hour_bucket"),
                            rs.getLong("query_count"),
                            rs.getDouble("avg_response_time"),
                            rs.getDouble("avg_result_count"),
                            rs.getLong("max_response_time"),
                            rs.getLong("min_response_time"),
                            rs.getLong("success_count"),
                            rs.getLong("error_count")
                        ));
                    }
                }
            } catch (SQLException e) {
                logger.error("Failed to retrieve hourly stats", e);
            }
        }
        
        return results;
    }
    
    public SummaryStatsResponse getSummaryStats() {
        LocalDate today = LocalDate.now();
        String sql = """
            SELECT COUNT(*) AS total_queries,
                   SUM(CASE WHEN date_only = ? THEN 1 ELSE 0 END) AS queries_today,
                   SUM(CASE WHEN date_only >= ? THEN 1 ELSE 0 END) AS queries_last_7_days,
                   SUM(CASE WHEN date_only >= ? THEN 1 ELSE 0 END) AS queries_last_30_days,
                   COUNT(DISTINCT CASE WHEN date_only >= ? THEN date_only END) AS active_days_last_30,
                   AVG(response_time_ms) AS avg_response_time,
                   SUM(CASE WHEN status_code >= 200 AND status_code < 300 THEN 1 ELSE 0 END) AS success_count,
                   SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) AS error_count
            FROM query_stats
            """;

        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
                pstmt.setString(1, today.toString());
                pstmt.setString(2, today.minusDays(6).toString());
                pstmt.setString(3, today.minusDays(29).toString());
                pstmt.setString(4, today.minusDays(29).toString());

                try (ResultSet rs = pstmt.executeQuery()) {
                    if (rs.next()) {
                        long queriesLast30Days = rs.getLong("queries_last_30_days");
                        long activeDays = rs.getLong("active_days_last_30");
                        double avgQueriesPerDay = activeDays > 0 ? (double) queriesLast30Days / activeDays : 0.0;
                        return new SummaryStatsResponse(
                            rs.getLong("total_queries"),
                            rs.getLong("queries_today"),
                            rs.getLong("queries_last_7_days"),
                            avgQueriesPerDay,
                            rs.getLong("success_count"),
                            rs.getLong("error_count"),
                            rs.getDouble("avg_response_time")
                        );
                    }
                }
            } catch (SQLException e) {
                logger.error("Failed to retrieve summary stats", e);
            }
        }

        return new SummaryStatsResponse(0L, 0L, 0L, 0.0, 0L, 0L, 0.0);
    }

    public List<String> getAvailableEndpoints() {
        String sql = "SELECT DISTINCT endpoint FROM query_stats ORDER BY endpoint";
        List<String> endpoints = new ArrayList<>();
        
        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement(sql);
                 ResultSet rs = pstmt.executeQuery()) {
                
                while (rs.next()) {
                    endpoints.add(rs.getString("endpoint"));
                }
            } catch (SQLException e) {
                logger.error("Failed to retrieve available endpoints", e);
            }
        }
        
        return endpoints;
    }
    
    public List<LocationStatsResponse> getLocationStats() {
        String sql = """
            SELECT rounded_lat, rounded_lon, query_count, last_queried
            FROM location_stats 
            WHERE query_count >= 5 ORDER BY query_count DESC
            """;
        
        List<LocationStatsResponse> results = new ArrayList<>();
        
        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement(sql);
                 ResultSet rs = pstmt.executeQuery()) {
                
                while (rs.next()) {
                    results.add(new LocationStatsResponse(
                        rs.getDouble("rounded_lat"),
                        rs.getDouble("rounded_lon"),
                        rs.getInt("query_count"),
                        rs.getString("last_queried")
                    ));
                }
            } catch (SQLException e) {
                logger.error("Failed to retrieve location stats", e);
            }
        }
        
        return results;
    }
    
    @Scheduled(cron = "0 0 2 * * ?") // Daily at 2 AM
    public void cleanupOldStats() {
        LocalDate cutoffDate = LocalDate.now().minusYears(1);
        String sql = "DELETE FROM query_stats WHERE date_only < ?";
        
        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
                pstmt.setString(1, cutoffDate.toString());
                int deleted = pstmt.executeUpdate();
                if (deleted > 0) {
                    logger.info("Cleaned up {} old stats records older than {}", deleted, cutoffDate);
                }
            } catch (SQLException e) {
                logger.error("Failed to cleanup old stats", e);
            }
            
            // Also cleanup old location stats with low query counts
            String locationCleanupSQL = "DELETE FROM location_stats WHERE query_count < 3 AND last_queried < datetime('now', '-30 days')";
            try (PreparedStatement pstmt = connection.prepareStatement(locationCleanupSQL)) {
                int deleted = pstmt.executeUpdate();
                if (deleted > 0) {
                    logger.info("Cleaned up {} old location stats records", deleted);
                }
            } catch (SQLException e) {
                logger.error("Failed to cleanup old location stats", e);
            }
        }
    }

    void clearDatabase() {
        synchronized (dbLock) {
            try (PreparedStatement pstmt = connection.prepareStatement("DELETE FROM location_stats")) {
                pstmt.executeUpdate();
            } catch (SQLException e) {
                logger.error("Failed to cleanup old location stats", e);
            }
            try (PreparedStatement pstmt = connection.prepareStatement("DELETE FROM query_stats")) {
                pstmt.executeUpdate();
            } catch (SQLException e) {
                logger.error("Failed to cleanup old location stats", e);
            }
        }
    }

    public record LocationStatsResponse(double lat, double lon, int queryCount, String lastQueried) {
    }

    public record SummaryStatsResponse(long totalQueries, long queriesToday, long queriesLast7Days,
                                       double avgQueriesPerDay, long successCount, long errorCount,
                                       double avgResponseTimeMs) {
    }

    private record StatsRecord(String endpoint, String parametersJson, long responseTimeMs, int resultCount,
                               LocalDate dateOnly, int hourBucket, int statusCode) {
    }

    private record LocationKey(long latHalf, long lonHalf) {
    }

    private record LocationDelta(LocationKey key, long count) {
    }
}
