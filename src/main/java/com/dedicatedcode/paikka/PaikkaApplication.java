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

package com.dedicatedcode.paikka;

import com.dedicatedcode.paikka.service.extract.ExtractDownloader;
import com.dedicatedcode.paikka.service.importer.ImportService;
import com.dedicatedcode.paikka.service.importer.StandaloneBoundaryImporter;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.nio.file.Paths;
import java.util.*;

@SpringBootApplication
public class PaikkaApplication implements CommandLineRunner {
    
    private static final Logger logger = LoggerFactory.getLogger(PaikkaApplication.class);
    
    @Autowired
    private ImportService importService;

    @Autowired
    private StandaloneBoundaryImporter standaloneBoundaryImporter;

    static void main(String[] args) {
        for (String arg : args) {
            if ("-h".equals(arg) || "--help".equals(arg)) {
                printHelp();
                System.exit(0);
            }
        }

        if (isDownloadExtractsMode(args)) {
            runDownloadExtracts(args);
            return;
        }

        SpringApplication app = new SpringApplication(PaikkaApplication.class);
        
        // Check if this is import mode
        boolean isImportMode = false;
        boolean isBoundaryImportMode = false;
        for (String arg : args) {
            if ("--import".equals(arg)) {
                isImportMode = true;
            }
            if ("--boundary-import".equals(arg)) {
                isBoundaryImportMode = true;
            }
        }

        if (isImportMode || isBoundaryImportMode) {
            logger.info("Starting in import mode");
            for (String arg : args) {
                if ("--history".equals(arg)) {
                    System.setProperty("paikka.import.history-enabled", "true");
                    logger.info("Historical import mode enabled");
                }
            }
            app.setWebApplicationType(WebApplicationType.NONE);
            System.setProperty("paikka.import-mode", "true");
            app.run(args);
        } else {
            logger.info("Starting in API server mode");
            System.setProperty("paikka.import-mode", "false");
            app.run(args);
        }
    }

    private static void printApiInfo() {
        logger.info("PAIKKA is now serving data under the following endpoints:");
        logger.info("  Health Check:     GET  /api/v1/health");
        logger.info("  Reverse Geocoding: GET  /api/v1/reverse?lat=60.1699&lon=24.9384");
        logger.info("  Reverse Geocoding (with language): GET  /api/v1/reverse?lat=60.1699&lon=24.9384&lang=fi");
        logger.info("  Reverse Geocoding (with limit): GET  /api/v1/reverse?lat=60.1699&lon=24.9384&lang=fi&limit=10");
        logger.info("  Geometry:         GET  /api/v1/geometry/12345");
        logger.info("");
        logger.info("Sample requests:");
        logger.info("  curl 'http://localhost:8080/api/v1/health'");
        logger.info("  curl 'http://localhost:8080/api/v1/reverse?lat=43.740382&lon=7.426712'");
        logger.info("  curl 'http://localhost:8080/api/v1/geometry/12345'");
        logger.info("");
    }

    @Override
    public void run(String... args) {
        boolean isImportMode = false;
        boolean isBoundaryImportMode = false;
        List<String> pbfFiles = new ArrayList<>();
        String dataDir = "./data";
        String scratchDir = null;
        Set<Integer> usedArgIndices = new HashSet<>();

        // Process flags and their values first
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--import".equals(arg)) {
                isImportMode = true;
            } else if ("--boundary-import".equals(arg)) {
                isBoundaryImportMode = true;
            } else if ("--pbf-file".equals(arg)) {
                if (i + 1 >= args.length) { logger.error("Missing --pbf-file value"); System.exit(1); }
                String value = args[ i + 1];
                usedArgIndices.add(i + 1);
                // Split comma-separated values, add non-empty trimmed paths
                Arrays.stream(value.split(",")).map(String::trim).filter(s -> !s.isEmpty()).forEach(pbfFiles::add);
                i++; // Skip flag value
            } else if ("--data-dir".equals(arg)) {
                if (i + 1 >= args.length) { logger.error("Missing --data-dir value"); System.exit(1); }
                dataDir = args[ i + 1];
                usedArgIndices.add(i + 1);
                i++; // Skip flag value
            } else if ("--tmp-dir".equals(arg)) {
                if (i + 1 >= args.length) { logger.error("Missing --tmp-dir value"); System.exit(1); }
                scratchDir = args[ i + 1];
                usedArgIndices.add(i + 1);
                i++; // Skip flag value
            }
        }

        // Collect trailing positional args (not flags/flag values) as PBF files
        for (int i = 0; i < args.length; i++) {
            if (usedArgIndices.contains(i)) continue;
            String arg = args[i];
            if (arg.startsWith("--")) continue; // Skip unrecognized flags
            if (isImportMode || isBoundaryImportMode) pbfFiles.add(arg.trim());
        }

        if (isImportMode) {
            if (pbfFiles.isEmpty()) {
                logger.error("Import mode requires at least one PBF file");
                printImportUsage();
                System.exit(1);
            }
            try {
                importService.importData(pbfFiles, dataDir, scratchDir);
                System.exit(0);
            } catch (Exception e) {
                logger.error("Import failed", e);
                System.exit(1);
            }
        } else if (isBoundaryImportMode) {
            if (pbfFiles.isEmpty()) {
                logger.error("Boundary import mode requires at least one PBF file");
                printImportUsage();
                System.exit(1);
            }
            try {
                standaloneBoundaryImporter.importBoundaries(pbfFiles, dataDir, scratchDir);
                System.exit(0);
            } catch (Exception e) {
                logger.error("Boundary import failed", e);
                System.exit(1);
            }
        } else {
            printApiInfo();
        }
    }

    private static void printHelp() {
        System.out.println("\n=== PAIKKA Help ===");
        System.out.println("\nUsage: java -jar paikka.jar  ");

        System.out.println("\nGlobal Options:");
        System.out.println("  -h, --help                Show this help message and exit");

        System.out.println("\nApplication Modes:");
        System.out.println("  1. API Server Mode (default, no --import flag):");
        System.out.println("     Starts the REST API server for reverse geocoding and geometry queries.");
        System.out.println("     Available endpoints after startup:");
        System.out.println("       • Health Check:     GET  /api/v1/health");
        System.out.println("       • Reverse Geocoding: GET  /api/v1/reverse?lat=<lat>&lon=<lon>[&lang=<lang>][&limit=<limit>]");
        System.out.println("       • Geometry:         GET  /api/v1/geometry/<poiId>");
        System.out.println("     Sample API requests:");
        System.out.println("       curl 'http://localhost:8080/api/v1/health'");
        System.out.println("       curl 'http://localhost:8080/api/v1/reverse?lat=60.1699&lon=24.9384'");

        System.out.println("\n  2. Import Mode (requires --import flag):");
        System.out.println("     Imports OpenStreetMap PBF files into the Paikka datastore.");
        System.out.println("     All specified PBF files are combined into a single final datastore.");

        System.out.println("\n  3. Boundary Import Mode (requires --boundary-import flag):");
        System.out.println("     Imports administrative boundaries from OpenStreetMap PBF files into the Paikka datastore.");
        System.out.println("     All specified PBF files are processed.");

        System.out.println("\n  4. Download Extracts Mode (requires --download-extracts flag):");
        System.out.println("     Downloads and unpacks regional extracts (by OSM relation ID or ISO country code) from an upstream Paikka server.");
        System.out.println("     Example:");
        System.out.println("       java -jar paikka.jar --download-extracts DE,62422 --extract-source https://geo.dedicatedcode.com --data-dir /data");

        System.out.println("\nImport Mode Options:");
        System.out.println("  --import                  Enable standard import mode (required for data import)");
        System.out.println("  --history                 Treat input as OSM history and store inline historical timelines");
        System.out.println("  --boundary-import         Enable boundary import mode");
        System.out.println("  --pbf-file <path>         Specify PBF file(s). Supports multiple formats:");
        System.out.println("                             • Comma-separated list: --pbf-file \"file1.pbf,file2.pbf\"");
        System.out.println("                             • Repeated flags: --pbf-file file1.pbf --pbf-file file2.pbf");
        System.out.println("  --data-dir <path>         Path to data directory (default: ./data)");
        System.out.println("  --tmp-dir <path>          Scratch directory for RocksDB temp data (default: <data-dir>/tmp).");
        System.out.println("                            Use a fast disk (e.g. NVMe) if the data dir lives on slower storage.");
        System.out.println("  Positional arguments (after all flags) are treated as PBF files in import modes");

        System.out.println("\nImport Examples:");
        System.out.println("  # Single PBF file (Standard Import)");
        System.out.println("  java -jar paikka.jar --import --pbf-file /data/osm.pbf");
        System.out.println("  # Multiple PBFs (comma-separated) (Standard Import)");
        System.out.println("  java -jar paikka.jar --import --pbf-file \"/data/osm1.pbf,/data/osm2.pbf\" --data-dir ./data");
        System.out.println("  # Multiple PBFs (repeated --pbf-file flags) (Standard Import)");
        System.out.println("  java -jar paikka.jar --import --pbf-file /data/osm1.pbf --pbf-file /data/osm2.pbf");
        System.out.println("  # Multiple PBFs (trailing positional arguments) (Standard Import)");
        System.out.println("  java -jar paikka.jar --import /data/osm1.pbf /data/osm2.pbf");
        System.out.println("  # Boundary Import");
        System.out.println("  java -jar paikka.jar --boundary-import --pbf-file /data/boundaries.pbf --data-dir ./data");
    }

    private static boolean isDownloadExtractsMode(String[] args) {
        for (String arg : args) {
            if ("--download-extracts".equals(arg) || arg.startsWith("--download-extracts=")) {
                return true;
            }
        }
        return false;
    }

    private static void runDownloadExtracts(String[] args) {
        List<String> regions = new ArrayList<>();
        String sourceUrl = "https://geo.dedicatedcode.com";
        String dataDir = "./data";

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--download-extracts".equals(arg)) {
                if (i + 1 >= args.length) {
                    logger.error("Missing --download-extracts value (expected comma-separated OSM relation IDs or ISO country codes, e.g. DE,62422)");
                    System.exit(1);
                }
                regions.add(args[++i]);
            } else if (arg.startsWith("--download-extracts=")) {
                regions.add(arg.substring("--download-extracts=".length()));
            } else if ("--extract-source".equals(arg)) {
                if (i + 1 >= args.length) {
                    logger.error("Missing --extract-source value");
                    System.exit(1);
                }
                sourceUrl = args[++i];
            } else if (arg.startsWith("--extract-source=")) {
                sourceUrl = arg.substring("--extract-source=".length());
            } else if ("--data-dir".equals(arg)) {
                if (i + 1 >= args.length) {
                    logger.error("Missing --data-dir value");
                    System.exit(1);
                }
                dataDir = args[++i];
            } else if (arg.startsWith("--data-dir=")) {
                dataDir = arg.substring("--data-dir=".length());
            }
        }

        try {
            ExtractDownloader downloader = new ExtractDownloader(new ObjectMapper());
            ExtractDownloader.SyncResult result = downloader.downloadExtracts(sourceUrl, regions, Paths.get(dataDir));
            logger.info("Extract download complete (version={}, downloaded={}, skipped={})",
                    result.dataVersion(), result.downloadedRegions(), result.skippedRegions());
            System.exit(0);
        } catch (Exception e) {
            logger.error("Extract download failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    private static void printImportUsage() {
        System.out.println("\n=== PAIKKA Import Mode Usage ===");
        System.out.println("\nNo PBF files specified. Use one of the following methods to specify PBF files:");
        System.out.println("  1. --pbf-file flag (comma-separated values or repeated flags):");
        System.out.println("     --pbf-file /data/osm1.pbf,/data/osm2.pbf");
        System.out.println("     --pbf-file /data/osm1.pbf --pbf-file /data/osm2.pbf");
        System.out.println("  2. Trailing positional arguments after all flags:");
        System.out.println("     java -jar paikka.jar --import /data/osm1.pbf /data/osm2.pbf");
        System.out.println("\nFor full help, run with -h or --help");
    }
}
