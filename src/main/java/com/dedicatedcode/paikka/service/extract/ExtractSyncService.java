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

package com.dedicatedcode.paikka.service.extract;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.service.DataStoreManager;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.nio.file.Paths;

/**
 * Optional consumer-side startup sync that pulls configured regional extracts (by OSM relation ID)
 * from an upstream Paikka instance and reloads {@link DataStoreManager} as each atomic region becomes ready.
 */
@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class ExtractSyncService {

    private static final Logger logger = LoggerFactory.getLogger(ExtractSyncService.class);

    private final PaikkaConfiguration config;
    private final DataStoreManager dataStoreManager;
    private final ObjectMapper objectMapper;

    public ExtractSyncService(PaikkaConfiguration config,
                              DataStoreManager dataStoreManager,
                              ObjectMapper objectMapper) {
        this.config = config;
        this.dataStoreManager = dataStoreManager;
        this.objectMapper = objectMapper;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void syncOnStartup() {
        PaikkaConfiguration.SyncConfiguration sync = config.getExtractsConfiguration().getSync();
        if (!sync.isConfigured()) {
            return;
        }
        Thread syncThread = new Thread(() -> {
            try {
                logger.info("Starting background extract sync for regions {} from {}",
                        sync.getRegions(), sync.getSourceUrl());
                ExtractDownloader downloader = new ExtractDownloader(objectMapper);
                ExtractDownloader.SyncResult result = downloader.downloadExtracts(
                        sync.getSourceUrl(),
                        sync.getRegions(),
                        Paths.get(config.getDataDir()),
                        dataStoreManager::reload
                );
                logger.info("Extract sync finished (version={}, downloaded={}, skipped={})",
                        result.dataVersion(), result.downloadedRegions(), result.skippedRegions());
            } catch (Exception e) {
                logger.error("Background extract sync failed: {}", e.getMessage(), e);
            }
        }, "paikka-extract-sync");
        syncThread.setDaemon(true);
        syncThread.start();
    }
}
