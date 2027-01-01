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

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

@Service
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class MetadataService {

    private static final Logger logger = LoggerFactory.getLogger(MetadataService.class);

    private final ObjectMapper objectMapper;
    private final MetaDataProvider provider;
    private final DataStoreManager dataStoreManager;

    private volatile PaikkaMetadata metadata;
    private volatile List<PaikkaMetadata> loadedDatasetMetadata = List.of();

    @Autowired
    public MetadataService(MetaDataProvider provider, ObjectMapper objectMapper, DataStoreManager dataStoreManager) {
        this.provider = provider;
        this.objectMapper = objectMapper;
        this.dataStoreManager = dataStoreManager;
        this.metadata = null;
        if (this.dataStoreManager != null) {
            this.dataStoreManager.addReloadListener(this::reload);
        }
    }

    public MetadataService(MetaDataProvider provider, ObjectMapper objectMapper) {
        this(provider, objectMapper, null);
    }

    @PostConstruct
    public void init() {
        loadMetadata();
    }

    /**
     * Loads the metadata from the root paikka_metadata.json file and/or any loaded regional extracts.
     * This method is synchronized to prevent race conditions during reload.
     */
    private synchronized void loadMetadata() {
        PaikkaMetadata rootMeta = null;
        if (provider.exists()) {
            try (InputStream is = provider.get()) {
                rootMeta = objectMapper.readValue(is, PaikkaMetadata.class);
                logger.info("Metadata loaded successfully");
            } catch (IOException e) {
                logger.error("Failed to load metadata:", e);
            }
        }

        List<PaikkaMetadata> datasetMetas = new ArrayList<>();
        if (dataStoreManager != null) {
            for (DataStoreManager.DatasetHandle dataset : dataStoreManager.getCurrentSnapshot().datasets()) {
                if (dataset.metadata() != null) {
                    datasetMetas.add(dataset.metadata());
                }
            }
        }

        this.loadedDatasetMetadata = List.copyOf(datasetMetas);
        if (rootMeta != null) {
            this.metadata = rootMeta;
        } else if (!datasetMetas.isEmpty()) {
            this.metadata = datasetMetas.getFirst();
        } else {
            if (!provider.exists()) {
                logger.warn("Metadata file not found. Running without metadata.");
            }
            this.metadata = null;
        }
    }

    /**
     * Reloads the metadata. Useful after a new import or extract refresh.
     */
    public void reload() {
        logger.info("Reloading metadata...");
        loadMetadata();
    }

    /**
     * Returns the current data version.
     * If metadata is not available, returns a default "unknown" version.
     */
    public String getDataVersion() {
        return Optional.ofNullable(metadata)
                .map(PaikkaMetadata::dataVersion)
                .orElse("unknown");
    }

    /**
     * Returns all data versions currently served across loaded datasets.
     */
    public Set<String> getLoadedDataVersions() {
        Set<String> versions = new LinkedHashSet<>();
        if (metadata != null && metadata.dataVersion() != null) {
            versions.add(metadata.dataVersion());
        }
        for (PaikkaMetadata item : loadedDatasetMetadata) {
            if (item.dataVersion() != null) {
                versions.add(item.dataVersion());
            }
        }
        return Collections.unmodifiableSet(versions);
    }

    public boolean isDataVersionLoaded(String dataVersion) {
        Set<String> loaded = getLoadedDataVersions();
        if (loaded.isEmpty()) {
            return true;
        }
        return loaded.contains(dataVersion);
    }

    /**
     * Returns the full metadata map.
     * Converts the PaikkaMetadata record to a Map for compatibility with existing consumers.
     */
    public Map<String, Object> getMetadata() {
        if (metadata == null) {
            return Collections.emptyMap();
        }
        Map<String, Object> metadataMap = new HashMap<>();
        metadataMap.put("importTimestamp", metadata.importTimestamp());
        metadataMap.put("dataVersion", metadata.dataVersion());
        metadataMap.put("files", metadata.files());
        metadataMap.put("gridLevel", metadata.gridLevel());
        metadataMap.put("paikkaVersion", metadata.paikkaVersion());
        metadataMap.put("geometryFormat", metadata.geometryFormat() != null ? metadata.geometryFormat() : "wkb");
        metadataMap.put("historyEnabled", isHistoryAvailable());
        metadataMap.put("historySchemaVersion", metadata.historySchemaVersion() != null ? metadata.historySchemaVersion() : 0);
        if (metadata.regionOsmId() != null && loadedDatasetMetadata.size() <= 1) {
            metadataMap.put("regionOsmId", metadata.regionOsmId());
            if (metadata.regionAdminLevel() != null) {
                metadataMap.put("regionAdminLevel", metadata.regionAdminLevel());
            }
            if (metadata.countryCode() != null) {
                metadataMap.put("countryCode", metadata.countryCode());
            }
            if (metadata.regionName() != null) {
                metadataMap.put("regionName", metadata.regionName());
            }
        }

        List<Map<String, Object>> regions = new ArrayList<>();
        for (PaikkaMetadata item : loadedDatasetMetadata) {
            if (item.regionOsmId() != null) {
                Map<String, Object> region = new LinkedHashMap<>();
                region.put("osmId", item.regionOsmId());
                if (item.regionName() != null) {
                    region.put("name", item.regionName());
                }
                if (item.regionAdminLevel() != null) {
                    region.put("adminLevel", item.regionAdminLevel());
                }
                if (item.countryCode() != null) {
                    region.put("countryCode", item.countryCode());
                }
                region.put("dataVersion", item.dataVersion());
                region.put("importTimestamp", item.importTimestamp());
                region.put("historyEnabled", Boolean.TRUE.equals(item.historyEnabled()));
                if (item.bounds() != null) {
                    region.put("bounds", item.bounds());
                }
                regions.add(Collections.unmodifiableMap(region));
            }
        }
        if (!regions.isEmpty()) {
            metadataMap.put("regions", Collections.unmodifiableList(regions));
        }

        return Collections.unmodifiableMap(metadataMap);
    }

    public boolean isHistoryAvailable() {
        if (metadata != null && Boolean.TRUE.equals(metadata.historyEnabled())) {
            return true;
        }
        for (PaikkaMetadata item : loadedDatasetMetadata) {
            if (Boolean.TRUE.equals(item.historyEnabled())) {
                return true;
            }
        }
        return false;
    }

    public PaikkaMetadata getPrimaryMetadata() {
        return metadata;
    }
}
