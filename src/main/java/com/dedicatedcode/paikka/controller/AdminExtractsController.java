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

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.extract.ExtractBuilderService;
import com.dedicatedcode.paikka.service.extract.ExtractCacheManager;
import com.dedicatedcode.paikka.service.extract.ExtractJobManager;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.RegionInfo;
import com.dedicatedcode.paikka.service.extract.RegionCatalogService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

@Controller
@RequestMapping("/admin/extracts")
@ConditionalOnProperty(name = "paikka.import-mode", havingValue = "false", matchIfMissing = true)
public class AdminExtractsController {

    private static final DateTimeFormatter DISPLAY_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'").withZone(ZoneOffset.UTC);

    private final PaikkaConfiguration config;
    private final MetadataService metadataService;
    private final ObjectProvider<RegionCatalogService> catalogProvider;
    private final ObjectProvider<ExtractCacheManager> cacheProvider;
    private final ObjectProvider<ExtractJobManager> jobProvider;
    private final ObjectProvider<ExtractBuilderService> builderProvider;

    public AdminExtractsController(PaikkaConfiguration config,
                                   MetadataService metadataService,
                                   ObjectProvider<RegionCatalogService> catalogProvider,
                                   ObjectProvider<ExtractCacheManager> cacheProvider,
                                   ObjectProvider<ExtractJobManager> jobProvider,
                                   ObjectProvider<ExtractBuilderService> builderProvider) {
        this.config = config;
        this.metadataService = metadataService;
        this.catalogProvider = catalogProvider;
        this.cacheProvider = cacheProvider;
        this.jobProvider = jobProvider;
        this.builderProvider = builderProvider;
    }

    @GetMapping
    public String extractsPage(Model model) {
        populateModel(model, null, null);
        return "extracts";
    }

    @GetMapping("/panel")
    public String extractsPanel(Model model) {
        populateModel(model, null, null);
        return "extracts :: panel";
    }

    @PostMapping("/trigger")
    public String triggerBuild(@RequestParam(defaultValue = "") String regionId, Model model) {
        RegionCatalogService catalog = catalogProvider.getIfAvailable();
        ExtractJobManager jobs = jobProvider.getIfAvailable();
        ExtractBuilderService builder = builderProvider.getIfAvailable();
        if (catalog == null || jobs == null || builder == null) {
            populateModel(model, null, "Extract serving is disabled on this instance.");
            return "extracts :: panel";
        }

        String dataVersion = metadataService.getDataVersion();
        if ("unknown".equals(dataVersion) || !catalog.isCatalogLoaded()) {
            populateModel(model, null, "Dataset metadata or extract_catalog.json is not loaded yet.");
            return "extracts :: panel";
        }

        Optional<RegionInfo> targetOpt = catalog.findRegion(regionId);
        if (targetOpt.isEmpty()) {
            populateModel(model, null, "Unknown region ID or country code: " + regionId);
            return "extracts :: panel";
        }

        RegionInfo target = targetOpt.get();
        List<RegionInfo> atomicTargets = new ArrayList<>();
        if (target.atomic()) {
            atomicTargets.add(target);
        } else if (target.childOsmIds() != null) {
            for (Long childId : target.childOsmIds()) {
                catalog.findRegion(childId).filter(RegionInfo::atomic).ifPresent(atomicTargets::add);
            }
        }

        int queued = 0;
        int alreadyCached = 0;
        int rejected = 0;
        int queueFull = 0;
        for (RegionInfo atomic : atomicTargets) {
            try {
                builder.validateRegionForBuild(atomic);
            } catch (ExtractBuilderService.InvalidExtractRegionException e) {
                rejected++;
                continue;
            }
            ExtractJobManager.TriggerResult result = jobs.triggerAdminBuild(dataVersion, atomic);
            switch (result.outcome()) {
                case ACCEPTED -> queued++;
                case READY -> alreadyCached++;
                case QUEUE_FULL -> queueFull++;
                case RATE_LIMITED -> rejected++;
            }
        }

        StringBuilder msg = new StringBuilder();
        msg.append(target.name()).append(" (").append(target.osmId()).append("): ");
        msg.append(queued).append(" queued");
        if (alreadyCached > 0) msg.append(", ").append(alreadyCached).append(" already cached");
        if (queueFull > 0) msg.append(", ").append(queueFull).append(" skipped (queue full)");
        if (rejected > 0) msg.append(", ").append(rejected).append(" rejected");

        populateModel(model, msg.toString(), null);
        return "extracts :: panel";
    }

    @DeleteMapping("/{dataVersion}/{osmId}")
    public String deleteExtract(@PathVariable String dataVersion,
                                @PathVariable long osmId,
                                Model model) {
        ExtractCacheManager cache = cacheProvider.getIfAvailable();
        if (cache == null) {
            populateModel(model, null, "Extract serving is disabled on this instance.");
            return "extracts :: panel";
        }
        boolean removed = cache.deleteExtract(dataVersion, osmId);
        if (removed) {
            populateModel(model, "Deleted cached extract " + osmId + " (" + dataVersion + ").", null);
        } else {
            populateModel(model, null, "Cached extract " + osmId + " was not found.");
        }
        return "extracts :: panel";
    }

    @PostMapping("/purge")
    public String purgeAll(Model model) {
        ExtractCacheManager cache = cacheProvider.getIfAvailable();
        if (cache == null) {
            populateModel(model, null, "Extract serving is disabled on this instance.");
            return "extracts :: panel";
        }
        int count = cache.purgeAll();
        populateModel(model, "Purged " + count + " cached extract(s).", null);
        return "extracts :: panel";
    }

    private void populateModel(Model model, String flashMessage, String flashError) {
        RegionCatalogService catalog = catalogProvider.getIfAvailable();
        ExtractCacheManager cache = cacheProvider.getIfAvailable();
        ExtractJobManager jobs = jobProvider.getIfAvailable();

        boolean enabled = catalog != null && cache != null && jobs != null;
        String currentVersion = metadataService.getDataVersion();

        model.addAttribute("extractsEnabled", enabled);
        model.addAttribute("dataVersion", currentVersion);
        model.addAttribute("flashMessage", flashMessage);
        model.addAttribute("flashError", flashError);

        if (!enabled) {
            return;
        }

        List<RegionInfo> allRegions = catalog.listRegions();
        long atomicRegionCount = allRegions.stream().filter(RegionInfo::atomic).count();
        long aggregateRegionCount = allRegions.size() - atomicRegionCount;

        long usedBytes = cache.getCurrentCacheBytes();
        long maxBytes = cache.getMaxCacheBytes();
        int usagePercent = maxBytes > 0 ? (int) Math.min(100L, Math.round((usedBytes * 100.0) / maxBytes)) : 0;

        List<JobRow> queueRows = new ArrayList<>();
        for (ExtractJobManager.AdminJobView view : jobs.listActiveJobs()) {
            queueRows.add(new JobRow(
                    view.queuePosition(),
                    view.osmId(),
                    view.regionName(),
                    view.countryCode(),
                    view.adminLevel(),
                    view.status().name().toLowerCase(Locale.ROOT),
                    formatInstant(view.enqueuedAt()),
                    formatInstant(view.startedAt()),
                    null
            ));
        }
        List<JobRow> failureRows = new ArrayList<>();
        for (ExtractJobManager.AdminJobView view : jobs.listRecentFailures()) {
            failureRows.add(new JobRow(
                    null,
                    view.osmId(),
                    view.regionName(),
                    view.countryCode(),
                    view.adminLevel(),
                    "failed",
                    formatInstant(view.enqueuedAt()),
                    null,
                    view.error()
            ));
        }

        List<CachedRow> cachedRows = new ArrayList<>();
        for (ExtractCacheManager.CachedEntryInfo entry : cache.listAllCachedEntries()) {
            ExtractManifest m = entry.manifest();
            long size = m.totalBytes() != null ? m.totalBytes() : 0L;
            int parts = m.parts() != null ? m.parts().size() : 0;
            cachedRows.add(new CachedRow(
                    entry.dataVersion(),
                    !currentVersion.equals(entry.dataVersion()),
                    m.osmId(),
                    m.regionName(),
                    m.countryCode(),
                    m.adminLevel(),
                    formatBytes(size),
                    parts,
                    m.historyEnabled(),
                    formatIsoTimestamp(m.createdAt()),
                    entry.lastAccessEpochMillis() > 0 ? formatInstant(Instant.ofEpochMilli(entry.lastAccessEpochMillis())) : "-"
            ));
        }

        model.addAttribute("catalogLoaded", catalog.isCatalogLoaded());
        model.addAttribute("totalRegionCount", allRegions.size());
        model.addAttribute("atomicRegionCount", atomicRegionCount);
        model.addAttribute("aggregateRegionCount", aggregateRegionCount);
        model.addAttribute("usedSizeFormatted", formatBytes(usedBytes));
        model.addAttribute("maxSizeFormatted", formatBytes(maxBytes));
        model.addAttribute("usagePercent", usagePercent);
        model.addAttribute("cacheDir", config.getExtractsConfiguration().getCacheDir());
        model.addAttribute("chunkSizeMb", config.getExtractsConfiguration().getChunkSizeMb());
        model.addAttribute("maxQueueSize", config.getExtractsConfiguration().getMaxQueueSize());
        model.addAttribute("buildsPerIpPerHour", config.getExtractsConfiguration().getBuildsPerIpPerHour());
        model.addAttribute("queueRows", queueRows);
        model.addAttribute("failureRows", failureRows);
        model.addAttribute("cachedRows", cachedRows);
    }

    private static String formatInstant(Instant instant) {
        return instant == null ? "-" : DISPLAY_TIME.format(instant);
    }

    private static String formatIsoTimestamp(String raw) {
        if (raw == null || raw.isBlank()) {
            return "-";
        }
        try {
            return DISPLAY_TIME.format(Instant.parse(raw));
        } catch (Exception e) {
            return raw;
        }
    }

    static String formatBytes(long bytes) {
        if (bytes < 1024L) {
            return bytes + " B";
        }
        double kb = bytes / 1024.0;
        if (kb < 1024.0) {
            return String.format(Locale.US, "%.1f KB", kb);
        }
        double mb = kb / 1024.0;
        if (mb < 1024.0) {
            return String.format(Locale.US, "%.1f MB", mb);
        }
        double gb = mb / 1024.0;
        return String.format(Locale.US, "%.2f GB", gb);
    }

    public record JobRow(
            Integer position,
            long osmId,
            String regionName,
            String countryCode,
            int adminLevel,
            String status,
            String enqueuedAt,
            String startedAt,
            String error
    ) {
    }

    public record CachedRow(
            String dataVersion,
            boolean stale,
            long osmId,
            String regionName,
            String countryCode,
            int adminLevel,
            String sizeFormatted,
            int partCount,
            boolean historyEnabled,
            String createdAt,
            String lastAccessed
    ) {
    }
}
