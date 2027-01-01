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
import com.dedicatedcode.paikka.service.MetadataService;
import com.dedicatedcode.paikka.service.extract.ExtractModels.CountryInfo;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Coordinates single-worker background extract builds with single-flight coalescing,
 * bounded queueing, and per-IP rate limiting for cache-miss triggers.
 */
@Service
@ConditionalOnProperty(name = "paikka.extracts.enabled", havingValue = "true")
@ConditionalOnExpression("'${paikka.import-mode:false}' != 'true'")
public class ExtractJobManager {

    private static final Logger logger = LoggerFactory.getLogger(ExtractJobManager.class);
    private static final long FAILURE_TTL_MILLIS = Duration.ofMinutes(1).toMillis();

    private final PaikkaConfiguration config;
    private final ExtractCacheManager cacheManager;
    private final ExtractBuilderService builderService;
    private final MetadataService metadataService;

    private final ExecutorService worker;
    private final Object queueLock = new Object();
    private final Map<JobKey, JobState> activeJobs = new LinkedHashMap<>();
    private final Map<JobKey, FailedJob> recentFailures = new LinkedHashMap<>();
    private final Cache<String, AtomicInteger> perIpTriggers;

    public ExtractJobManager(PaikkaConfiguration config,
                             DataStoreManager dataStoreManager,
                             ExtractCacheManager cacheManager,
                             ExtractBuilderService builderService,
                             MetadataService metadataService) {
        this.config = config;
        this.cacheManager = cacheManager;
        this.builderService = builderService;
        this.metadataService = metadataService;
        this.worker = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "paikka-extract-builder");
            t.setDaemon(true);
            return t;
        });
        this.perIpTriggers = Caffeine.newBuilder()
                .expireAfterWrite(Duration.ofHours(1))
                .maximumSize(100_000)
                .build();

        dataStoreManager.addReloadListener(this::onDataReloaded);
    }

    private void onDataReloaded() {
        String currentVersion = metadataService.getDataVersion();
        synchronized (queueLock) {
            activeJobs.entrySet().removeIf(e -> !e.getKey().dataVersion().equals(currentVersion));
            recentFailures.clear();
        }
        if (!"unknown".equals(currentVersion)) {
            cacheManager.purgeExceptVersion(currentVersion);
        }
    }

    public Optional<JobSnapshot> getJobStatus(String dataVersion, String rawCode) {
        JobKey key = new JobKey(dataVersion, normalizeCode(rawCode));
        synchronized (queueLock) {
            pruneExpiredFailures();
            JobState active = activeJobs.get(key);
            if (active != null) {
                return Optional.of(new JobSnapshot(active.status, queuePosition(key), null));
            }
            FailedJob failed = recentFailures.get(key);
            if (failed != null) {
                return Optional.of(new JobSnapshot(Status.FAILED, null, failed.message));
            }
            return Optional.empty();
        }
    }

    public TriggerResult triggerBuild(String dataVersion, CountryInfo country, String clientIp) {
        String code = normalizeCode(country.code());
        Optional<ExtractManifest> cached = cacheManager.getManifest(dataVersion, code);
        if (cached.isPresent()) {
            return TriggerResult.alreadyReady(cached.get());
        }

        JobKey key = new JobKey(dataVersion, code);
        synchronized (queueLock) {
            pruneExpiredFailures();
            JobState existing = activeJobs.get(key);
            if (existing != null) {
                return TriggerResult.inProgress(existing.status, queuePosition(key));
            }

            // Re-check cache under lock to avoid race right as a build completes
            Optional<ExtractManifest> rechecked = cacheManager.getManifest(dataVersion, code);
            if (rechecked.isPresent()) {
                return TriggerResult.alreadyReady(rechecked.get());
            }

            int maxQueue = config.getExtractsConfiguration().getMaxQueueSize();
            if (activeJobs.size() >= maxQueue) {
                return TriggerResult.queueFull();
            }

            if (!consumeRateLimit(clientIp)) {
                return TriggerResult.rateLimited();
            }

            recentFailures.remove(key);
            JobState jobState = new JobState(Status.QUEUED);
            activeJobs.put(key, jobState);
            int position = queuePosition(key);

            worker.submit(() -> runBuild(key, country, jobState));
            return TriggerResult.inProgress(Status.QUEUED, position);
        }
    }

    private void runBuild(JobKey key, CountryInfo country, JobState jobState) {
        synchronized (queueLock) {
            if (activeJobs.get(key) != jobState) {
                return;
            }
            jobState.status = Status.BUILDING;
        }

        try {
            builderService.buildExtract(key.dataVersion(), country);
            synchronized (queueLock) {
                activeJobs.remove(key, jobState);
                recentFailures.remove(key);
            }
        } catch (ExtractBuilderService.ExtractCancelledException e) {
            logger.info("Extract job {}/{} cancelled: {}", key.dataVersion(), key.code(), e.getMessage());
            synchronized (queueLock) {
                activeJobs.remove(key, jobState);
            }
        } catch (Exception e) {
            logger.error("Extract job {}/{} failed: {}", key.dataVersion(), key.code(), e.getMessage(), e);
            synchronized (queueLock) {
                activeJobs.remove(key, jobState);
                recentFailures.put(key, new FailedJob(e.getMessage() != null ? e.getMessage() : "Extract build failed",
                        System.currentTimeMillis() + FAILURE_TTL_MILLIS));
            }
        }
    }

    private boolean consumeRateLimit(String clientIp) {
        String ipKey = (clientIp == null || clientIp.isBlank()) ? "unknown" : clientIp;
        int limit = config.getExtractsConfiguration().getBuildsPerIpPerHour();
        AtomicInteger counter = perIpTriggers.get(ipKey, ignored -> new AtomicInteger(0));
        while (true) {
            int current = counter.get();
            if (current >= limit) {
                return false;
            }
            if (counter.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    private int queuePosition(JobKey key) {
        int pos = 0;
        for (JobKey k : activeJobs.keySet()) {
            if (k.equals(key)) {
                return pos;
            }
            pos++;
        }
        return pos;
    }

    private void pruneExpiredFailures() {
        long now = System.currentTimeMillis();
        Iterator<Map.Entry<JobKey, FailedJob>> it = recentFailures.entrySet().iterator();
        while (it.hasNext()) {
            if (it.next().getValue().expiresAtMillis <= now) {
                it.remove();
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        worker.shutdownNow();
    }

    private static String normalizeCode(String rawCode) {
        return rawCode.trim().toUpperCase(Locale.ROOT);
    }

    public enum Status {
        QUEUED,
        BUILDING,
        FAILED
    }

    public enum TriggerOutcome {
        READY,
        ACCEPTED,
        RATE_LIMITED,
        QUEUE_FULL
    }

    public record JobSnapshot(Status status, Integer queuePosition, String error) {
    }

    public record TriggerResult(TriggerOutcome outcome,
                                ExtractManifest manifest,
                                Status jobStatus,
                                Integer queuePosition) {
        static TriggerResult alreadyReady(ExtractManifest manifest) {
            return new TriggerResult(TriggerOutcome.READY, manifest, null, null);
        }

        static TriggerResult inProgress(Status status, int queuePosition) {
            return new TriggerResult(TriggerOutcome.ACCEPTED, null, status, queuePosition);
        }

        static TriggerResult rateLimited() {
            return new TriggerResult(TriggerOutcome.RATE_LIMITED, null, null, null);
        }

        static TriggerResult queueFull() {
            return new TriggerResult(TriggerOutcome.QUEUE_FULL, null, null, null);
        }
    }

    private record JobKey(String dataVersion, String code) {
    }

    private static final class JobState {
        private volatile Status status;

        private JobState(Status status) {
            this.status = status;
        }
    }

    private record FailedJob(String message, long expiresAtMillis) {
    }
}
