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

package com.dedicatedcode.paikka.service.importer;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

class ImportStatistics {

    public void incrementBuildingsFound() {
        buildingsFound.incrementAndGet();
    }

    public void incrementBuildingsProcessed() {
        buildingsProcessed.incrementAndGet();
    }

    public void addBuildingsProcessed(long count) {
        if (count > 0) {
            buildingsProcessed.addAndGet(count);
        }
    }

    public void setBuildingsBytes(long buildings) {
        this.buildingsBytes = buildings;
    }

    public void setTmpBuildingGridBytes(long buildingGrid) {
        this.tmpBuildingGridBytes = buildingGrid;
    }

    public enum Stage {
        PASS("Pass"),
        PROCESSING_POIS_SHARDING("Processing POI-Shards"),
        OVERALL("Overall"),
        SCAN_PBF_STRUCTURE("Scan PBF Structure"),
        CACHING_NODE_COORDINATES("Caching Node Coordinates"),
        PROCESSING_ADMIN_BOUNDARIES("Processing Admin Boundaries"),
        COMPACTING_POIS("Compacting POIs"),
        COMPACTING_BUILDINGS("Compacting Buildings"),
        PROCESSING_BUILDINGS("Processing Buildings"),
        PREPARING_POI_SHARDING("Preparing POI Sharding");
        private final String shortName;

        Stage(String shortName) {
            this.shortName = shortName;
        }

        @Override
        public String toString() {
            return this.shortName;
        }
    }

    public enum Kind {
        READ("Read/IO"),
        DECODE("Decode"),
        ENCODE("Encode/Serialize"),
        GEOMETRY("Geometry"),
        STORE("Store/Write"),
        CONCURRENCY("Concurrency/Flow"),
        CONFIG("Configuration"),
        OVERALL("Overall");

        private final String shortName;

        Kind(String shortName) {
            this.shortName = shortName;
        }

        @Override
        public String toString() {
            return shortName;
        }
    }

    private static final double DEGRADED_WARN_RATE = 1e-4; // 0.01% = 1 in 10,000 (tune later)
    private static final int ERROR_SAMPLE_LIMIT = 50;

    private final AtomicLong errorsTotal = new AtomicLong(0);
    private final ConcurrentHashMap<String, AtomicLong> errorBuckets = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<String> errorSamples = new ConcurrentLinkedQueue<>();

    private final AtomicLong entitiesRead = new AtomicLong(0);
    private final AtomicLong nodesCached = new AtomicLong(0);
    private final AtomicLong nodesFound = new AtomicLong(0);
    private final AtomicLong waysProcessed = new AtomicLong(0);
    private final AtomicLong relationsFound = new AtomicLong(0);
    private final AtomicLong boundariesProcessed = new AtomicLong(0);
    private final AtomicLong poisProcessed = new AtomicLong(0);
    private final AtomicLong poiIndexRecRead = new AtomicLong(0);
    private final AtomicLong poiIndexTotal = new AtomicLong(0);
    private final AtomicLong historyVersionsRead = new AtomicLong(0);
    private final AtomicLong historyVersionsTotal = new AtomicLong(0);
    private final AtomicLong historyGroupsProcessed = new AtomicLong(0);
    private final AtomicLong poiIndexEntriesScanned = new AtomicLong(0);
    private final AtomicBoolean poiIndexRecReadDone = new AtomicBoolean(false);
    private final AtomicLong rocksDbWrites = new AtomicLong(0);
    private final AtomicLong queueItems = new AtomicLong(0);
    private volatile long queueCapacity = 0;
    private final AtomicLong activeThreads = new AtomicLong(0);
    private final AtomicLong boundaryWaysProcessed = new AtomicLong(0);
    private final AtomicLong boundaryPhaseEntitiesRead = new AtomicLong(0);
    private final AtomicLong buildingsFound = new AtomicLong(0);
    private final AtomicLong buildingsExpected = new AtomicLong(0);
    private final AtomicLong buildingsProcessed = new AtomicLong(0);
    private final AtomicLong addressNodesFound = new AtomicLong(0);

    private volatile String currentPhase = "Initializing";
    private volatile boolean running = true;
    private final long startTime = System.currentTimeMillis();
    private volatile long phaseStartTime = System.currentTimeMillis();
    private long totalTime;
    private final AtomicLong compactionEntriesTotal = new AtomicLong(0);
    private final AtomicLong compactionEntriesProcessed = new AtomicLong(0);

    private final ConcurrentHashMap<Integer, Long> stepDurations = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, String> stepNames = new ConcurrentHashMap<>();
    private final Object phaseLock = new Object();
    private boolean phaseClosed = false;

    private volatile long compactionStartTime = 0;

    private volatile long datasetBytes;
    private volatile long shardsBytes;
    private volatile long boundariesBytes;
    private volatile long buildingsBytes;
    private volatile long tmpGridBytes;
    private volatile long tmpBuildingGridBytes;
    private volatile long tmpNodeBytes;
    private volatile long tmpWayBytes;
    private volatile long tmpBoundaryWayBytes;
    private volatile long tmpNeededBytes;
    private volatile long tmpRelBytes;
    private volatile long tmpPoiBytes;
    private volatile long tmpTotalBytes;
    private volatile long tmpAppendBytes;
    private final Map<String, Long> tmpDbSizes = Collections.synchronizedMap(new LinkedHashMap<>());

    private final int TOTAL_STEPS = 9;
    private volatile int currentStep = 0;

    public long getEntitiesRead() {
        return entitiesRead.get();
    }

    public void incrementEntitiesRead() {
        entitiesRead.incrementAndGet();
    }

    public void addEntitiesRead(long count) {
        if (count > 0) {
            entitiesRead.addAndGet(count);
        }
    }

    public long getNodesCached() {
        return nodesCached.get();
    }

    public void incrementNodesCached() {
        nodesCached.incrementAndGet();
    }

    public void addNodesCached(long count) {
        if (count > 0) {
            nodesCached.addAndGet(count);
        }
    }

    public long getNodesFound() {
        return nodesFound.get();
    }

    public void incrementNodesFound() {
        nodesFound.incrementAndGet();
    }

    public long getWaysProcessed() {
        return waysProcessed.get();
    }

    public void incrementWaysProcessed() {
        waysProcessed.incrementAndGet();
    }

    public long getRelationsFound() {
        return relationsFound.get();
    }

    public void incrementRelationsFound() {
        relationsFound.incrementAndGet();
    }

    public long getBoundariesProcessed() {
        return boundariesProcessed.get();
    }

    public void incrementBoundariesProcessed() {
        boundariesProcessed.incrementAndGet();
    }

    public long getPoisProcessed() {
        return poisProcessed.get();
    }

    public void incrementPoisProcessed(int count) {
        poisProcessed.addAndGet(count);
    }

    public long getPoiIndexRecRead() {
        return poiIndexRecRead.get();
    }

    public long getPoiIndexTotal() {
        return poiIndexTotal.get();
    }

    public void setPoiIndexTotal(long total) {
        poiIndexTotal.set(Math.max(0, total));
    }

    public long getHistoryVersionsRead() {
        return historyVersionsRead.get();
    }

    public void addHistoryVersionsRead(long count) {
        if (count > 0) {
            historyVersionsRead.addAndGet(count);
        }
    }

    public long getHistoryVersionsTotal() {
        return historyVersionsTotal.get();
    }

    public void setHistoryVersionsTotal(long total) {
        historyVersionsTotal.set(Math.max(0, total));
    }

    public long getHistoryGroupsProcessed() {
        return historyGroupsProcessed.get();
    }

    public void incrementHistoryGroupsProcessed() {
        historyGroupsProcessed.incrementAndGet();
    }

    public void incrementPoiIndexRecRead() {
        poiIndexRecRead.incrementAndGet();
    }

    public void addPoiIndexRecRead(long count) {
        if (count > 0) {
            poiIndexRecRead.addAndGet(count);
        }
    }

    public long getPoiIndexEntriesScanned() {
        return poiIndexEntriesScanned.get();
    }

    public void incrementPoiIndexEntriesScanned() {
        poiIndexEntriesScanned.incrementAndGet();
    }

    public boolean isPoiIndexRecReadDone() {
        return poiIndexRecReadDone.get();
    }

    public void setPoiIndexRecReadDone() {
        poiIndexRecReadDone.set(true);
    }

    public long getRocksDbWrites() {
        return rocksDbWrites.get();
    }

    public void incrementRocksDbWrites() {
        rocksDbWrites.incrementAndGet();
    }

    public long getQueueItems() {
        return queueItems.get();
    }

    public void addQueueItems(long delta) {
        queueItems.addAndGet(delta);
    }

    public void resetQueueItems() {
        queueItems.set(0);
    }

    public long getQueueCapacity() {
        return queueCapacity;
    }

    public void setQueueCapacity(long capacity) {
        this.queueCapacity = capacity;
    }

    public int getActiveThreads() {
        return (int) activeThreads.get();
    }

    public void incrementActiveThreads() {
        activeThreads.incrementAndGet();
    }

    public void decrementActiveThreads() {
        activeThreads.decrementAndGet();
    }

    public long getBoundaryWaysProcessed() {
        return boundaryWaysProcessed.get();
    }

    public void incrementBoundaryWaysProcessed() {
        boundaryWaysProcessed.incrementAndGet();
    }

    public long getBoundaryPhaseEntitiesRead() {
        return boundaryPhaseEntitiesRead.get();
    }

    public void incrementBoundaryPhaseEntitiesRead() {
        boundaryPhaseEntitiesRead.incrementAndGet();
    }

    public void addBoundaryPhaseEntitiesRead(long count) {
        if (count > 0) {
            boundaryPhaseEntitiesRead.addAndGet(count);
        }
    }

    public void incrementAddressNodesFound() {
        addressNodesFound.incrementAndGet();
    }

    public void resetBoundaryPhaseEntitiesRead() {
        boundaryPhaseEntitiesRead.set(0);
    }

    public String getCurrentPhase() {
        return currentPhase;
    }

    public void setCurrentPhase(int step, String phase) {
        long now = System.currentTimeMillis();
        synchronized (phaseLock) {
            if (currentStep > 0 && !phaseClosed) {
                stepDurations.merge(currentStep, Math.max(0L, now - phaseStartTime), Long::sum);
            }
            this.stepNames.put(step, cleanStepName(phase));
            this.currentPhase = phase;
            this.phaseStartTime = now;
            this.currentStep = step;
            this.phaseClosed = false;
        }
    }

    public long getPhaseStartTime() {
        return phaseStartTime;
    }

    /**
     * Total time spent in the given step, accumulated across all phase transitions.
     * If the step is still running the elapsed part so far is included.
     */
    public long getPhaseDuration(int step) {
        synchronized (phaseLock) {
            long recorded = stepDurations.getOrDefault(step, 0L);
            if (currentStep == step && !phaseClosed) {
                recorded += Math.max(0L, System.currentTimeMillis() - phaseStartTime);
            }
            return recorded;
        }
    }

    private String getStepName(int step) {
        String name = stepNames.get(step);
        return name != null && !name.isBlank() ? name : "Step " + step;
    }

    /**
     * Finds a phase by name fragments. The modern and historical import paths assign the
     * same logical phase to different step numbers, so fixed indices misattribute timings.
     */
    private long getPhaseDurationMatching(String... fragments) {
        for (int step = 1; step <= TOTAL_STEPS; step++) {
            String name = getStepName(step).toLowerCase(Locale.ROOT);
            boolean matches = true;
            for (String fragment : fragments) {
                if (!name.contains(fragment.toLowerCase(Locale.ROOT))) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                return getPhaseDuration(step);
            }
        }
        return 0L;
    }

    private String cleanStepName(String phase) {
        if (phase == null) return "";
        return phase.replaceFirst("^\\d+(?:\\.\\d+)*[a-zA-Z]?:\\s*", "").trim();
    }

    public boolean isRunning() {
        return running;
    }

    public void stop() {
        synchronized (phaseLock) {
            if (!phaseClosed && currentStep > 0) {
                stepDurations.merge(currentStep, Math.max(0L, System.currentTimeMillis() - phaseStartTime), Long::sum);
                phaseClosed = true;
            }
        }
        this.running = false;
    }

    public long getStartTime() {
        return startTime;
    }

    public long getTotalTime() {
        return totalTime;
    }

    public void setTotalTime(long t) {
        this.totalTime = t;
    }

    public void setCompactionEntriesTotal(long v) {
        this.compactionEntriesTotal.set(v);
    }
    public void resetCompactionProgress() {
        this.compactionEntriesProcessed.set(0);
    }

    public void incrementCompactionEntriesProcessed(long size) {
        this.compactionEntriesProcessed.addAndGet(size);
    }

    public long getCompactionEntriesProcessed() {
        return compactionEntriesProcessed.get();
    }

    public long getCompactionEntriesRemaining() {
        long total = compactionEntriesTotal.get();
        long done = compactionEntriesProcessed.get();
        return total > done ? total - done : 0;
    }

    public void setCompactionStartTime(long t) {
        this.compactionStartTime = t;
    }

    public long getCompactionStartTime() {
        return compactionStartTime;
    }

    public long getDatasetBytes() {
        return datasetBytes;
    }

    public void setDatasetBytes(long v) {
        this.datasetBytes = v;
    }

    public long getShardsBytes() {
        return shardsBytes;
    }

    public void setShardsBytes(long v) {
        this.shardsBytes = v;
    }

    public long getBoundariesBytes() {
        return boundariesBytes;
    }

    public void setBoundariesBytes(long v) {
        this.boundariesBytes = v;
    }

    public long getTmpGridBytes() {
        return tmpGridBytes;
    }

    public void setTmpGridBytes(long v) {
        this.tmpGridBytes = v;
    }

    public long getTmpNodeBytes() {
        return tmpNodeBytes;
    }

    public void setTmpNodeBytes(long v) {
        this.tmpNodeBytes = v;
    }

    public long getTmpWayBytes() {
        return tmpWayBytes;
    }

    public void setTmpWayBytes(long v) {
        this.tmpWayBytes = v;
    }

    public long getTmpBoundaryWayBytes() {
        return tmpBoundaryWayBytes;
    }

    public void setTmpBoundaryWayBytes(long v) {
        this.tmpBoundaryWayBytes = v;
    }

    public long getTmpNeededBytes() {
        return tmpNeededBytes;
    }

    public void setTmpNeededBytes(long v) {
        this.tmpNeededBytes = v;
    }

    public long getTmpRelBytes() {
        return tmpRelBytes;
    }

    public void setTmpRelBytes(long v) {
        this.tmpRelBytes = v;
    }

    public long getTmpPoiBytes() {
        return tmpPoiBytes;
    }

    public void setTmpPoiBytes(long v) {
        this.tmpPoiBytes = v;
    }

    public long getBuildingsBytes() {
        return buildingsBytes;
    }

    public long getTmpBuildingGridBytes() {
        return tmpBuildingGridBytes;
    }

    public long getBuildingsFound() {
        return buildingsFound.get();
    }

    /** Number of unique building ways in the grouped POI index (history mode). */
    public long getBuildingsExpected() {
        return buildingsExpected.get();
    }

    public void incrementBuildingsExpected() {
        buildingsExpected.incrementAndGet();
    }

    public long getBuildingsProcessed() {
        return buildingsProcessed.get();
    }

    public long getTmpAppendBytes() {
        return tmpAppendBytes;
    }

    public void setTmpAppendBytes(long v) {
        this.tmpAppendBytes = v;
    }

    public long getTmpTotalBytes() {
        return tmpTotalBytes;
    }

    public void setTmpTotalBytes(long v) {
        this.tmpTotalBytes = v;
    }

    public void recordTmpDbSize(String name, long bytes) {
        if (name != null) {
            tmpDbSizes.put(name, Math.max(0L, bytes));
        }
    }

    public void recordError(Stage stage, Kind kind, Long osmId, String operation, Exception e) {
        errorsTotal.incrementAndGet();

        String safePhase = stage.toString();
        String safeKind = kind.toString();
        String safeOp = operation != null ? operation : "-";
        String ex = (e != null) ? e.getClass().getSimpleName() : "Exception";
        String bucketKey = safePhase + "|" + safeKind + "|" + safeOp + "|" + ex;

        errorBuckets.computeIfAbsent(bucketKey, _ -> new AtomicLong(0)).incrementAndGet();

        if (errorSamples.size() < ERROR_SAMPLE_LIMIT) {
            String msg = (e != null ? e.getMessage() : null);
            errorSamples.add(
                    "phase=" + safePhase
                            + " kind=" + safeKind
                            + " id=" + (osmId != null ? osmId : "-")
                            + " op=" + safeOp
                            + " ex=" + (e != null ? e.getClass().getName() : "java.lang.Exception")
                            + (msg != null ? " msg=" + msg : "")
            );
        }
    }

    public long getErrorsTotal() {
        return errorsTotal.get();
    }

    public String getMemoryStats() {
        Runtime r = Runtime.getRuntime();
        long used = (r.totalMemory() - r.freeMemory()) / 1024 / 1024 / 1024;
        long max = r.maxMemory() / 1024 / 1024 / 1024;
        return String.format("%dGB/%dGB", used, max);
    }

    public void startProgressReporter() {
        boolean isTty = System.console() != null && System.console().isTerminal();
        long sleepMillis = isTty ? 1000 : 5000;
        Thread.ofPlatform().daemon().start(() -> {
            while (isRunning()) {
                long elapsed = System.currentTimeMillis() - getStartTime();
                long phaseElapsed = System.currentTimeMillis() - getPhaseStartTime();
                double phaseSeconds = phaseElapsed / 1000.0;

                String phase = getCurrentPhase();
                StringBuilder sb = new StringBuilder();

                if (isTty) {
                    sb.append("\r\033[K");
                }

                // Add step indicator
                sb.append(String.format("\033[1;90m[%d/%d]\033[0m ", currentStep, TOTAL_STEPS));

                if (phase.contains("1.1.1")) {
                    long pbfPerSec = phaseSeconds > 0 ? (long) (getEntitiesRead() / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mScanning PBF Structure\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mPBF Entities:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getEntitiesRead()), formatCompactRate(pbfPerSec)));
                    sb.append(String.format(" │ \033[37mNodes Found:\033[0m %s", formatCompactNumber(getNodesFound())));
                    sb.append(String.format(" │ \033[34mWays Found:\033[0m %s", formatCompactNumber(getWaysProcessed())));
                    sb.append(String.format(" │ \033[35mRelations:\033[0m %s", formatCompactNumber(getRelationsFound())));

                } else if (phase.contains("1.1.2")) {
                    long boundaryEntities = getBoundaryPhaseEntitiesRead();
                    long pbfPerSec = phaseSeconds > 0 ? (long) (boundaryEntities / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mIndexing Boundary Member Ways\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mPBF Entities:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(boundaryEntities), formatCompactRate(pbfPerSec)));
                    sb.append(String.format(" │ \033[34mBoundary Ways:\033[0m %s", formatCompactNumber(getBoundaryWaysProcessed())));
                    sb.append(String.format(" │ \033[35mRelations:\033[0m %s", formatCompactNumber(getRelationsFound())));

                } else if (phase.contains("1.1.3")) {
                    long nodesPerSec = phaseSeconds > 0 ? (long) (getNodesCached() / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mCaching Node Coordinates\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mNodes Cached:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getNodesCached()), formatCompactRate(nodesPerSec)));
                    sb.append(String.format(" │ \033[36mQueue:\033[0m %s", formatQueueStatus()));
                    sb.append(String.format(" │ \033[37mThreads:\033[0m %d", getActiveThreads()));

                } else if (phase.contains("1.2:")) {
                    long nodesPerSec = phaseSeconds > 0 ? (long) (getNodesCached() / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mCaching Node Coordinates\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mNodes Cached:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getNodesCached()), formatCompactRate(nodesPerSec)));
                    sb.append(String.format(" │ \033[36mQueue:\033[0m %s", formatQueueStatus()));
                    sb.append(String.format(" │ \033[37mThreads:\033[0m %d", getActiveThreads()));

                } else if (phase.contains("Grouping historical")) {
                    long versionsRead = getHistoryVersionsRead();
                    long versionsTotal = getHistoryVersionsTotal();
                    long versionsPerSec = phaseSeconds > 0 ? (long) (versionsRead / phaseSeconds) : 0;
                    long groupsPerSec = phaseSeconds > 0 ? (long) (getHistoryGroupsProcessed() / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mGrouping Historical Versions\033[0m", formatTime(elapsed)));
                    if (versionsTotal > 0) {
                        double percent = Math.clamp(versionsRead * 100.0 / versionsTotal, 0.0, 100.0);
                        sb.append(String.format(" │ \033[32mVersions:\033[0m %s / %s \033[35m(%.1f%%)\033[0m \033[33m(%s/s)\033[0m",
                                                formatCompactNumber(versionsRead), formatCompactNumber(versionsTotal),
                                                percent, formatCompactRate(versionsPerSec)));
                    } else {
                        sb.append(String.format(" │ \033[32mVersions:\033[0m %s \033[33m(%s/s)\033[0m",
                                                formatCompactNumber(versionsRead), formatCompactRate(versionsPerSec)));
                    }
                    sb.append(String.format(" │ \033[34mGroups:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getHistoryGroupsProcessed()), formatCompactRate(groupsPerSec)));
                    if (versionsTotal > 0) {
                        long remaining = Math.max(0, versionsTotal - versionsRead);
                        if (remaining > 0 && versionsPerSec > 0) {
                            long etaMs = (long) (remaining / (double) versionsPerSec * 1000.0);
                            sb.append(String.format(" │ \033[37mETA:\033[0m %s", formatTime(etaMs)));
                        } else {
                            sb.append(" │ \033[37mETA:\033[0m \033[32mdone\033[0m");
                        }
                    }
                    sb.append(String.format(" │ \033[37mThreads:\033[0m %d", getActiveThreads()));

                } else if (phase.contains("1.3:")) {
                    long boundsPerSec = phaseSeconds > 0 ? (long) (getBoundariesProcessed() / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mProcessing Admin Boundaries\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mBoundaries:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getBoundariesProcessed()), formatCompactRate(boundsPerSec)));
                    sb.append(String.format(" │ \033[37mThreads:\033[0m %d", getActiveThreads()));

                } else if (phase.contains("1.4")) {
                    long buildingsPerSec = phaseSeconds > 0 ? (long) (getBuildingsProcessed() / phaseSeconds) : 0;
                    long expected = getBuildingsExpected() > 0 ? getBuildingsExpected() : getBuildingsFound();
                    double percentage = expected > 0 ? (double) getBuildingsProcessed() / expected * 100.0 : 0.0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mProcessing Building Boundaries\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mBuildings:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getBuildingsProcessed()), formatCompactRate(buildingsPerSec)));
                    sb.append(String.format(" │ \033[35mProgress:\033[0m %.2f%%", percentage));
                    sb.append(String.format(" │ \033[37mThreads:\033[0m %d", getActiveThreads()));

                } else if (phase.contains("1.5")) {
                    long scannedPerSec = phaseSeconds > 0 ? (long) (getPoiIndexEntriesScanned() / phaseSeconds) : 0;
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mPreparing POI Sharding\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mPOI Index Scanned:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(getPoiIndexEntriesScanned()), formatCompactRate(scannedPerSec)));

                } else if (phase.contains("2.1")) {
                    long poisPerSec = phaseSeconds > 0 ? (long) (getPoisProcessed() / phaseSeconds) : 0;
                    long poisReadSec = phaseSeconds > 0 ? (long) (getPoiIndexRecRead() / phaseSeconds) : 0;
                    long total = getPoiIndexTotal();
                    if (total <= 0) {
                        total = getPoiIndexRecRead();
                    }
                    if (total <= 0) {
                        total = getNodesFound() + getWaysProcessed();
                    }
                    double percentage = total > 0 ? (double) getPoisProcessed() / total * 100.0 : 0.0;
                    percentage = Math.clamp(percentage, 0.0, 100.0);

                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mProcessing POIs & Sharding\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mPOI Index Rec Read:\033[0m %s \033[33m%s\033[0m", formatCompactNumber(getPoiIndexRecRead()), isPoiIndexRecReadDone() ? "(done)" : String.format("(%s/s)", formatCompactRate(poisReadSec))));
                    sb.append(String.format(" │ \033[32mPOIs Processed:\033[0m %s \033[33m(%s/s)\033[0m", formatCompactNumber(getPoisProcessed()), formatCompactRate(poisPerSec)));
                    sb.append(String.format(" │ \033[35mProgress:\033[0m %.2f%%", percentage));
                    if (getQueueCapacity() > 0) {
                        sb.append(String.format(" │ \033[36mQueue:\033[0m %s", formatQueueStatus()));
                    }
                    sb.append(String.format(" │ \033[37mThreads:\033[0m %d", getActiveThreads()));

                } else if (phase.contains("2.2")) {
                    long compactionElapsed = System.currentTimeMillis() - getCompactionStartTime();
                    double compactionPhaseSeconds = compactionElapsed / 1000.0;
                    long shardsCompacted = getCompactionEntriesProcessed();
                    long shardsPerSec = compactionPhaseSeconds > 0 ? (long) (shardsCompacted / compactionPhaseSeconds) : 0;
                    long remaining = getCompactionEntriesRemaining();
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mCompacting POIs\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mShards Compacted:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(shardsCompacted), formatCompactRate(shardsPerSec)));
                    sb.append(String.format(" │ \033[37mRemaining:\033[0m %s", formatCompactNumber(remaining)));

                } else if (phase.contains("2.3")) {
                    long compactionElapsed = System.currentTimeMillis() - getCompactionStartTime();
                    double compactionPhaseSeconds = compactionElapsed / 1000.0;
                    long shardsCompacted = getCompactionEntriesProcessed();
                    long shardsPerSec = compactionPhaseSeconds > 0 ? (long) (shardsCompacted / compactionPhaseSeconds) : 0;
                    long remaining = getCompactionEntriesRemaining();
                    sb.append(String.format("\033[1;36m[%s]\033[0m \033[1mCompacting Buildings\033[0m", formatTime(elapsed)));
                    sb.append(String.format(" │ \033[32mShards Compacted:\033[0m %s \033[33m(%s/s)\033[0m",
                                            formatCompactNumber(shardsCompacted), formatCompactRate(shardsPerSec)));
                    sb.append(String.format(" │ \033[37mRemaining:\033[0m %s", formatCompactNumber(remaining)));

                } else {
                    sb.append(String.format("\033[1;36m[%s]\033[0m %s", formatTime(elapsed), phase));
                }

                sb.append(String.format(" │ \033[31mHeap:\033[0m %s", getMemoryStats()));

                if (isTty) {
                    System.out.print(sb);
                    System.out.flush();
                } else {
                    System.out.println(sb);
                }

                try {
                    Thread.sleep(sleepMillis);
                } catch (InterruptedException e) {
                    break;
                }
            }
            if (isTty) System.out.println();
        });
    }

    public void printFinalStatistics() {
        System.out.println("\n\033[1;36m" + "═".repeat(80) + "\n" + centerText("🎯 FINAL IMPORT STATISTICS") + "\n" + "═".repeat(80) + "\033[0m");

        long totalTime = Math.max(1, getTotalTime());
        double totalSeconds = totalTime / 1000.0;

        long discoveryMs = getPhaseDuration(1);
        long nodeCacheMs = getPhaseDuration(3);
        long adminBoundariesMs = getPhaseDurationMatching("administrative", "boundar");
        long buildingBoundariesMs = getPhaseDurationMatching("building", "boundar");
        long poiShardingMs = getPhaseDuration(7);

        System.out.printf("\n\033[1;37m⏱️  Total Import Time:\033[0m \033[1;33m%s\033[0m%n%n", formatTime(getTotalTime()));

        System.out.println("\033[1;37m📊 Processing Summary:\033[0m");
        System.out.println("┌─────────────────────┬─────────────────┬───────────────┬─────────────────┐");
        System.out.println("│ \033[1mEntity Type\033[0m         │ \033[1mTotal Count\033[0m     │ \033[1mStep Time\033[0m     │ \033[1mAvg Speed\033[0m       │");
        System.out.println("├─────────────────────┼─────────────────┼───────────────┼─────────────────┤");
        printStatRow("PBF Entities", "\033[32m", getEntitiesRead(), discoveryMs);
        printStatRow("Nodes Found", "\033[37m", getNodesFound(), discoveryMs);
        printStatRow("Nodes Cached", "\033[34m", getNodesCached(), nodeCacheMs);
        printStatRow("Ways Processed", "\033[35m", getWaysProcessed(), discoveryMs);
        printStatRow("Boundaries", "\033[36m", getBoundariesProcessed(), adminBoundariesMs);
        printStatRow("Buildings Found", "\033[31m", getBuildingsFound(), discoveryMs);
        printStatRow("Buildings Processed", "\033[31m", getBuildingsProcessed(), buildingBoundariesMs);
        printStatRow("POIs Created", "\033[33m", getPoisProcessed(), poiShardingMs);
        if (getHistoryVersionsRead() > 0) {
            printStatRow("History Versions", "\033[32m", getHistoryVersionsRead(), getPhaseDuration(4));
            printStatRow("History Groups", "\033[34m", getHistoryGroupsProcessed(), getPhaseDuration(4));
        }
        System.out.println("└─────────────────────┴─────────────────┴───────────────┴─────────────────┘");

        long stepTotalMs = 0;
        for (int step = 1; step <= TOTAL_STEPS; step++) {
            stepTotalMs += getPhaseDuration(step);
        }
        long postProcessingMs = Math.max(0L, getTotalTime() - stepTotalMs);

        System.out.println("\n\033[1;37m⏱️  Step Timings:\033[0m");
        int nameWidth = "Step".length();
        for (int step = 1; step <= TOTAL_STEPS; step++) {
            nameWidth = Math.max(nameWidth, getStepName(step).length());
        }
        nameWidth = Math.max(nameWidth, "Setup / compaction / metadata".length());
        String nameBorder = "─".repeat(nameWidth + 2);
        System.out.println("┌────┬" + nameBorder + "┬──────────────┬────────┐");
        System.out.printf("│ %-2s │ %-" + nameWidth + "s │ %12s │ %6s │%n",
                "#", "Step", "Duration", "Share");
        System.out.println("├────┼" + nameBorder + "┼──────────────┼────────┤");
        for (int step = 1; step <= TOTAL_STEPS; step++) {
            printTimingRow(String.valueOf(step), getStepName(step), getPhaseDuration(step), totalTime, nameWidth);
        }
        if (postProcessingMs > 0) {
            printTimingRow("-", "Setup / compaction / metadata", postProcessingMs, totalTime, nameWidth);
        }
        System.out.println("└────┴" + nameBorder + "┴──────────────┴────────┘");

        long totalObjects = getNodesFound() + getNodesCached() + getWaysProcessed() + 
                            getBoundariesProcessed() + getBuildingsProcessed() + getPoisProcessed();
        System.out.printf("%n\033[1;37m🚀 Overall Throughput:\033[0m \033[1;32m%s objects\033[0m processed at \033[1;33m%s objects/sec\033[0m%n",
                          formatCompactNumber(totalObjects),
                          formatCompactNumber((long) (totalObjects / totalSeconds)));

        System.out.printf("\033[1;37m💾 Database Operations:\033[0m \033[1;36m%s writes\033[0m%n",
                          formatCompactNumber(getRocksDbWrites()));

        System.out.println("\n\033[1;37m📦 Dataset Size:\033[0m " + formatSize(getDatasetBytes()));
        System.out.println("  • poi_shards     :  " + formatSize(getShardsBytes()));
        System.out.println("  • boundaries     :  " + formatSize(getBoundariesBytes()));
        System.out.println("  • building_shards:  " + formatSize(getBuildingsBytes()));

        System.out.println("\n\033[1;37m🧹 Temporary DBs:\033[0m " + formatSize(getTmpTotalBytes()));
        synchronized (tmpDbSizes) {
            if (!tmpDbSizes.isEmpty()) {
                int labelWidth = tmpDbSizes.keySet().stream().mapToInt(String::length).max().orElse(12) + 1;
                for (Map.Entry<String, Long> entry : tmpDbSizes.entrySet()) {
                    System.out.printf("  • %-" + labelWidth + "s %s%n",
                            entry.getKey() + ":", formatSize(entry.getValue()));
                }
            } else {
                System.out.println("  • grid_index:         " + formatSize(getTmpGridBytes()));
                System.out.println("  • building_grid_index:" + formatSize(getTmpBuildingGridBytes()));
                System.out.println("  • node_cache:         " + formatSize(getTmpNodeBytes()));
                System.out.println("  • way_index:          " + formatSize(getTmpWayBytes()));
                System.out.println("  • boundary_way_index: " + formatSize(getTmpBoundaryWayBytes()));
                System.out.println("  • needed_nodes:       " + formatSize(getTmpNeededBytes()));
                System.out.println("  • rel_index:          " + formatSize(getTmpRelBytes()));
                System.out.println("  • poi_index:          " + formatSize(getTmpPoiBytes()));
                System.out.println("  • append_index:       " + formatSize(getTmpAppendBytes()));
            }
        }
        System.out.println();
    }

    public void printOutcomeAndErrors() {
        long err = getErrorsTotal();
        long denominator = Math.max(1L, getEntitiesRead());
        double rate = (double) err / (double) denominator;

        String outcome = (rate >= DEGRADED_WARN_RATE) ? "DEGRADED" : "OK";
        System.out.println("\n\033[1;36mIMPORT OUTCOME: " + outcome
                                   + " | errors=" + err
                                   + " | entitiesRead=" + denominator
                                   + " | errorRate=" + String.format(Locale.ROOT, "%.6f%%", rate * 100.0)
                                   + "\033[0m");

        if (err == 0) {
            return;
        }

        System.err.println("\n=== Import errors summary (best-effort) ===");
        System.err.println("totalErrors=" + err);
        System.err.println("topBuckets=" + Math.min(10, errorBuckets.size()) + "/" + errorBuckets.size());

        errorBuckets.entrySet().stream()
                .sorted((a, b) -> Long.compare(b.getValue().get(), a.getValue().get()))
                .limit(10)
                .forEach(e -> System.err.println("  " + e.getValue().get() + "x " + e.getKey()));

        if (!errorSamples.isEmpty()) {
            System.err.println("\nSamples (first " + errorSamples.size() + "):");
            for (String s : errorSamples) {
                System.err.println("  " + s);
            }
        }

        System.err.println("=== End import errors summary ===\n");
    }

    private void printStatRow(String label, String color, long count, long durationMs) {
        double seconds = Math.max(1L, durationMs) / 1000.0;
        double rate = count / seconds;
        String rateText;
        if (rate >= 1000) {
            rateText = formatCompactNumber((long) rate);
        } else if (rate >= 10) {
            rateText = String.format(Locale.ROOT, "%.0f", rate);
        } else {
            rateText = String.format(Locale.ROOT, "%.2f", rate);
        }
        System.out.printf("│ %s%-19s\033[0m │ %15s │ %13s │ %13s/s │%n",
                          color,
                          label,
                          formatCompactNumber(count),
                          formatTime(durationMs),
                          rateText);
    }

    private void printTimingRow(String step, String name, long durationMs, long totalTimeMs, int nameWidth) {
        double share = totalTimeMs > 0 ? durationMs * 100.0 / totalTimeMs : 0.0;
        System.out.printf("│ %-2s │ %-" + nameWidth + "s │ %12s │ %5.1f%% │%n",
                          step,
                          name,
                          formatTime(durationMs),
                          share);
    }

    private String formatTime(long ms) {
        long s = ms / 1000;
        return String.format("%d:%02d:%02d", s / 3600, (s % 3600) / 60, s % 60);
    }

    private String formatCompactNumber(long n) {
        if (n < 1000) return String.valueOf(n);
        if (n < 1_000_000) return String.format(Locale.ROOT, "%.2fk", n / 1000.0);
        if (n < 1_000_000_000) return String.format(Locale.ROOT, "%.3fM", n / 1_000_000.0);
        return String.format(Locale.ROOT, "%.3fB", n / 1_000_000_000.0);
    }

    private String formatQueueStatus() {
        long items = getQueueItems();
        long cap = getQueueCapacity();
        if (cap > 0) {
            long pct = Math.clamp(items * 100 / cap, 0, 100);
            return String.format("%s/%s (%d%%)", formatCompactNumber(items), formatCompactNumber(cap), pct);
        }
        return formatCompactNumber(items);
    }

    private String formatCompactRate(long n) {
        if (n < 1000) return String.valueOf(n);
        if (n < 1_000_000) return String.format(Locale.ROOT, "%.1fk", n / 1000.0);
        return String.format(Locale.ROOT, "%.1fM", n / 1_000_000.0);
    }

    private String formatSize(long bytes) {
        if (bytes < 1024) return bytes + " B";
        double kb = bytes / 1024.0;
        if (kb < 1024) return String.format("%.1f KB", kb);
        double mb = kb / 1024.0;
        if (mb < 1024) return String.format("%.1f MB", mb);
        double gb = mb / 1024.0;
        if (gb < 1024) return String.format("%.2f GB", gb);
        double tb = gb / 1024.0;
        return String.format("%.2f TB", tb);
    }

    private String centerText(String text) {
        int pad = (80 - text.length()) / 2;
        return " ".repeat(Math.max(0, pad)) + text;
    }


    public void printPhaseHeader(String phase) {
        System.out.println("\n\033[1;36m" + "─".repeat(80) + "\n" + phase + "\n" + "─".repeat(80) + "\033[0m");
    }

    public void printError(String message) {
        System.out.println("\n\033[1;31m" + "=".repeat(80) + "\n" + centerText(message) + "\n" + "=".repeat(80) + "\033[0m");
    }

    public void printPhaseSummary(String phaseName, long phaseStartTime) {
        long phaseTime = System.currentTimeMillis() - phaseStartTime;
        System.out.printf("\n\u001B[1;32m✓ %s COMPLETED\u001B[0m \u001B[2m(%s)\u001B[0m%n", phaseName, formatTime(phaseTime));
    }

    public void printHistoryGroupingSummary() {
        long versions = getHistoryVersionsRead();
        long groups = getHistoryGroupsProcessed();
        long elapsedMs = Math.max(1L, System.currentTimeMillis() - getPhaseStartTime());
        long versionsPerSec = (long) (versions / (elapsedMs / 1000.0));
        System.out.printf("\n\u001B[1;32m✓ Historical version grouping:\u001B[0m %s versions in %s groups \u001B[2m(%s, %s versions/s)\u001B[0m%n",
                          formatCompactNumber(versions),
                          formatCompactNumber(groups),
                          formatTime(elapsedMs),
                          formatCompactRate(versionsPerSec));
    }
}
