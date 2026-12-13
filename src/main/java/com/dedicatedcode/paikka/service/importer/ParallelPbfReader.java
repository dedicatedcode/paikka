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
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.importer;

import de.topobyte.osm4j.pbf.protobuf.Fileformat;
import de.topobyte.osm4j.pbf.protobuf.Osmformat;
import de.topobyte.osm4j.pbf.util.PbfUtil;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

/**
 * Bounded-memory parallel OSM PBF block reader.
 *
 * <p>Reads raw compressed {@code OSMData} blobs sequentially on a single I/O thread and
 * decompresses/parses {@link Osmformat.PrimitiveBlock} instances in parallel across worker
 * threads. During the first scan it records each block's byte offset and entity-type flags
 * so subsequent passes can skip blocks that do not contain the requested entity type.</p>
 */
final class ParallelPbfReader {

    private static final int READ_BUFFER_BYTES = 4 * 1024 * 1024;
    private static final RawBlock POISON = new RawBlock(-1, 0L, null);

    record BlockRef(long blobOffset, int blobSize, boolean hasNodes, boolean hasWays, boolean hasRelations) {
    }

    interface WorkerSession extends AutoCloseable {
        void accept(Osmformat.PrimitiveBlock block, int blockIndex, long blobOffset, int blobSize) throws Exception;

        @Override
        void close() throws Exception;
    }

    @FunctionalInterface
    interface WorkerSessionFactory {
        WorkerSession create() throws Exception;
    }

    private record RawBlock(int index, long offset, byte[] blobBytes) {
    }

    private ParallelPbfReader() {
    }

    static List<BlockRef> scanAllBlocks(Path pbfFile,
                                        int threads,
                                        ImportStatistics stats,
                                        WorkerSessionFactory sessionFactory) throws Exception {
        int numWorkers = Math.max(1, threads);
        int queueCap = Math.max(4, numWorkers * 2);
        BlockingQueue<RawBlock> queue = new ArrayBlockingQueue<>(queueCap);
        List<BlockRef> blockRefs = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(numWorkers);

        List<Thread> workers = startWorkers(numWorkers, queue, failure, latch, stats,
                sessionFactory, blockRefs);

        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(Files.newInputStream(pbfFile), READ_BUFFER_BYTES))) {
            long offset = 0L;
            int blockIndex = 0;
            while (failure.get() == null) {
                int headerLen;
                try {
                    headerLen = in.readInt();
                } catch (EOFException eof) {
                    break;
                }
                offset += 4;
                byte[] headerBytes = in.readNBytes(headerLen);
                if (headerBytes.length < headerLen) {
                    throw new EOFException("Truncated PBF BlobHeader at offset " + offset);
                }
                offset += headerLen;

                Fileformat.BlobHeader header = Fileformat.BlobHeader.parseFrom(headerBytes);
                int dataSize = header.getDatasize();
                long blobOffset = offset;
                if ("OSMData".equals(header.getType())) {
                    byte[] blobBytes = in.readNBytes(dataSize);
                    if (blobBytes.length < dataSize) {
                        throw new EOFException("Truncated PBF Blob at offset " + blobOffset);
                    }
                    offset += dataSize;
                    offerOrAbort(queue, new RawBlock(blockIndex++, blobOffset, blobBytes), failure);
                } else {
                    skipFully(in, dataSize);
                    offset += dataSize;
                }
            }
        } catch (Throwable t) {
            failure.compareAndSet(null, t);
        } finally {
            signalShutdown(queue, workers, numWorkers, failure);
            latch.await();
        }

        rethrowIfFailed(failure.get());
        blockRefs.sort(Comparator.comparingLong(BlockRef::blobOffset));
        return new ArrayList<>(blockRefs);
    }

    static void scanSelectedBlocks(Path pbfFile,
                                   List<BlockRef> blocks,
                                   Predicate<BlockRef> filter,
                                   int threads,
                                   ImportStatistics stats,
                                   WorkerSessionFactory sessionFactory) throws Exception {
        List<BlockRef> selected = new ArrayList<>();
        for (BlockRef ref : blocks) {
            if (filter.test(ref)) {
                selected.add(ref);
            }
        }
        if (selected.isEmpty()) {
            return;
        }

        int numWorkers = Math.clamp(threads, 1, selected.size());
        int queueCap = Math.max(4, numWorkers * 2);
        BlockingQueue<RawBlock> queue = new ArrayBlockingQueue<>(queueCap);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(numWorkers);

        List<Thread> workers = startWorkers(numWorkers, queue, failure, latch, stats,
                sessionFactory, null);

        try (FileChannel channel = FileChannel.open(pbfFile, StandardOpenOption.READ)) {
            int idx = 0;
            for (BlockRef ref : selected) {
                if (failure.get() != null) {
                    break;
                }
                byte[] blobBytes = new byte[ref.blobSize()];
                ByteBuffer bb = ByteBuffer.wrap(blobBytes);
                long pos = ref.blobOffset();
                while (bb.hasRemaining()) {
                    int read = channel.read(bb, pos);
                    if (read < 0) {
                        throw new EOFException("Truncated PBF Blob at offset " + pos);
                    }
                    pos += read;
                }
                offerOrAbort(queue, new RawBlock(idx++, ref.blobOffset(), blobBytes), failure);
            }
        } catch (Throwable t) {
            failure.compareAndSet(null, t);
        } finally {
            signalShutdown(queue, workers, numWorkers, failure);
            latch.await();
        }

        rethrowIfFailed(failure.get());
    }

    private static List<Thread> startWorkers(int numWorkers,
                                             BlockingQueue<RawBlock> queue,
                                             AtomicReference<Throwable> failure,
                                             CountDownLatch latch,
                                             ImportStatistics stats,
                                             WorkerSessionFactory sessionFactory,
                                             List<BlockRef> blockRefs) {
        List<Thread> workers = new ArrayList<>(numWorkers);
        for (int i = 0; i < numWorkers; i++) {
            Thread worker = Thread.ofPlatform().name("pbf-worker-" + i).start(() -> {
                if (stats != null) {
                    stats.incrementActiveThreads();
                }
                Inflater inflater = new Inflater();
                try (WorkerSession session = sessionFactory.create()) {
                    while (true) {
                        RawBlock raw = queue.take();
                        if (raw == POISON) {
                            break;
                        }
                        if (failure.get() != null) {
                            continue;
                        }
                        Osmformat.PrimitiveBlock block = parsePrimitiveBlock(raw.blobBytes(), inflater);
                        if (blockRefs != null) {
                            boolean hasNodes = false;
                            boolean hasWays = false;
                            boolean hasRelations = false;
                            for (int g = 0; g < block.getPrimitivegroupCount(); g++) {
                                Osmformat.PrimitiveGroup group = block.getPrimitivegroup(g);
                                if (group.hasDense() || group.getNodesCount() > 0) hasNodes = true;
                                if (group.getWaysCount() > 0) hasWays = true;
                                if (group.getRelationsCount() > 0) hasRelations = true;
                            }
                            blockRefs.add(new BlockRef(raw.offset(), raw.blobBytes().length,
                                    hasNodes, hasWays, hasRelations));
                        }
                        session.accept(block, raw.index(), raw.offset(), raw.blobBytes().length);
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    inflater.end();
                    if (stats != null) {
                        stats.decrementActiveThreads();
                    }
                    latch.countDown();
                }
            });
            workers.add(worker);
        }
        return workers;
    }

    private static Osmformat.PrimitiveBlock parsePrimitiveBlock(byte[] blobBytes, Inflater inflater)
            throws IOException {
        Fileformat.Blob blob = Fileformat.Blob.parseFrom(blobBytes);
        if (blob.hasRaw()) {
            return Osmformat.PrimitiveBlock.parseFrom(blob.getRaw());
        }
        if (blob.hasZlibData()) {
            byte[] compressed = blob.getZlibData().toByteArray();
            byte[] raw = new byte[blob.getRawSize()];
            inflater.reset();
            inflater.setInput(compressed);
            try {
                int offset = 0;
                while (offset < raw.length && !inflater.finished()) {
                    int count = inflater.inflate(raw, offset, raw.length - offset);
                    if (count == 0) {
                        if (inflater.needsInput() || inflater.needsDictionary()) {
                            break;
                        }
                    }
                    offset += count;
                }
            } catch (DataFormatException e) {
                throw new IOException("Failed to inflate PBF zlib block", e);
            }
            return Osmformat.PrimitiveBlock.parseFrom(raw);
        }
        return Osmformat.PrimitiveBlock.parseFrom(PbfUtil.getBlockData(blob).getBlobData());
    }

    private static void offerOrAbort(BlockingQueue<RawBlock> queue,
                                     RawBlock item,
                                     AtomicReference<Throwable> failure) throws InterruptedException {
        while (failure.get() == null) {
            if (queue.offer(item, 100, java.util.concurrent.TimeUnit.MILLISECONDS)) {
                return;
            }
        }
    }

    private static void signalShutdown(BlockingQueue<RawBlock> queue,
                                       List<Thread> workers,
                                       int numWorkers,
                                       AtomicReference<Throwable> failure) {
        if (failure.get() != null) {
            queue.clear();
        }
        for (int i = 0; i < numWorkers; i++) {
            try {
                queue.put(POISON);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                for (Thread worker : workers) {
                    worker.interrupt();
                }
                break;
            }
        }
    }

    private static void skipFully(DataInputStream in, int bytes) throws IOException {
        int remaining = bytes;
        while (remaining > 0) {
            int skipped = in.skipBytes(remaining);
            if (skipped == 0) {
                if (in.read() < 0) {
                    throw new EOFException("Unexpected EOF while skipping PBF block");
                }
                remaining--;
            } else {
                remaining -= skipped;
            }
        }
    }

    private static void rethrowIfFailed(Throwable failure) throws Exception {
        switch (failure) {
            case null -> {
                return;
            }
            case Exception e -> throw e;
            case Error e -> throw e;
            default -> {
            }
        }
        throw new RuntimeException(failure);
    }
}
