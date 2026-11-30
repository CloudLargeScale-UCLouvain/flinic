package be.uclouvain.flink.connector.rdma.source;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.connector.source.ExternallyInducedSourceReader;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Reads the NIC's RDMA queues; a checkpoint is triggered once every connection delivered the NIC's marker. */
public class RDMAReader<T> implements ExternallyInducedSourceReader<T, RDMASplit> {

    private static final Logger LOG = LoggerFactory.getLogger(RDMAReader.class);
    private static final int EVENT_COUNT_HEADER_BYTES = Integer.BYTES;
    private static final int MESSAGE_LENGTH_BYTES = Integer.BYTES;
    private static final int MARKER = -1;  // n_events reported by native for a checkpoint marker

    private final SourceReaderContext context;
    private final int batchSize;
    private final int objectSize;
    private final int rdmaItemSize;
    private final int nthreads;
    private final CompletableFuture<Void> startFuture;
    private RDMASplit split;
    private RDMAConnection rdmaConnection;
    private ByteBuffer[] buffers;
    // One output per NIC queue: its own watermark (Flink takes the min), like Kafka's per-partition ones.
    private ReaderOutput<T> readerOutput;
    private SourceOutput<T>[] queueOutputs;
    private boolean started;
    private boolean connected;

    // Checkpoint alignment
    private long aligningCkpt = -1;
    // Newest checkpoint snapshotted or aborted here: its late markers are dropped
    private long finishedCkpt = -1;
    private final boolean[] aligned;
    private int alignedCount;
    private final Map<Integer, Long> alignedOffsets = new HashMap<>();
    private long alignStartNs;
    private long readyCkpt = -1;
    private boolean readyReported;
    private CompletableFuture<Void> snapshotDone;

    private int tid;

    private final MapFunction<ByteBuffer, T> mapper;

    public RDMAReader(
        SourceReaderContext context,
        int batchSize,
        int objectSize,
        int nthreads,
        MapFunction<ByteBuffer, T> mapper
    ) {
        this.context = context;
        this.batchSize = batchSize;
        this.objectSize = objectSize;
        this.rdmaItemSize = EVENT_COUNT_HEADER_BYTES + ((MESSAGE_LENGTH_BYTES + objectSize) * batchSize * 2);
        this.nthreads = nthreads;
        this.startFuture = new CompletableFuture<>();
        this.mapper = mapper;
        this.aligned = new boolean[nthreads];
    }

    @Override
    public void start() {
        LOG.trace("Starting Reader");
        this.tid = context.getIndexOfSubtask();
        int parallelism = context.currentParallelism();
        this.rdmaConnection = new RDMAConnection(tid, batchSize, rdmaItemSize, parallelism, nthreads);
        this.started = true;
        // Restored splits arrive before start(), fresh ones after it (from the enumerator).
        if (hasSplit()) {
            connect();
        }
    }

    private void connect() {
        if (connected) {
            return;
        }
        connected = true;
        // Before blocking on the NIC: the enumerator only lets the NIC start once every reader reported.
        context.sendSourceEventToCoordinator(new RDMAReaderReadyEvent(split.getOffsets()));

        LOG.info("[{}] Opening connection {} (restored offsets {})", tid, split.splitId(), split.getOffsets());
        int ret = rdmaConnection.open_connection(split.getAddress(), split.getPort());
        if (ret != 0) {
            throw new RuntimeException("RDMA open connection failed");
        }
        LOG.trace("Connection opened! {}", split.splitId());
        this.buffers = rdmaConnection.get_buffers();
        for (var buffer : this.buffers) {
            buffer.order(ByteOrder.LITTLE_ENDIAN);
        }

        LOG.trace("Got {} buffers for connection {}", this.buffers.length, split.splitId());
        startFuture.complete(null);
    }

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        boolean exit = false;

        if (!hasSplit() || !connected) {
            // should not happen thanks to the startFuture, but you never know
            LOG.trace("[{}] No split available", this.tid);
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (readyCkpt >= 0) {
            // Aligned: nothing more until Flink took the snapshot (shouldTriggerCheckpoint runs on this status).
            return InputStatus.NOTHING_AVAILABLE;
        }

        // RDMA polling
        rdmaConnection.clearBuffers();
        int n_wr = rdmaConnection.poll_queue();
        if (n_wr == -2) {
            exit = true;
        } else if (n_wr < 0) {
            throw new RuntimeException("RDMA Polling failed");
        }
        int queueId = rdmaConnection.current_queue_id();
        if (queueId < 0 || queueId >= buffers.length) {
            throw new RuntimeException("Invalid queue id from native: " + queueId);
        }
        ByteBuffer buffer = buffers[queueId];
        LOG.trace("[{} Q{}] Polled {} WRs", this.tid, queueId, n_wr);

        // Read each WR buffer
        for (int i = 0; i < n_wr; i++) {
            int index = rdmaConnection.indexesBuffer.get();
            int nEvents = rdmaConnection.nEventsBuffer.get();
            int byteLen = rdmaConnection.byteLensBuffer.get();
            if (nEvents < 0 && nEvents != MARKER) {
                throw new RuntimeException("Invalid event count from native: " + nEvents);
            }
            int slotsPerQueue = buffer.capacity() / rdmaItemSize;
            if (index < 0 || index >= slotsPerQueue) {
                throw new RuntimeException("Invalid snapshot index from native: " + index);
            }
            if (byteLen < EVENT_COUNT_HEADER_BYTES || byteLen > rdmaItemSize) {
                throw new RuntimeException("Invalid byte length from native: " + byteLen);
            }
            LOG.trace("[{} Q{}] --> Got {} events from index {} ({} bytes)", this.tid, queueId, nEvents, index, byteLen);

            int slotBase = index * rdmaItemSize;
            if (nEvents == MARKER) {
                // Native truncated the poll here and paused this connection.
                onMarker(queueId, buffer, slotBase);
                break;
            }

            // Read bounded WR payload and emit events
            int payloadEnd = slotBase + byteLen;
            buffer.limit(buffer.capacity());
            buffer.position(slotBase + EVENT_COUNT_HEADER_BYTES);
            buffer.limit(payloadEnd);
            SourceOutput<T> queueOutput = queueOutput(output, queueId);
            for (int j = 0; j < nEvents; j++) {
                T event = mapper.map(buffer);
                queueOutput.collect(event);
            }
            buffer.limit(buffer.capacity());
        }

        // Reset for next read
        buffer.clear();
        if (exit) {
            LOG.trace("[{}] EOF for Queue {}", this.tid, queueId);
            return InputStatus.END_OF_INPUT;
        }
        if (readyCkpt >= 0) {
            snapshotDone = new CompletableFuture<>();
            return InputStatus.NOTHING_AVAILABLE;
        }
        return InputStatus.MORE_AVAILABLE;
    }

    // Marker layout: [u32 0xFFFFFFFF][u64 ckpt_id][u32 n][n x (i32 partition, i64 next_offset)], little-endian.
    @SuppressWarnings("unchecked")
    private SourceOutput<T> queueOutput(ReaderOutput<T> output, int queueId) {
        if (queueOutputs == null) {
            readerOutput = output;
            queueOutputs = new SourceOutput[nthreads];
        }
        if (queueOutputs[queueId] == null) {
            queueOutputs[queueId] = output.createOutputForSplit(split.splitId() + "-q" + queueId);
        }
        return queueOutputs[queueId];
    }

    private void onMarker(int queueId, ByteBuffer buffer, int slotBase) {
        long ckptId = buffer.getLong(slotBase + 4);
        int n = buffer.getInt(slotBase + 12);
        if (ckptId <= finishedCkpt || (aligningCkpt >= 0 && ckptId < aligningCkpt)) {
            // Stale marker (late NIC thread, or an aborted checkpoint): drop it, keep reading.
            LOG.warn("[{}] Ignoring stale marker {} on queue {} (aligning {}, finished {})", tid, ckptId, queueId, aligningCkpt, finishedCkpt);
            rdmaConnection.resume_queue(queueId);
            return;
        }
        if (ckptId != aligningCkpt) {
            if (aligningCkpt >= 0) {
                // Queues paused on the older marker will deliver this newer one next: unpause them.
                LOG.warn("[{}] Checkpoint {} superseded by {} before alignment completed", tid, aligningCkpt, ckptId);
                for (int q = 0; q < aligned.length; q++) {
                    if (aligned[q] && q != queueId) {
                        rdmaConnection.resume_queue(q);
                    }
                }
            }
            resetAlignment();
            aligningCkpt = ckptId;
            alignStartNs = System.nanoTime();
        }
        int pos = slotBase + 16;
        for (int k = 0; k < n; k++) {
            alignedOffsets.put(buffer.getInt(pos), buffer.getLong(pos + 4));
            pos += 12;
        }
        if (!aligned[queueId]) {
            aligned[queueId] = true;
            alignedCount++;
        }
        if (alignedCount == nthreads) {
            readyCkpt = ckptId;
            readyReported = false;
            LOG.info("[{}] Checkpoint {} aligned in {} us, offsets {}", tid, ckptId,
                (System.nanoTime() - alignStartNs) / 1000, alignedOffsets);
        }
    }

    private void resetAlignment() {
        aligningCkpt = -1;
        alignedCount = 0;
        java.util.Arrays.fill(aligned, false);
        alignedOffsets.clear();
    }

    private void resume() {
        finishedCkpt = Math.max(finishedCkpt, Math.max(readyCkpt, aligningCkpt));
        readyCkpt = -1;
        resetAlignment();
        rdmaConnection.resume_all();
        if (snapshotDone != null) {
            snapshotDone.complete(null);
        }
    }

    @Override
    public Optional<Long> shouldTriggerCheckpoint() {
        if (readyCkpt >= 0 && !readyReported) {
            readyReported = true;
            return Optional.of(readyCkpt);
        }
        return Optional.empty();
    }

    @Override
    public List<RDMASplit> snapshotState(long checkpointId) {
        if (!hasSplit()) {
            return List.of();
        }
        if (checkpointId == readyCkpt) {
            // Every subtask stores the same cut: the union of all NIC threads' offsets.
            split = split.withOffsets(alignedOffsets);
            resume();
        } else {
            LOG.warn("[{}] Snapshot {} without its aligned marker (ready={}), keeping offsets {}",
                tid, checkpointId, readyCkpt, split.getOffsets());
        }
        return List.of(split);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        finishedCkpt = Math.max(finishedCkpt, checkpointId);
        if (checkpointId == aligningCkpt || checkpointId == readyCkpt) {
            LOG.warn("[{}] Checkpoint {} aborted during alignment, resuming", tid, checkpointId);
            resume();
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        if (readyCkpt >= 0 && snapshotDone != null) {
            return snapshotDone;
        }
        return this.startFuture;
    }

    @Override
    public void addSplits(List<RDMASplit> list) {
        if (list.size() != 1) {
            throw new RuntimeException("RDMAReader only supports one split");
        }
        RDMASplit newSplit = list.get(0);
        if (hasSplit()) {
            // On restore the enumerator re-assigns the split we already got back (with offsets) from state.
            LOG.info("[{}] Ignoring duplicate split {}, keeping {}", tid, newSplit, split);
            return;
        }
        LOG.trace("Adding one split to {}", tid);
        this.split = newSplit;
        if (started) {
            connect();
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        // no-op
    }

    @Override
    public void close() {
        LOG.trace("Closing reader");
        if (queueOutputs != null) {
            for (int q = 0; q < queueOutputs.length; q++) {
                if (queueOutputs[q] != null) {
                    readerOutput.releaseOutputForSplit(split.splitId() + "-q" + q);
                }
            }
        }
        if (rdmaConnection != null) {
            rdmaConnection.close_connection();
        }
    }

    private boolean hasSplit() {
        return split != null;
    }
}
