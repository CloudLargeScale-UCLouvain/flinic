package be.uclouvain.flink.connector.rdma.source;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** One split per subtask; with a control port, forwards checkpoints to the NIC and tells it where to resume. */
public class RDMASplitEnumerator implements SplitEnumerator<RDMASplit, String> {
    private static final Logger LOG = LoggerFactory.getLogger(RDMASplitEnumerator.class);
    private static final String STATE = "rdma-ft-v1";

    private final String address;
    private final int firstPort;
    private final int controlPort;

    private final SplitEnumeratorContext<RDMASplit> context;

    // Fault tolerance, only touched from the coordinator thread
    private final Map<Integer, Map<Integer, Long>> readyReaders = new HashMap<>();
    private ServerSocket server;
    private Socket nic;
    private boolean nicStarted;
    private boolean nicBye;
    private volatile boolean closed;

    public RDMASplitEnumerator(SplitEnumeratorContext<RDMASplit> context, String address, int firstPort) {
        this(context, address, firstPort, -1);
    }

    public RDMASplitEnumerator(SplitEnumeratorContext<RDMASplit> context, String address, int firstPort, int controlPort) {
        this.context = context;
        this.address = address;
        this.firstPort = firstPort;
        this.controlPort = controlPort;
    }

    @Override
    public void start() {
        int parallelism = context.currentParallelism();
        LOG.info("Starting enumerator: currentParallelism={}, controlPort={}", parallelism, controlPort);
        if (controlPort <= 0) {
            return;
        }
        try {
            server = new ServerSocket();
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress(controlPort));
        } catch (IOException e) {
            throw new FlinkRuntimeException("Cannot listen on control port " + controlPort, e);
        }
        Thread acceptor = new Thread(this::acceptLoop, "rdma-ft-accept-" + controlPort);
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = server.accept();
                socket.setTcpNoDelay(true);
                context.runInCoordinatorThread(() -> onNicConnected(socket));
            } catch (IOException e) {
                if (!closed) {
                    LOG.warn("Control accept failed", e);
                }
                return;
            }
        }
    }

    private void onNicConnected(Socket socket) {
        if (nic != null && nicStarted) {
            // A second NIC process while a session runs: the first one died, so restart everything.
            closeQuietly(socket);
            throw new FlinkRuntimeException("FliNIC ingestion reconnected mid-session on port " + controlPort);
        }
        closeQuietly(nic);
        nic = socket;
        nicBye = false;
        LOG.info("FliNIC ingestion connected on control port {} from {}", controlPort, socket.getRemoteSocketAddress());
        Thread reader = new Thread(() -> readLoop(socket), "rdma-ft-read-" + controlPort);
        reader.setDaemon(true);
        reader.start();
    }

    private void readLoop(Socket socket) {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII))) {
            String line;
            while ((line = in.readLine()) != null) {
                String msg = line.trim();
                context.runInCoordinatorThread(() -> onNicMessage(socket, msg));
            }
        } catch (IOException e) {
            LOG.info("Control channel read ended: {}", e.getMessage());
        }
        if (!closed) {
            context.runInCoordinatorThread(() -> onNicLost(socket));
        }
    }

    private void onNicMessage(Socket socket, String msg) {
        if (socket != nic) {
            return;
        }
        if (msg.startsWith("HELLO")) {
            LOG.info("FliNIC ingestion says {}", msg);
            maybeStartNic();
        } else if (msg.equals("BYE")) {
            LOG.info("FliNIC ingestion finished cleanly");
            nicBye = true;
        } else {
            LOG.warn("Unknown control message: {}", msg);
        }
    }

    private void onNicLost(Socket socket) {
        if (socket != nic || closed) {
            return;
        }
        nic = null;
        if (nicStarted && !nicBye) {
            throw new FlinkRuntimeException("FliNIC ingestion lost its control channel on port " + controlPort);
        }
        LOG.info("FliNIC ingestion disconnected before START (or after BYE)");
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (!(sourceEvent instanceof RDMAReaderReadyEvent)) {
            LOG.warn("Unknown source event {} from subtask {}", sourceEvent, subtaskId);
            return;
        }
        Map<Integer, Long> offsets = ((RDMAReaderReadyEvent) sourceEvent).getOffsets();
        LOG.info("Subtask {} ready, restored offsets {}", subtaskId, offsets);
        if (nicStarted) {
            // Tasks restarted without a coordinator reset (failover-strategy full): the NIC session is
            // stale, so drop it -- the NIC exits on EOF, is relaunched and gets START from the restored cut.
            LOG.warn("Subtask {} restarted while the NIC session runs, starting a new session", subtaskId);
            closeQuietly(nic);
            nic = null;
            nicStarted = false;
            readyReaders.clear();
        }
        readyReaders.put(subtaskId, offsets);
        maybeStartNic();
    }

    private void maybeStartNic() {
        if (controlPort <= 0 || nicStarted || nic == null || readyReaders.size() < context.currentParallelism()) {
            return;
        }
        // All subtasks restored the same cut; the minimum is only a safety net against a mismatch.
        Map<Integer, Long> start = new TreeMap<>();
        for (Map<Integer, Long> offsets : readyReaders.values()) {
            offsets.forEach((p, off) -> start.merge(p, off, Math::min));
            if (!readyReaders.values().iterator().next().equals(offsets)) {
                LOG.warn("Subtasks restored different offsets: {}", readyReaders);
            }
        }
        StringBuilder sb = new StringBuilder("START ").append(start.size());
        start.forEach((p, off) -> sb.append(' ').append(p).append(':').append(off));
        send(sb.toString());
        nicStarted = true;
        LOG.info("FliNIC ingestion started with {}", sb);
    }

    private void send(String line) {
        try {
            OutputStream out = nic.getOutputStream();
            out.write((line + "\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
        } catch (IOException e) {
            throw new FlinkRuntimeException("Control channel write failed: " + line, e);
        }
    }

    @Override
    public void handleSplitRequest(int i, @Nullable String s) {
        addReader(i);
    }

    @Override
    public void addSplitsBack(List<RDMASplit> list, int i) {
        // no-op: a restored reader gets its split (with offsets) back from its own state
    }

    @Override
    public void addReader(int i) {
        int port = firstPort + i;
        RDMASplit split = new RDMASplit(address, port);
        LOG.info("Assigning split {} to subtask {}", split, i);
        context.assignSplit(split, i);
    }

    @Override
    public String snapshotState(long checkpointId) throws Exception {
        if (controlPort > 0) {
            if (!nicStarted || nic == null) {
                throw new IllegalStateException("FliNIC ingestion not running, cannot inject checkpoint " + checkpointId);
            }
            // Runs before the tasks get the trigger RPC: the NIC injects marker `checkpointId` on all queues.
            send("CKPT " + checkpointId);
        }
        return STATE;
    }

    @Override
    public void close() throws IOException {
        closed = true;
        closeQuietly(nic);
        if (server != null) {
            server.close();
        }
    }

    private static void closeQuietly(Socket socket) {
        if (socket == null) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }
}
