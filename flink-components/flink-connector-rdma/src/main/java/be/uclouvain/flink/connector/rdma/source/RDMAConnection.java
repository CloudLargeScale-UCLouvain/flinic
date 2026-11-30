package be.uclouvain.flink.connector.rdma.source;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.IntBuffer;

public class RDMAConnection {
    private static final int MAX_WR = 16;

    protected final IntBuffer indexesBuffer;
    protected final IntBuffer nEventsBuffer;
    protected final IntBuffer byteLensBuffer;
    protected final IntBuffer queueIdBuffer;
    protected final int batchSize;
    protected final int rdmaItemSize;
    private long handle;

    public RDMAConnection(int tid, int batchSize, int rdmaItemSize, int parallelism, int nthreads) {
        this.batchSize = batchSize;
        this.rdmaItemSize = rdmaItemSize;

        this.indexesBuffer = ByteBuffer.allocateDirect(Integer.BYTES * MAX_WR).order(ByteOrder.nativeOrder()).asIntBuffer();
        this.nEventsBuffer = ByteBuffer.allocateDirect(Integer.BYTES * MAX_WR).order(ByteOrder.nativeOrder()).asIntBuffer();
        this.byteLensBuffer = ByteBuffer.allocateDirect(Integer.BYTES * MAX_WR).order(ByteOrder.nativeOrder()).asIntBuffer();
        this.queueIdBuffer = ByteBuffer.allocateDirect(Integer.BYTES).order(ByteOrder.nativeOrder()).asIntBuffer();
        this.handle = init_native(indexesBuffer, nEventsBuffer, byteLensBuffer, queueIdBuffer, parallelism, nthreads);
        if (this.handle == 0L) {
            throw new RuntimeException("RDMA init failed");
        }
    }

    public void clearBuffers() {
        indexesBuffer.clear();
        nEventsBuffer.clear();
        byteLensBuffer.clear();
    }

    public void flipBuffers() {
        indexesBuffer.flip();
        nEventsBuffer.flip();
        byteLensBuffer.flip();
    }

    /** Hands the Java buffers to the native side and initialises its state. */
    private native long init_native(IntBuffer indexes, IntBuffer lens, IntBuffer byteLens, IntBuffer queueId, int parallelism, int nthreads);
    private native int open_connection_native(long handle, String host, int port);
    private native int close_connection_native(long handle);
    private native int poll_queue_native(long handle);
    private native ByteBuffer[] get_buffers_native(long handle);
    private native void resume_all_native(long handle);
    private native void resume_queue_native(long handle, int queue);

    public int open_connection(String host, int port) {
        return open_connection_native(requireHandle(), host, port);
    }

    public int close_connection() {
        if (handle == 0L) {
            return 0;
        }
        int ret = close_connection_native(handle);
        handle = 0L;
        return ret;
    }

    public int poll_queue() {
        return poll_queue_native(requireHandle());
    }

    public ByteBuffer[] get_buffers() {
        return get_buffers_native(requireHandle());
    }

    // Unpause every connection paused on a checkpoint marker.
    public void resume_all() {
        resume_all_native(requireHandle());
    }

    // Unpause one connection (a marker that is no longer part of the current alignment).
    public void resume_queue(int queue) {
        resume_queue_native(requireHandle(), queue);
    }

    public int current_queue_id() {
        return queueIdBuffer.get(0);
    }

    private long requireHandle() {
        if (handle == 0L) {
            throw new IllegalStateException("RDMA connection is closed");
        }
        return handle;
    }

    static {
        System.loadLibrary("rdmaconnection");
    }
}
