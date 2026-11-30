#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <rdma/rdma_cma.h>
#include <rdma/rdma_verbs.h>
#include <infiniband/verbs.h>
#include <unistd.h>
#include <poll.h>

#include "be_uclouvain_flink_connector_rdma_source_RDMAConnection.h"
#include "jni.h"

#define MAX_WR 16
// Checkpoint marker header word sent by the NIC (src/kafka_control.hh), never a valid event count.
#define MARKER_MAGIC 0xFFFFFFFFu

uint64_t ns_clock(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ((uint64_t)ts.tv_sec * 1000000000LLU) + ((uint64_t)ts.tv_nsec);
}

typedef struct rdma_state_s {
    /* RDMA Connection */
    int port;
    struct rdma_cm_id *listen_id, *id;
    uint8_t *memory;
    uint8_t *snapshot_memory;
    struct ibv_mr *mr;

    /* Statistics */
    uint32_t polled_failed;
    uint32_t polled_succeed;

    /* Connection is finished */
    int pill_taken;

    /* Checkpoint alignment: paused after a marker, completions behind it wait (unreposted) in the backlog */
    int paused;
    int backlog_n;
    struct ibv_wc backlog[MAX_WR];
} rdma_state_t;

typedef struct state_s {
    /* Arguments */
    char *address;
    int first_port;
    int rdmaItemSize;
    int parallelism;
    int nthreads;
    int current_queue_id;
    struct rdma_event_channel *channel;

    /* Backoff */
    uint32_t backoff_us;
    uint32_t max_backoff_us;

    /* Communication with Java */
    int *indexes, *n_events, *byte_lens, *queue_id;

    /* Each object has NTHREADS rdma connections */
    rdma_state_t *rdma_states;
} __attribute__((__aligned__(64))) state_t;

#define HANDLE_TO_STATE(handle) ((state_t *)(intptr_t)(handle))

static void close_rdma_state(rdma_state_t *rdma_state) {
    if (rdma_state->id != NULL) {
        rdma_disconnect(rdma_state->id);
    }
    if (rdma_state->id != NULL && rdma_state->id->qp != NULL) {
        rdma_destroy_qp(rdma_state->id);
    }
    if (rdma_state->mr != NULL) {
        rdma_dereg_mr(rdma_state->mr);
    }
    if (rdma_state->id != NULL) {
        rdma_destroy_id(rdma_state->id);
    }
    if (rdma_state->listen_id != NULL) {
        rdma_destroy_id(rdma_state->listen_id);
    }
    free(rdma_state->memory);
    free(rdma_state->snapshot_memory);
    // Idempotent: a failed/cancelled open is followed by close_connection_native.
    rdma_state->id = NULL;
    rdma_state->listen_id = NULL;
    rdma_state->mr = NULL;
    rdma_state->memory = NULL;
    rdma_state->snapshot_memory = NULL;
}

// Flink cancels a task by interrupting its thread: a blocking accept must notice, or the slot stays stuck.
static int java_thread_interrupted(JNIEnv *env) {
    jclass thread_cls = (*env)->FindClass(env, "java/lang/Thread");
    jmethodID current = (*env)->GetStaticMethodID(env, thread_cls, "currentThread", "()Ljava/lang/Thread;");
    jmethodID is_interrupted = (*env)->GetMethodID(env, thread_cls, "isInterrupted", "()Z");
    jobject thread = (*env)->CallStaticObjectMethod(env, thread_cls, current);
    return (*env)->CallBooleanMethod(env, thread, is_interrupted) == JNI_TRUE;
}

static inline int maybe_backoff_or_timeout(state_t *state, uint64_t start_ns, int *queues_checked) {
    if (*queues_checked < state->nthreads) {
        return 0;
    }
    if (ns_clock() > start_ns + 1000000000ULL) {
        printf("[H%lld] C Timeout, go back to Java\n", (long long) state);
        return 1;
    }
    usleep(state->backoff_us);
    state->backoff_us = (state->backoff_us * 2 > state->max_backoff_us) ? state->max_backoff_us : state->backoff_us * 2;
    *queues_checked = 0;
    return 0;
}


JNIEXPORT jlong JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_init_1native(JNIEnv *env, jobject obj, jobject indexesBuffer, jobject nEventsBuffer, jobject byteLensBuffer, jobject queueIdBuffer, jint parallelism, jint nthreads) {
    state_t *state = malloc(sizeof(state_t));
    if (state == NULL) {
        perror("malloc state");
        return 0;
    }
    memset(state, 0, sizeof(state_t));
    state->indexes = (int*) ((*env)->GetDirectBufferAddress(env, indexesBuffer));
    state->n_events = (int*) ((*env)->GetDirectBufferAddress(env, nEventsBuffer));
    state->byte_lens = (int*) ((*env)->GetDirectBufferAddress(env, byteLensBuffer));
    state->queue_id = (int*) ((*env)->GetDirectBufferAddress(env, queueIdBuffer));
    if (state->indexes == NULL || state->n_events == NULL || state->byte_lens == NULL || state->queue_id == NULL) {
        fprintf(stderr, "init_native: failed to map direct buffers\n");
        free(state);
        return 0;
    }
    state->parallelism = parallelism;
    state->nthreads = nthreads;
    state->current_queue_id = 0;
    if (state->nthreads <= 0) {
        fprintf(stderr, "init_native: nthreads must be > 0, got %d\n", state->nthreads);
        free(state);
        return 0;
    }
    state->rdma_states = calloc((size_t)state->nthreads, sizeof(rdma_state_t));
    if (state->rdma_states == NULL) {
        perror("calloc rdma_states");
        free(state);
        return 0;
    }

    state->backoff_us = 1;
	state->max_backoff_us = 1000;
	printf("Init H%lld, parallelism=%d, nthreads=%d\n", (long long)state, parallelism, nthreads);
    return (jlong) (intptr_t) state;
}

JNIEXPORT jint JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_open_1connection_1native(JNIEnv *env, jobject obj, jlong handle, jstring jaddress, jint port) {
    state_t *state = HANDLE_TO_STATE(handle);

    jclass cls = (*env)->GetObjectClass(env, obj);
    jfieldID fid = (*env)->GetFieldID(env, cls, "rdmaItemSize", "I");
    jint rdmaItemSize = (*env)->GetIntField(env, obj, fid);

    const char *address = (*env)->GetStringUTFChars(env, jaddress, NULL);
    state->address = strdup(address);
    (*env)->ReleaseStringUTFChars(env, jaddress, address);
    state->first_port = port;
    state->rdmaItemSize = rdmaItemSize;

	int ret = 0;
    state->channel = rdma_create_event_channel();
    if (state->channel == NULL) {
        perror("rdma_create_event_channel");
        ret = -1;
        goto open_error;
    }

    for (int j = 0; j < state->nthreads; j++) {
        rdma_state_t *rdma_state = &state->rdma_states[j];
        const int connection_port = port + (state->parallelism * j);
        rdma_state->port = connection_port;
        printf("[H%lld] Opening connection to address = %s, port = %d\n", (long long)handle, state->address, connection_port);

        struct rdma_addrinfo hints, *res;
        memset(&hints, 0, sizeof hints);
        hints.ai_flags = RAI_PASSIVE;
        hints.ai_port_space = RDMA_PS_TCP;

        ret = rdma_create_id(state->channel, &rdma_state->listen_id, rdma_state, RDMA_PS_TCP);
        if (ret) {
            perror("rdma_create_id");
            goto open_error;
        }

        char port_str[8];
        sprintf(port_str, "%d", connection_port);
        ret = rdma_getaddrinfo(state->address, port_str, &hints, &res);
        if (ret) {
            printf("rdma_getaddrinfo: %s\n", gai_strerror(ret));
            goto open_error;
        }

        ret = rdma_bind_addr(rdma_state->listen_id, res->ai_src_addr);
        rdma_freeaddrinfo(res);
        if (ret) {
            perror("rdma_bind_addr");
            goto open_error;
        }

        ret = rdma_listen(rdma_state->listen_id, 0);
        if (ret) {
            perror("rdma_listen");
            goto open_error;
        }
    }

    printf("[H%lld] All ports are listening\n", (long long)handle);

    int n_connections_accepted = 0;
    while (n_connections_accepted < state->nthreads) {
        struct pollfd pfd = { .fd = state->channel->fd, .events = POLLIN };
        if (poll(&pfd, 1, 500) == 0) {
            if (java_thread_interrupted(env)) {
                fprintf(stderr, "[H%lld] Interrupted while waiting for the NIC connections\n", (long long)handle);
                ret = -3;
                goto open_error;
            }
            continue;
        }
        struct rdma_cm_event *event = NULL;
        ret = rdma_get_cm_event(state->channel, &event);
        if (ret) {
            perror("rdma_get_cm_event");
            goto open_error;
        }
        struct rdma_cm_event event_copy = *event;
        rdma_ack_cm_event(event);

        if (event_copy.event == RDMA_CM_EVENT_CONNECT_REQUEST) {
            rdma_state_t *rdma_state = (rdma_state_t *) event_copy.listen_id->context;
            if (rdma_state == NULL) {
                fprintf(stderr, "CONNECT_REQUEST without rdma_state context\n");
                ret = -1;
                goto open_error;
            }
            printf("[H%lld] --> Received a connect request for port %u\n", (long long)handle, rdma_state->port);

            rdma_state->id = event_copy.id;
            rdma_state->id->context = rdma_state;

            struct ibv_qp_init_attr init_attr;
            memset(&init_attr, 0, sizeof init_attr);
            init_attr.qp_type = IBV_QPT_RC;
            init_attr.cap.max_send_wr = init_attr.cap.max_recv_wr = MAX_WR;
            init_attr.cap.max_send_sge = init_attr.cap.max_recv_sge = 1;
            init_attr.cap.max_inline_data = 16;
            init_attr.sq_sig_all = 0;

            ret = rdma_create_qp(rdma_state->id, NULL, &init_attr);
            if (ret) {
                perror("rdma_create_qp");
                goto open_error;
            }

            rdma_state->memory = malloc(MAX_WR * rdmaItemSize);
            if (rdma_state->memory == NULL) {
                ret = -1;
                perror("malloc recv buffer");
                goto open_error;
            }
            rdma_state->snapshot_memory = malloc(MAX_WR * rdmaItemSize);
            if (rdma_state->snapshot_memory == NULL) {
                ret = -1;
                perror("malloc snapshot buffer");
                goto open_error;
            }

            rdma_state->mr = rdma_reg_msgs(rdma_state->id, rdma_state->memory, MAX_WR * rdmaItemSize);
            if (!rdma_state->mr) {
                ret = -1;
                perror("rdma_reg_msgs for recv_msg");
                goto open_error;
            }

            for (uint64_t i = 0; i < MAX_WR; i++) {
                // each item posted is tagged with its index i as wr_id
                ret = rdma_post_recv(rdma_state->id, (void*) i, rdma_state->memory + (i * rdmaItemSize), rdmaItemSize, rdma_state->mr);
                if (ret) {
                    perror("rdma_post_recv");
                    goto open_error;
                }
            }

            ret = rdma_accept(rdma_state->id, NULL);
            if (ret) {
                perror("rdma_accept");
                goto open_error;
            }
            n_connections_accepted++;
            continue;
        }

        if (event_copy.event == RDMA_CM_EVENT_ESTABLISHED) {
            continue;
        }

        fprintf(stderr, "Unexpected CM event %s (%d)\n", rdma_event_str(event_copy.event), event_copy.event);
        ret = -1;
        goto open_error;
    }
    printf("[H%lld] All RDMA connections established\n", (long long)handle);
    return 0;

open_error:
    for (int j = 0; j < state->nthreads; j++) {
        close_rdma_state(&state->rdma_states[j]);
    }
    if (state->channel != NULL) {
        rdma_destroy_event_channel(state->channel);
        state->channel = NULL;
    }
    return ret;
}

JNIEXPORT jobjectArray JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_get_1buffers_1native(JNIEnv *env, jobject obj, jlong handle) {
    state_t *state = HANDLE_TO_STATE(handle);

    jclass byte_buffer_class = (*env)->FindClass(env, "java/nio/ByteBuffer");
    if (byte_buffer_class == NULL) {
        return NULL;
    }

    jobjectArray buffers = (*env)->NewObjectArray(env, state->nthreads, byte_buffer_class, NULL);
    if (buffers == NULL) {
        return NULL;
    }

    for (int j = 0; j < state->nthreads; j++) {
        rdma_state_t *rdma_state = &state->rdma_states[j];
        jobject buffer = (*env)->NewDirectByteBuffer(env, rdma_state->snapshot_memory, MAX_WR * state->rdmaItemSize);
        if (buffer == NULL) {
            return NULL;
        }
        (*env)->SetObjectArrayElement(env, buffers, j, buffer);
        (*env)->DeleteLocalRef(env, buffer);
    }

    return buffers;
}

JNIEXPORT jint JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_poll_1queue_1native(JNIEnv *env, jobject obj, jlong handle) {
    state_t *state = HANDLE_TO_STATE(handle);
    int rdmaItemSize = state->rdmaItemSize;
    struct ibv_wc wcs[MAX_WR];
    uint64_t start = ns_clock();
    int queues_checked = 0;

    while (1) {
        /* Check if all queues have finished */
        int all_queues_finished = 1;
        for (int j = 0; j < state->nthreads; j++) {
            if (!state->rdma_states[j].pill_taken) {
                all_queues_finished = 0;
                break;
            }
        }
        if (all_queues_finished) {
            printf("[H%lld] All queues have finished, exit\n", (long long) handle);
            return -2;
        }

        /* Start back from the queue were we left last call */
        int queue_id = state->current_queue_id;
        rdma_state_t *rdma_state = &state->rdma_states[queue_id];
        state->current_queue_id = (state->current_queue_id + 1) % state->nthreads;
        queues_checked++;

        /* If this queue has already finished, or waits for the checkpoint alignment, skip it */
        if (rdma_state->pill_taken || rdma_state->paused) {
            if (maybe_backoff_or_timeout(state, start, &queues_checked)) {
                return 0;
            }
            continue;
        }

        struct rdma_cm_id *id = rdma_state->id;
        int n_wc;
        if (rdma_state->backlog_n > 0) {
            n_wc = rdma_state->backlog_n;
            memcpy(wcs, rdma_state->backlog, sizeof(struct ibv_wc) * n_wc);
            rdma_state->backlog_n = 0;
        } else {
            n_wc = ibv_poll_cq(id->recv_cq, MAX_WR, wcs);
        }
        if (n_wc < 0) {
            perror("rdma_get_recv_comp");
            return n_wc;
        }
        if (n_wc == 0) {
            rdma_state->polled_failed++;
            if (maybe_backoff_or_timeout(state, start, &queues_checked)) {
                return 0;
            }
            continue;
        }

        printf("[H%lld] Got %d WRs from queue %d (P%d)\n", (long long) handle, n_wc, queue_id, rdma_state->port);
        rdma_state->polled_succeed++;
        state->backoff_us = 1;
        state->queue_id[0] = queue_id;

        for (int i = 0; i < n_wc; i++) {
            struct ibv_wc *wc = &wcs[i];
            if (wc->status != IBV_WC_SUCCESS) {
                fprintf(stderr, "Failed status %s (%d) for wr_id %d\n",
                ibv_wc_status_str(wc->status), wc->status, (int)wc->wr_id);
                return -1;
            }

            uint32_t len = wc->byte_len;
            uint64_t buffer_index = wc->wr_id;
            uint8_t *wr_base = rdma_state->memory + (buffer_index * rdmaItemSize);
            if (len == 1 && wr_base[0] == '\0') {
                printf("[H%lld] Queue %d (P%d) got a pill\n", (long long) handle, queue_id, rdma_state->port);
                rdma_state->pill_taken = 1;
                n_wc = i; // the last one is the pill, not considered
                break;
            }
            if (len > (uint32_t)rdmaItemSize) {
                fprintf(stderr, "Received payload length (%u) exceeds rdmaItemSize (%d)\n", len, rdmaItemSize);
                return -1;
            }
            if (len > INT32_MAX) {
                fprintf(stderr, "Received payload length (%u) exceeds Java int max\n", len);
                return -1;
            }

            const uint64_t snapshot_index = (uint64_t)i;
            uint8_t *snapshot_base = rdma_state->snapshot_memory + (snapshot_index * rdmaItemSize);
            memcpy(snapshot_base, wr_base, len);

            int ret = rdma_post_recv(id, (void*) buffer_index, wr_base, rdmaItemSize, rdma_state->mr);
            if (ret) {
                perror("rdma_post_recv");
                return -1;
            }

            // save copied slot metadata for Java
            state->indexes[i] = (int)snapshot_index;
            state->byte_lens[i] = (int)len;
            if (len < sizeof(uint32_t)) {
                fprintf(stderr, "Received bad payload length (%u): missing 4-byte event count header\n", len);
                return -1;
            }
            uint32_t n_events = (*(const uint32_t *)snapshot_base);
            if (n_events == MARKER_MAGIC) {
                // Java parses the marker from the snapshot; everything behind it waits for resume_all.
                state->n_events[i] = -1;
                rdma_state->backlog_n = n_wc - (i + 1);
                memcpy(rdma_state->backlog, &wcs[i + 1], sizeof(struct ibv_wc) * rdma_state->backlog_n);
                rdma_state->paused = 1;
                n_wc = i + 1;
                break;
            }
            if (n_events > INT32_MAX) {
                fprintf(stderr, "Received too many events (%u) for Java int\n", n_events);
                return -1;
            }
            state->n_events[i] = (int)n_events;
        }

        return n_wc;
    }
}

JNIEXPORT void JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_resume_1all_1native(JNIEnv *env, jobject obj, jlong handle) {
    state_t *state = HANDLE_TO_STATE(handle);
    for (int j = 0; j < state->nthreads; j++) {
        state->rdma_states[j].paused = 0;
    }
}

JNIEXPORT void JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_resume_1queue_1native(JNIEnv *env, jobject obj, jlong handle, jint queue) {
    state_t *state = HANDLE_TO_STATE(handle);
    if (queue >= 0 && queue < state->nthreads) {
        state->rdma_states[queue].paused = 0;
    }
}

JNIEXPORT jint JNICALL Java_be_uclouvain_flink_connector_rdma_source_RDMAConnection_close_1connection_1native(JNIEnv *env, jobject obj, jlong handle) {
    state_t *state = HANDLE_TO_STATE(handle);

    for (int j = 0; j < state->nthreads; j++) {
        close_rdma_state(&state->rdma_states[j]);
    }
    if (state->channel != NULL) {
        rdma_destroy_event_channel(state->channel);
        state->channel = NULL;
    }

	const char *address = state->address;
    printf("[H%lld] All connections closed\n", (long long)handle);

    uint64_t total_success = 0;
    uint64_t total_failed = 0;
    for (int j = 0; j < state->nthreads; j++) {
        rdma_state_t *rdma_state = &state->rdma_states[j];
        uint32_t s = rdma_state->polled_succeed;
        uint32_t f = rdma_state->polled_failed;
        uint32_t t = s + f;
        double useful = (t > 0) ? ((double) s / (double) t) : 0.0;
        printf("Stats Polling [queue=%d, port=%d]: %u polled, %u success, %u failed ==> %f useful\n",
               j, rdma_state->port, t, s, f, useful);
        total_success += s;
        total_failed += f;
    }
    uint64_t total_polled = total_success + total_failed;
    double total_useful = (total_polled > 0) ? ((double) total_success / (double) total_polled) : 0.0;
    printf("Stats Polling [aggregate]: %llu polled, %llu success, %llu failed ==> %f useful\n",
           (unsigned long long) total_polled,
           (unsigned long long) total_success,
           (unsigned long long) total_failed,
           total_useful);
    fflush(stdout);

    free(state->address);
    free(state->rdma_states);
    free(state);
    return 0;
}
