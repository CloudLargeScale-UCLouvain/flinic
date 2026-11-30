#include "kafka_ingestion.h"
#include "parsing/parser_dispatch.h"
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <netinet/in.h>

static inline int reclaim_send_completions(cb_args_t *cba, rdma_state_t *rdma, bool wait_for_one) {
    struct ibv_wc wcs[MAX_WR];
    int reclaimed = 0;
    uint64_t wait_start = 0;

    while (1) {
        int n_polled = ibv_poll_cq(rdma->id->send_cq, MAX_WR, wcs);
        if (unlikely(n_polled < 0)) {
            perror("ibv_poll_cq");
            exit(1);
        }
        if (n_polled == 0) {
            if (wait_for_one && reclaimed == 0) {
                // Receiver not keeping up: warn once per queue if we wait too long
                if (wait_start == 0) {
                    wait_start = ns_clock();
                } else if (unlikely(!rdma->backpressure_warned &&
                           ns_clock() - wait_start > (uint64_t) BACKPRESSURE_WARN_MS * NS_PER_MS)) {
                    fprintf(stderr,
                            "[%d] WARNING: RDMA backpressure on queue %d -- blocked >%d ms for a "
                            "send completion; receiver not keeping up (lower RATE or raise BATCH_SIZE)\n",
                            cba->thid, rdma->global_queue_id, BACKPRESSURE_WARN_MS);
                    rdma->backpressure_warned = true;
                }
                continue;
            }
            break;
        }

        for (int j = 0; j < n_polled; j++) {
            if (unlikely(wcs[j].status != IBV_WC_SUCCESS)) {
                fprintf(stderr, "[%d] Send completion error on queue %d: %s\n",
                        cba->thid, rdma->global_queue_id, ibv_wc_status_str(wcs[j].status));
                exit(ft_fail_code());  // receiver gone: restartable under fault tolerance
            }

            uint32_t slot_idx = (uint32_t)(uintptr_t)wcs[j].wr_id;
            if (unlikely(slot_idx >= rdma->slot_count || !rdma->slot_busy[slot_idx])) {
                fprintf(stderr, "[%d] Invalid send completion slot %u on queue %d\n",
                        cba->thid, slot_idx, rdma->global_queue_id);
                exit(1);
            }
            rdma->slot_busy[slot_idx] = false;
            if (unlikely(rdma->in_flight == 0)) {
                fprintf(stderr, "[%d] Send completion underflow on queue %d\n",
                        cba->thid, rdma->global_queue_id);
                exit(1);
            }
            rdma->in_flight--;
            reclaimed++;
        }
    }

    return reclaimed;
}

static void post_current_slot(cb_args_t *cba, rdma_state_t *rdma, size_t payload_len);

// Send the queue's pending events and move to the next slot
void flush_rdma_queue(cb_args_t *cba, rdma_state_t *rdma) {
    // A large Fetch response can exceed -B: warn once per queue
    if (unlikely(!rdma->oversized_batch_warned && rdma->events_index > cba->rdma_batch_size)) {
        fprintf(stderr,
                "[%d] WARNING: RDMA queue %d batch (%u events) exceeds BATCH_SIZE (%u) -- "
                "a Fetch response delivered more messages than -B provisions for; raise "
                "-B (and the receiver's matching --batchSize) or the receiver may reject "
                "this send\n",
                cba->thid, rdma->global_queue_id, rdma->events_index, cba->rdma_batch_size);
        rdma->oversized_batch_warned = true;
    }

    *(uint32_t *) rdma->memory = (rdma->events_index);
    rdma->sendmsg += rdma->events_index;
    rdma->events_index = 0;
    post_current_slot(cba, rdma, (size_t)(rdma->current_pos - rdma->memory));
}

// Send the active slot's first payload_len bytes, then move onto the next free slot.
static void post_current_slot(cb_args_t *cba, rdma_state_t *rdma, size_t payload_len) {
    int ret;
    uint32_t slot_idx = rdma->head_slot;
    #ifndef NO_RDMA
    if (unlikely(rdma->slot_busy[slot_idx])) {
        fprintf(stderr, "[%d] Internal error: active slot %u is busy on queue %d\n",
                cba->thid, slot_idx, rdma->global_queue_id);
        exit(1);
    }

    ret = rdma_post_send(rdma->id, (void *)(uintptr_t)slot_idx, rdma->memory, payload_len, rdma->mr, 0);

    // Queue is full
    if (unlikely(ret && errno == ENOMEM)) {
        fprintf(stderr, "[%d] WARNING: RDMA Queue %d is full...\n", cba->thid, rdma->global_queue_id);
        reclaim_send_completions(cba, rdma, true);

        // Retry, should always succeed
        int newret = rdma_post_send(
            rdma->id,
            (void *)(uintptr_t)slot_idx,
            rdma->memory,
            payload_len,
            rdma->mr,
            0
        );
        if (unlikely(newret)) {
            fprintf(stderr, "[%d] Queue %d failed to send again... this should never happen, killing the program\n", cba->thid, rdma->global_queue_id);
            exit(1);
        }
        fprintf(stderr, "[%d] Unlocked!\n", cba->thid);
    } else if (unlikely(ret)) {
        fprintf(stderr, "[%d] Queue %d failed to send: %s\n", cba->thid, rdma->global_queue_id, strerror(errno));
        exit(1);
    }

    rdma->slot_busy[slot_idx] = true;
    rdma->in_flight++;
    #endif

    uint32_t next_slot = (slot_idx + 1) % rdma->slot_count;
    while (unlikely(rdma->slot_busy[next_slot])) {
        #ifndef NO_RDMA
        reclaim_send_completions(cba, rdma, true);
        #endif
    }
    rdma->head_slot = next_slot;
    rdma->memory = rdma->slot_bases[next_slot];
    rdma->current_pos = rdma->memory + EVENT_COUNT_HEADER_BYTES;
}

// Checkpoint marker per queue: [u32 MARKER_MAGIC][u64 ckpt_id][u32 n][n x (i32 partition, i64 next_offset)]
static void send_markers(cb_args_t *cba, uint64_t ckpt_id) {
    uint32_t n = (uint32_t)(cba->p_stop - cba->p_start);
    for (int i = 0; i < PARALLELISM; i++) {
        rdma_state_t *rdma = &cba->rdma_states[i];
        uint8_t *pos = rdma->memory;
        uint32_t magic = MARKER_MAGIC;
        memcpy(pos, &magic, 4); pos += 4;
        memcpy(pos, &ckpt_id, 8); pos += 8;
        memcpy(pos, &n, 4); pos += 4;
        for (uint32_t k = 0; k < n; k++) {
            int32_t p = cba->p_start + (int32_t) k;
            memcpy(pos, &p, 4); pos += 4;
            memcpy(pos, &cba->next_offset[k], 8); pos += 8;
        }
        post_current_slot(cba, rdma, (size_t)(pos - rdma->memory));
    }
    cba->injected_ckpt = ckpt_id;
    fprintf(stderr, "[%d] marker %lu injected (next offset of partition %d: %lld)\n",
            cba->thid, ckpt_id, cba->p_start, n ? (long long) cba->next_offset[0] : -1LL);
}

// Parse the buffered messages and dispatch each event to its RDMA queue, then reset the buffer
static inline void flush_json_buffer(cb_args_t *cba) {
    if (cba->json_position_bytes == 0) return;
#ifndef NO_JSON
    ondemand::document_stream docs = (cba->json_parser)->iterate_many(cba->json_buffer, cba->json_position_bytes, ondemand::DEFAULT_BATCH_SIZE, false);
#ifdef LATENCY
    uint32_t doc_i = 0;
#endif
    for (auto from : docs) {
#ifdef LATENCY
        // Documents come in arrival order, matching kafka_ts_buffer
        cba->current_kafka_ts = cba->kafka_ts_buffer[doc_i++];
#endif
        parse_and_project_event(cba, from);
    }
#endif
    cba->json_position_bytes = 0;
    cba->json_index = 0;
}

void message_callback(rd_kafka_message_t *rkmessage, void *opaque) {
    cb_args_t *cba = (cb_args_t *) opaque;

    // Only buffer the payload; parsing happens at the Fetch boundary (rkmessage == NULL)
    if (rkmessage) {
        size_t json_capacity = (size_t)cba->json_batch_size * (size_t)JSON_OBJECT_SIZE;
        if (unlikely((size_t)rkmessage->len > json_capacity)) {
            // Too big even for an empty buffer
            fprintf(stderr,
                    "[%d] Message (%zu bytes) alone exceeds the JSON buffer capacity (cap=%zu) -- "
                    "raise -c or JSON_OBJECT_SIZE\n",
                    cba->thid, (size_t)rkmessage->len, json_capacity);
            exit(1);
        }
        if (unlikely(cba->json_position_bytes + rkmessage->len > json_capacity
#ifdef LATENCY
                     // kafka_ts_buffer has only json_batch_size slots
                     || cba->json_index >= cba->json_batch_size
#endif
                     )) {
            // Buffer full: flush before appending
            flush_json_buffer(cba);
        }
        memcpy(cba->json_buffer + cba->json_position_bytes, (const char *)rkmessage->payload, rkmessage->len);
#ifdef LATENCY
        // Kafka timestamp in ms, -1 if unavailable
        cba->kafka_ts_buffer[cba->json_index] = rd_kafka_message_timestamp(rkmessage, NULL);
#endif
        cba->json_index++;
        cba->json_position_bytes += rkmessage->len;
        cba->next_offset[rkmessage->partition - cba->p_start] = rkmessage->offset + 1;

        // Statistics
        cba->kafka_recvmsg++;
        cba->kafka_recvbytes += rkmessage->len;

        return;
    }

    // Fetch boundary (fetch_boundary_callback) or shutdown drain: parse what's pending, then flush every queue.
    flush_json_buffer(cba);
#ifndef NO_JSON
    for (int i = 0; i < PARALLELISM; i++) {
            rdma_state_t *rdma = &cba->rdma_states[i];
            #ifndef NO_RDMA
            reclaim_send_completions(cba, rdma, false);
            #endif

            if (unlikely(!cba->lb_ops->is_ready(cba->lb_state))) {
                continue;
            }

            // Send what is pending, like Flink's Kafka source forwards each poll()
            if (rdma->events_index > 0) {
                flush_rdma_queue(cba, rdma);
            }
    }
#endif
}

// Called by librdkafka once per processed Fetch response: parse and send everything buffered
void fetch_boundary_callback(int time_bound, void *opaque) {
    cb_args_t *cba = (cb_args_t *) opaque;

    // Per-boundary timing; uncomment the fprintf at the end to print it
    uint64_t t0 = ns_clock();
    uint32_t docs = cba->json_index;
    uint64_t cycle_ns = cba->dbg_last_boundary_ns ? t0 - cba->dbg_last_boundary_ns : 0;
    cba->dbg_last_boundary_ns = t0;

    message_callback(NULL, opaque);

    // Everything delivered so far is posted: a consistent point for a checkpoint marker
    uint64_t requested = REQUESTED_CKPT.load(std::memory_order_acquire);
    if (unlikely(requested > cba->injected_ckpt)) {
        send_markers(cba, requested);
    }

    // uint64_t proc_ns = ns_clock() - t0;
    // fprintf(stderr, "[%d] TIMING docs=%u cycle_us=%.1f proc_us=%.1f time_bound=%d\n",
    //         cba->thid, docs, cycle_ns / 1000.0, proc_ns / 1000.0, time_bound);
}
