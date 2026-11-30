#include "kafka_ingestion.h"
#include "rdma_common.h"
#include <cstdint>
#include <cctype>
#include <cstring>
#include <string>
#include <string_view>

void *thread_run(void *arg) {
    int ret;
    char errstr[512];

    struct targs *targs = (struct targs*) arg;
    printf("[%d] Thread %d will handle partitions %d to %d\n", targs->tid, targs->tid, targs->p_start, targs->p_stop);
    int p_left =  targs->p_stop - targs->p_start;

    /* JSON and RDMA Memory allocation */
    char *json_buffer = (char *) malloc(targs->json_batch_size * JSON_OBJECT_SIZE + SIMDJSON_PADDING);
    size_t events_len = EVENT_COUNT_HEADER_BYTES + (size_t) (MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (targs->json_batch_size + targs->rdma_batch_size);  // MinBatch can go higher than batch size
#ifdef LATENCY
    /* One Kafka timestamp slot per buffered message */
    int64_t *kafka_ts_buffer = (int64_t *) malloc((size_t) targs->json_batch_size * sizeof(int64_t));
    if (kafka_ts_buffer == NULL) {
        perror("malloc");
        return NULL;
    }
#endif
    ondemand::parser parser;

    /* RDMA connections */
    rdma_state_t rdma_states[PARALLELISM];
    memset(rdma_states, 0x00, sizeof(rdma_state_t) * PARALLELISM);

    // One allocation for all of this thread's queues, sliced below
    uint8_t *thread_memory = (uint8_t *) malloc(events_len * MAX_WR * (size_t) PARALLELISM);
    if (thread_memory == NULL) {
        perror("malloc");
        return NULL;
    }

    for (int i = 0; i < PARALLELISM; i++) {
        rdma_state_t *rdma_state = &rdma_states[i];
        rdma_state->global_queue_id = (targs->tid * PARALLELISM) + i;
        rdma_state->slot_size = events_len;
        rdma_state->slot_count = MAX_WR;
        rdma_state->head_slot = 0;
        rdma_state->ring_memory = thread_memory + (size_t) i * events_len * MAX_WR;
        for (uint32_t s = 0; s < rdma_state->slot_count; s++) {
            rdma_state->slot_bases[s] = rdma_state->ring_memory + ((size_t)s * rdma_state->slot_size);
            rdma_state->slot_busy[s] = false;
        }
        rdma_state->memory = rdma_state->slot_bases[0];
        rdma_state->current_pos = rdma_state->memory + EVENT_COUNT_HEADER_BYTES;

        #ifndef NO_RDMA
       	uint32_t port = FIRST_RDMA_PORT + rdma_state->global_queue_id;
        ret = open_rdma_connection(
            targs->tid,
            RDMA_SERVER,
            port,
            &rdma_state->id,
            (void *) rdma_state->ring_memory,
            events_len * MAX_WR,
            &rdma_state->mr
        );
        if (ret) {
            fprintf(stderr, "[%d] RDMA connection opening to to %s:%u failed.\n", targs->tid, RDMA_SERVER, port);
            if (CONTROL_PORT) exit(FT_EXIT_CODE);  // a partial session is useless, let the supervisor retry
            return NULL;
        }
        #endif
	}

    // Start offsets come from the restored checkpoint under fault tolerance, else BEGINNING
    int64_t *next_offset = (int64_t *) malloc(sizeof(int64_t) * (targs->p_stop - targs->p_start));
    for (int p = targs->p_start; p < targs->p_stop; p++) {
        next_offset[p - targs->p_start] = START_OFFSETS ? START_OFFSETS[p] : RD_KAFKA_OFFSET_BEGINNING;
    }

	cb_args_t cb_args = {
        .thid = targs->tid,
        .lb_ops = targs->lb_ops,
        .lb_state = targs->lb_state,
        .json_batch_size = targs->json_batch_size,
        .json_buffer = json_buffer,
        .json_index = 0,
        .json_position_bytes = 0,
		.json_parser = &parser,
		.rdma_batch_size = targs->rdma_batch_size,
		.rdma_states = rdma_states,
        .p_start = targs->p_start,
        .p_stop = targs->p_stop,
        .next_offset = next_offset,
        .injected_ckpt = 0,
		.kafka_recvmsg = 0,
        .kafka_recvbytes = 0,
#ifdef LATENCY
        .kafka_ts_buffer = kafka_ts_buffer,
        .current_kafka_ts = 0,
#endif
	};

    /* Kafka consumer */
    rd_kafka_conf_t *conf = rd_kafka_conf_new();
    rd_kafka_conf_set(conf, "queued.min.messages", "10000000", NULL, 0);
    rd_kafka_conf_set(conf, "session.timeout.ms", "6000", NULL, 0);
    rd_kafka_conf_set(conf, "auto.offset.reset", "earliest", NULL, 0);
    rd_kafka_conf_set(conf, "enable.partition.eof", ENABLE_PARTITION_EOF ? "true" : "false", NULL, 0);
    rd_kafka_conf_set(conf, "fetch.min.bytes", std::to_string(FETCH_MIN_BYTES).c_str(), NULL, 0);
    rd_kafka_conf_set(conf, "fetch.wait.max.ms", std::to_string(FETCH_WAIT_MAX_MS).c_str(), NULL, 0);
    rd_kafka_conf_set(conf, "fetch.queue.backoff.ms", "5", NULL, 0);
    rd_kafka_conf_set(conf, "max.partition.fetch.bytes", "1000000000", NULL, 0);
    rd_kafka_conf_set(conf, "fetch.max.bytes", "2147483135", NULL, 0);
    if (BROKERS &&
        rd_kafka_conf_set(conf, "bootstrap.servers", BROKERS, errstr,
                      sizeof(errstr)) != RD_KAFKA_CONF_OK) {
                          fprintf(stderr, "%% %s\n", errstr);
                          exit(1);
                      }

    rd_kafka_conf_set_consume_cb(conf, message_callback);
    rd_kafka_conf_set_fetch_boundary_cb(conf, fetch_boundary_callback);
    rd_kafka_conf_set_opaque(conf, (void *) &cb_args);

    rd_kafka_t *rk;
    if (!(rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr,
                            sizeof(errstr)))) {
            fprintf(stderr,
                    "%% Failed to create Kafka consumer: %s\n",
                    errstr);
            exit(1);
    }

    rd_kafka_topic_t *rkt;
    rkt = rd_kafka_topic_new(rk, TOPIC, NULL);

    rd_kafka_queue_t *rkqu;
    rkqu = rd_kafka_queue_new(rk);
    for (int p = targs->p_start; p < targs->p_stop; p++) {
        int ret = rd_kafka_consume_start_queue(rkt, p, next_offset[p - targs->p_start], rkqu);
        if (ret == -1) {
            fprintf(stderr, "Failed to start queue\n");
            exit(-1);
        }
    }

    /* Start */
    uint64_t start = ns_clock(), now;
    uint64_t stats_window_ns = (uint64_t)STATS_WINDOW_S * 1000000000ULL;
    uint64_t max_runtime_ns = (MAX_RUNTIME_S > 0) ? ((uint64_t)MAX_RUNTIME_S * 1000000000ULL) : 0;
    uint64_t last_stats_time = start;
    size_t last_kafka_recvmsg = 0;
    uint64_t last_kafka_recvbytes = 0;
    size_t base_kafka_recvmsg = 0;
    uint64_t base_kafka_recvbytes = 0;
    bool stats_started = false;
    bool timeout_triggered = false;
    int exit_loop = 0;

    while(!exit_loop) {
        /* Waiting for the EOF messages */
        rd_kafka_message_t *rkm = rd_kafka_consume_queue(rkqu, 100);
        now = ns_clock();

        if (unlikely(cb_args.lb_ops->is_ready(cb_args.lb_state))) {
            cb_args.lb_ops->report_summary(cb_args.lb_state);
        }

        if (!stats_started && cb_args.lb_ops->is_ready(cb_args.lb_state)) {
            start = now;
            last_stats_time = now;
            last_kafka_recvmsg = cb_args.kafka_recvmsg;
            last_kafka_recvbytes = cb_args.kafka_recvbytes;
            base_kafka_recvmsg = cb_args.kafka_recvmsg;
            base_kafka_recvbytes = cb_args.kafka_recvbytes;
            stats_started = true;
        }

        if (stats_started && now - last_stats_time >= stats_window_ns) {
            double total_sec = (double)(now - start) / 1e9;
            double interval_sec = (double)(now - last_stats_time) / 1e9;
            size_t delta_msgs = cb_args.kafka_recvmsg - last_kafka_recvmsg;
            uint64_t delta_bytes = cb_args.kafka_recvbytes - last_kafka_recvbytes;
            size_t total_msgs = cb_args.kafka_recvmsg - base_kafka_recvmsg;
            uint64_t total_bytes = cb_args.kafka_recvbytes - base_kafka_recvbytes;
            double delta_throughput_msgs = (interval_sec > 0.0) ? ((double)delta_msgs / interval_sec) : 0.0;
            double delta_throughput_mbps = (interval_sec > 0.0) ? ((double)delta_bytes * 8.0) / (interval_sec * 1e6) : 0.0;
            double delta_throughput_MBps = delta_throughput_mbps / 8.0;
            double total_throughput_msgs = (total_sec > 0.0) ? ((double)total_msgs / total_sec) : 0.0;
            double total_throughput_mbps = (total_sec > 0.0) ? ((double)total_bytes * 8.0) / (total_sec * 1e6) : 0.0;
            double total_throughput_MBps = total_throughput_mbps / 8.0;

            fprintf(
                stderr,
                "[%d][%.1fs] %zu msgs (%llu bytes) | delta: %.0f msg/s, %.2f Mbps (%.2f MB/s) | total: %.0f msg/s, %.2f Mbps (%.2f MB/s)\n",
                targs->tid,
                total_sec,
                total_msgs,
                (unsigned long long)total_bytes,
                delta_throughput_msgs,
                delta_throughput_mbps,
                delta_throughput_MBps,
                total_throughput_msgs,
                total_throughput_mbps,
                total_throughput_MBps
            );

            last_stats_time = now;
            last_kafka_recvmsg = cb_args.kafka_recvmsg;
            last_kafka_recvbytes = cb_args.kafka_recvbytes;
        }

        if (max_runtime_ns > 0 && now - start >= max_runtime_ns) {
            timeout_triggered = true;
            fprintf(
                stderr,
                "[%d] Timeout reached (-x %d s): stopping after %.2f s (%zu msgs, %llu bytes)\n",
                targs->tid,
                MAX_RUNTIME_S,
                (double)(now - start) / 1e9,
                cb_args.kafka_recvmsg,
                (unsigned long long)cb_args.kafka_recvbytes
            );
            if (rkm) {
                rd_kafka_message_destroy(rkm);
            }
            break;
        }

        if (!rkm) continue;
        else if (rkm->err == RD_KAFKA_RESP_ERR__PARTITION_EOF) {
            if (--p_left == 0) {
                fprintf(stderr, "[%d] End of partition %d, done!\n", targs->tid, rkm->partition);
                exit_loop = 1;
            } else {
                fprintf(stderr, "[%d] End of partition %d, still %d to process...\n", targs->tid, rkm->partition, p_left);
            }
        } else if (rkm->err) {
            fprintf(stderr, "[%d] Error on partition %d: %s\n", targs->tid, rkm->partition, rd_kafka_err2str(rkm->err));
            exit_loop = 1;
        }

        rd_kafka_message_destroy(rkm);
    }

    // Clean end: tell the enumerator before the poison pills end the Flink sources
    control_bye();

    /* Stop the Kafka threads first, to be sure the callback is not touched */
    for (int i = targs->p_start; i < targs->p_stop; i++) {
        int ret = rd_kafka_consume_stop(rkt, i);
        if (ret == -1) {
                fprintf(
                    stderr, "%% Error in consume_stop: %s\n",
                    rd_kafka_err2str(rd_kafka_last_error()));
        }
    }
    rd_kafka_queue_destroy(rkqu);
    rd_kafka_topic_destroy(rkt);
    rd_kafka_destroy(rk);

#ifndef NO_RDMA
    /* Sends still in flight here mean the receiver fell behind and results may be truncated */
    for (int i = 0; i < PARALLELISM; i++) {
        if (rdma_states[i].in_flight > 0) {
            fprintf(stderr,
                    "[%d] WARNING: shutting down with %u RDMA send(s) in flight on queue %d -- "
                    "receiver fell behind; results may be truncated and the final flush may fail\n",
                    targs->tid, rdma_states[i].in_flight, rdma_states[i].global_queue_id);
        }
    }
#endif

    /* We trigger a NULL msg to flush any remaining buffered JSON / partial RDMA batches */
    message_callback(NULL, (void *) &cb_args);

    /* Statistics */
    now = ns_clock();
    uint64_t delta = now - start;
    double seconds = (double)delta / 1e9;
    double throughput_msgs = (seconds > 0.0) ? ((double)cb_args.kafka_recvmsg / seconds) : 0.0;
    double throughput_mbps = (seconds > 0.0) ? ((double)cb_args.kafka_recvbytes * 8.0) / (seconds * 1e6) : 0.0;
    double throughput_MBps = throughput_mbps / 8.0;
    size_t tot_rdma_sent = 0;
    for (int i = 0; i < PARALLELISM; i++) {
        tot_rdma_sent += rdma_states[i].sendmsg;
        printf("[%d-Q%d] Sent %ld messages via RDMA\n", targs->tid, i, rdma_states[i].sendmsg);
        printf("RESULT-SENT-T%d-Q%d %ld\n", targs->tid, i, rdma_states[i].sendmsg);
    }
    printf("[%d] Processed %ld Kafka messages (%llu bytes), Sent %ld messages via RDMA, in %ld ms\n",
           targs->tid,
           cb_args.kafka_recvmsg,
           (unsigned long long)cb_args.kafka_recvbytes,
           tot_rdma_sent,
           delta / NS_PER_MS);
    printf("[%d] Throughput %.0f msg/s, %.2f Mbps (%.2f MB/s)\n",
           targs->tid,
           throughput_msgs,
           throughput_mbps,
           throughput_MBps);
    printf("RESULT-RECEIVED-T%d %ld\n", targs->tid, cb_args.kafka_recvmsg);
    printf("RESULT-BYTES-T%d %llu\n", targs->tid, (unsigned long long)cb_args.kafka_recvbytes);
    printf("RESULT-SENT-T%d %ld\n", targs->tid, tot_rdma_sent);
    targs->kafka_result = cb_args.kafka_recvmsg;
    targs->kafka_bytes_result = cb_args.kafka_recvbytes;
    targs->rdma_result = tot_rdma_sent;
    targs->time_ns = delta;
    targs->timeout_triggered = timeout_triggered;

    if (cb_args.lb_ops->is_ready(cb_args.lb_state)) {
        cb_args.lb_ops->report_summary(cb_args.lb_state);
    }

    #ifndef NO_RDMA
    /* Sending poison pills */
    struct ibv_wc wcs[MAX_WR];
    for (int i = 0; i < PARALLELISM; i++) {
        int n_polled = ibv_poll_cq(rdma_states[i].id->send_cq, MAX_WR, wcs);
        if (n_polled < 0) {
            perror("ibv_poll_cq");
            exit(1);
        }
        for (int j = 0; j < n_polled; j++) {
            if (wcs[j].status != IBV_WC_SUCCESS) {
                fprintf(stderr, "[%d] Send completion error on queue %d: %s\n", targs->tid, rdma_states[i].global_queue_id, ibv_wc_status_str(wcs[j].status));
                exit(1);
            }
        }

        char *poison = (char *)rdma_states[i].memory + EVENT_COUNT_HEADER_BYTES;
        poison[0] = '\0';
        // wr_id MAX_WR: not a slot index, so the drain below doesn't take the pill for slot 0
        ret = rdma_post_send(rdma_states[i].id, (void *)(uintptr_t)MAX_WR, poison, 1, rdma_states[i].mr, 0);
        if (ret) {
    		perror("rdma_post_send");
            exit(1);
        }

        // Give the poison pill a bounded time to land before the forced flush below
        uint64_t poison_deadline = ns_clock() + (uint64_t)POISON_PILL_TIMEOUT_MS * 1000000ULL;
        struct ibv_wc poison_wc;
        int n;
        do {
            n = ibv_poll_cq(rdma_states[i].id->send_cq, 1, &poison_wc);
        } while (n == 0 && ns_clock() < poison_deadline);
        if (n > 0 && poison_wc.status != IBV_WC_SUCCESS) {
            fprintf(stderr, "[%d] Poison pill completion error on queue %d: %s\n",
                    targs->tid, rdma_states[i].global_queue_id, ibv_wc_status_str(poison_wc.status));
        }
    }
	#endif


    /* Cleaning */
    free(json_buffer);
    #ifndef NO_RDMA
    char topic_tag[32];  // -t upper-cased, so q8's two processes print distinct result names
    snprintf(topic_tag, sizeof(topic_tag), "%s", TOPIC ? TOPIC : "NONE");
    for (char *c = topic_tag; *c; c++) *c = toupper((unsigned char)*c);
    for (int i = 0; i < PARALLELISM; i++) {
        // Move the QP to error so stuck sends flush locally instead of blocking on the peer
        struct ibv_qp_attr qp_attr = {};
        qp_attr.qp_state = IBV_QPS_ERR;
        ibv_modify_qp(rdma_states[i].id->qp, &qp_attr, IBV_QP_STATE);

        struct ibv_wc wcs[MAX_WR];
        int n_polled;
        size_t undelivered = 0;  // events in slots flushed by the QP error, i.e. counted as sent but never received
        do {
            n_polled = ibv_poll_cq(rdma_states[i].id->send_cq, MAX_WR, wcs);
            for (int j = 0; j < n_polled; j++) {
                uint64_t slot = wcs[j].wr_id;
                if (wcs[j].status != IBV_WC_WR_FLUSH_ERR || slot >= rdma_states[i].slot_count) continue;
                uint32_t n_events = *(uint32_t *)rdma_states[i].slot_bases[slot];
                if (n_events != MARKER_MAGIC) undelivered += n_events;
            }
        } while (n_polled > 0);

        printf("RESULT-SENT-%s-T%d-Q%d %ld\n", topic_tag, targs->tid, i, rdma_states[i].sendmsg);
        printf("RESULT-UNDELIVERED-%s-T%d-Q%d %zu\n", topic_tag, targs->tid, i, undelivered);

        rdma_dereg_mr(rdma_states[i].mr);
    }
    #endif
    free(thread_memory);
    free(next_offset);

    return NULL;
}
