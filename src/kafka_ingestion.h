#ifndef KAFKA_INGESTION_H
#define KAFKA_INGESTION_H

#include <cerrno>
#include <cstddef>
#include <librdkafka/rdkafka.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <rdma/rdma_cma.h>
#include <rdma/rdma_verbs.h>
#include <netdb.h>

#include "simdjson.h"
using namespace simdjson;

#include <string_view>

#include "rdma_common.h"
#include "lb_scheme.hh"
#include "dkg/dkg_builder.hh"
#include "kg_builder.hh"
#include "kafka_control.hh"

#define NS_PER_MS 1000000
#define EVENT_COUNT_HEADER_BYTES sizeof(uint32_t)
#define MESSAGE_LENGTH_BYTES sizeof(uint32_t)

// LATENCY builds append the 8-byte Kafka timestamp after each event (legacy parser only)
#ifdef LATENCY
#if defined(NO_RDMA) || defined(NO_JSON)
#error "LATENCY requires RDMA and JSON enabled (it measures the Kafka->ingestion->Flink path)"
#endif
#define LATENCY_TS_BYTES sizeof(uint64_t)
#else
#define LATENCY_TS_BYTES 0
#endif

#if defined(__GNUC__) || defined(__clang__)
#define likely(x) __builtin_expect(!!(x), 1)
#define unlikely(x) __builtin_expect(!!(x), 0)
#else
#define likely(x) (x)
#define unlikely(x) (x)
#endif

#define TIMEOUT_S   100
#define MAX_WR      16
// Warn if a single blocking wait for an RDMA send completion exceeds this (receiver too slow).
#define BACKPRESSURE_WARN_MS 100
// Bounded wait for the shutdown poison pill's completion, so a stalled receiver cannot hang shutdown
#define POISON_PILL_TIMEOUT_MS 500
// #define NO_RDMA
// #define NO_JSON

extern char *BROKERS;
extern char *TOPIC;
extern const char *RDMA_SERVER;
extern uint32_t FIRST_RDMA_PORT;
extern int NTHREADS;
extern int PARALLELISM;
extern int MAXPARALLELISM;
extern int NPARTITIONS;
extern int BATCH_SIZE;
extern int JSON_OBJECT_SIZE;
extern int RDMA_OBJECT_SIZE;
extern int STATS_WINDOW_S;
extern int MAX_RUNTIME_S;
extern int ENABLE_PARTITION_EOF;
extern int FETCH_WAIT_MAX_MS;
extern int FETCH_MIN_BYTES;
extern int JSON_BATCH_CAPACITY;
extern uint64_t LEARNING_RECORDS;  // learning-sample target of the active LB scheme
extern double DKG_THETA;
extern double DKG_EPSILON_FACTOR;
extern double DKG_SPARSE_FACTOR;


struct targs {
    /* Parameters */
    uint8_t tid;
    int p_start, p_stop;
    uint32_t rdma_batch_size, json_batch_size;
    const lb_ops_t *lb_ops;
    void *lb_state;

    /* Statistics */
    size_t kafka_result;
    uint64_t kafka_bytes_result;
    size_t rdma_result;
    uint64_t time_ns;
    bool timeout_triggered;
};

typedef struct rdma_state_s {
    /* IN */
    uint8_t global_queue_id;
    uint8_t *ring_memory;
    uint8_t *memory;
    uint8_t *current_pos;
    uint32_t events_index;
    size_t slot_size;
    uint32_t slot_count;
    uint32_t head_slot;
    uint32_t in_flight;
    uint8_t *slot_bases[MAX_WR];
    bool slot_busy[MAX_WR];
    struct rdma_cm_id *id;
    struct ibv_mr *mr;

    /* OUT */
    size_t sendmsg;
    bool backpressure_warned;  // warn-once latch for the RDMA backpressure detector
    bool oversized_batch_warned;  // warn-once latch for sends larger than rdma_batch_size
} rdma_state_t;

typedef struct callback_args_s {
    /* IN */
    uint8_t thid;
    const lb_ops_t *lb_ops;
    void *lb_state;

    /* JSON */
    uint32_t json_batch_size;
    char *json_buffer;
    uint32_t json_index;
    size_t json_position_bytes;
    ondemand::parser *json_parser;

    /* RDMA */
    uint32_t rdma_batch_size;
    rdma_state_t *rdma_states;

    /* Fault tolerance: next Kafka offset to read per own partition, carried by checkpoint markers */
    int p_start, p_stop;
    int64_t *next_offset;
    uint64_t injected_ckpt;

    /* OUT */
    size_t kafka_recvmsg;
    uint64_t kafka_recvbytes;

    // Per-boundary timing instrumentation (see fetch_boundary_callback)
    uint64_t dbg_last_boundary_ns;

#ifdef LATENCY
    // Kafka timestamps of the buffered messages, and of the event being written
    int64_t *kafka_ts_buffer;
    int64_t current_kafka_ts;
#endif
} cb_args_t;

int32_t compute_flink_keygroup_for_keyhash(int32_t, int32_t);
int32_t compute_flink_operator_index_for_keygroup(int32_t, int32_t, int32_t);
int32_t compute_flink_operator_index_for_keyhash(int32_t, int32_t, int32_t);
int32_t string_hashcode(std::string_view);
int32_t long_hashcode(int64_t);
int32_t rowdata_long_hashcode(int64_t);
int32_t rowdata_long_string_hashcode(int64_t, std::string_view);

uint64_t ns_clock(void);
int open_rdma_connection(int tid, const char *server, uint32_t port, struct rdma_cm_id **id, void *memory_to_register, size_t len_memory, struct ibv_mr **mr);
void message_callback(rd_kafka_message_t *rkmessage, void *opaque);
void fetch_boundary_callback(int time_bound, void *opaque);
void flush_rdma_queue(cb_args_t *cba, rdma_state_t *rdma);
void *thread_run(void *arg);

// Debug logging for DKG operations. Enable with -DLB_DKG_LOG compile flag.
#ifdef LB_DKG_LOG
#define dkg_log(...) fprintf(stderr, __VA_ARGS__)
#else
#define dkg_log(...) do {} while(0)
#endif

#endif // KAFKA_INGESTION_H
