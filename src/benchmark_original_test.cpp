#include "kafka_ingestion.h"
#include "librdkafka/rdkafka.h"
#include <iostream>

// Read by kafka_utils.o (fault-tolerance retry); the benchmarks run without it
int CONTROL_PORT = 0;

// Benchmark callback arguments
typedef struct {
    size_t packet_count;
    size_t byte_count;
    bool process_payload;
} benchmark_cb_args_t;

// Simple callback that only counts packets (no processing)
void benchmark_count_callback(rd_kafka_message_t *rkmessage, void *opaque) {
    if (!rkmessage) return;

    benchmark_cb_args_t *args = (benchmark_cb_args_t *)opaque;
    args->packet_count++;
    args->byte_count += rkmessage->len;
}

// Callback with minimal payload processing (just touch the memory)
void benchmark_process_callback(rd_kafka_message_t *rkmessage, void *opaque) {
    if (!rkmessage) return;

    benchmark_cb_args_t *args = (benchmark_cb_args_t *)opaque;
    args->packet_count++;
    args->byte_count += rkmessage->len;

    // Minimal processing: just access the payload to ensure it's loaded
    if (args->process_payload && rkmessage->payload && rkmessage->len > 0) {
        volatile char dummy = ((char*)rkmessage->payload)[0];
        (void)dummy; // Suppress unused variable warning
    }
}

void print_usage(const char *progname) {
    fprintf(stderr, "Usage: %s [OPTIONS]\n", progname);
    fprintf(stderr, "Options:\n");
    fprintf(stderr, "  -b <brokers>     Kafka brokers (default: 10.100.0.1:9094)\n");
    fprintf(stderr, "  -t <topic>       Kafka topic (default: benchmark-test)\n");
    fprintf(stderr, "  -p <partition>   Partition to consume (default: 0)\n");
    fprintf(stderr, "  -o <offset>      Offset to start from (default: beginning)\n");
    fprintf(stderr, "  -c               Count-only mode (no payload processing)\n");
    fprintf(stderr, "  -P               Process payload (touch memory)\n");
    fprintf(stderr, "  -T <timeout>     Consume timeout in ms (default: 100)\n");
    fprintf(stderr, "  -m <bytes>       fetch.min.bytes (default: 1)\n");
    fprintf(stderr, "  -w <ms>          fetch.wait.max.ms (default: 1000000)\n");
    fprintf(stderr, "  -s <seconds>     Print stats every X seconds (default: 0 = disabled)\n");
    fprintf(stderr, "  -x <seconds>     Stop consuming after X seconds (default: 0 = disabled)\n");
    fprintf(stderr, "  -h               Show this help\n");
}

void maybe_print_periodic_stats(
    int stats_interval_sec,
    uint64_t stats_interval_ns,
    uint64_t start,
    const benchmark_cb_args_t *cb_args,
    uint64_t *last_stats_time,
    size_t *last_packet_count,
    size_t *last_byte_count) {
    if (stats_interval_sec <= 0) {
        return;
    }

    uint64_t now = ns_clock();
    if (now - *last_stats_time < stats_interval_ns) {
        return;
    }

    double total_sec = (double)(now - start) / 1e9;
    double interval_sec = (double)(now - *last_stats_time) / 1e9;
    size_t delta_packets = cb_args->packet_count - *last_packet_count;
    size_t delta_bytes = cb_args->byte_count - *last_byte_count;

    // Delta throughput (this interval)
    double delta_throughput_msgs = delta_packets / interval_sec;
    double delta_throughput_mbps = (delta_bytes * 8.0) / (interval_sec * 1e6);
    double delta_throughput_MBps = delta_throughput_mbps / 8.0;

    // Total throughput (since start)
    double total_throughput_msgs = cb_args->packet_count / total_sec;
    double total_throughput_mbps = (cb_args->byte_count * 8.0) / (total_sec * 1e6);
    double total_throughput_MBps = total_throughput_mbps / 8.0;

    printf("[%.1fs] %zu msgs | delta: %.0f msg/s, %.2f Mbps (%.2f MB/s) | total: %.0f msg/s, %.2f Mbps (%.2f MB/s)\n",
           total_sec,
           cb_args->packet_count,
           delta_throughput_msgs, delta_throughput_mbps, delta_throughput_MBps,
           total_throughput_msgs, total_throughput_mbps, total_throughput_MBps);

    *last_stats_time = now;
    *last_packet_count = cb_args->packet_count;
    *last_byte_count = cb_args->byte_count;
}

int main(int argc, char **argv) {
    int ret;
    char errstr[512];

    // Default parameters
    const char *brokers = "10.100.0.1:9094";
    const char *topic = "benchmark-test";
    int partition = 0;
    int64_t offset = RD_KAFKA_OFFSET_BEGINNING;
    bool count_only = true;
    bool process_payload = false;
    int consume_timeout_ms = 100;
    int fetch_min_bytes = 1;
    int fetch_wait_max_ms = 1000000;
    int stats_interval_sec = 0;
    int max_runtime_sec = 0;

    // Parse command-line arguments
    int opt;
    while ((opt = getopt(argc, argv, "b:t:p:o:cPT:m:w:s:x:h")) != -1) {
        switch (opt) {
            case 'b':
                brokers = optarg;
                break;
            case 't':
                topic = optarg;
                break;
            case 'p':
                partition = atoi(optarg);
                break;
            case 'o':
                if (strcmp(optarg, "beginning") == 0) {
                    offset = RD_KAFKA_OFFSET_BEGINNING;
                } else if (strcmp(optarg, "end") == 0) {
                    offset = RD_KAFKA_OFFSET_END;
                } else {
                    offset = atoll(optarg);
                }
                break;
            case 'c':
                count_only = true;
                break;
            case 'P':
                process_payload = true;
                break;
            case 'T':
                consume_timeout_ms = atoi(optarg);
                break;
            case 'm':
                fetch_min_bytes = atoi(optarg);
                break;
            case 'w':
                fetch_wait_max_ms = atoi(optarg);
                break;
            case 's':
                stats_interval_sec = atoi(optarg);
                break;
            case 'x':
                max_runtime_sec = atoi(optarg);
                break;
            case 'h':
                print_usage(argv[0]);
                return 0;
            default:
                print_usage(argv[0]);
                return 1;
        }
    }

    std::cout << "=== Kafka Benchmark ===" << std::endl;
    std::cout << "Brokers: " << brokers << std::endl;
    std::cout << "Topic: " << topic << std::endl;
    std::cout << "Partition: " << partition << std::endl;
    std::cout << "Mode: " << (count_only ? "count-only" : (process_payload ? "with-processing" : "basic")) << std::endl;
    std::cout << "Fetch min bytes: " << fetch_min_bytes << std::endl;
    std::cout << "Fetch wait max ms: " << fetch_wait_max_ms << std::endl;
    if (max_runtime_sec > 0) {
        std::cout << "Max runtime: " << max_runtime_sec << " s" << std::endl;
    } else {
        std::cout << "Max runtime: disabled" << std::endl;
    }
    std::cout << std::endl;

    /* Kafka consumer configuration */
    rd_kafka_conf_t *conf = rd_kafka_conf_new();
    rd_kafka_conf_set(conf, "queued.min.messages", "10000000", NULL, 0);
    rd_kafka_conf_set(conf, "session.timeout.ms", "6000", NULL, 0);
    rd_kafka_conf_set(conf, "auto.offset.reset", "earliest", NULL, 0);
    rd_kafka_conf_set(conf, "enable.partition.eof", "true", NULL, 0);
    rd_kafka_conf_set(conf, "fetch.queue.backoff.ms", "0", NULL, 0);
    rd_kafka_conf_set(conf, "max.partition.fetch.bytes", "1000000000", NULL, 0);
    rd_kafka_conf_set(conf, "fetch.max.bytes", "2147483135", NULL, 0);

    // Set fetch configuration from command-line arguments
    char fetch_min_bytes_str[32], fetch_wait_max_ms_str[32];
    snprintf(fetch_min_bytes_str, sizeof(fetch_min_bytes_str), "%d", fetch_min_bytes);
    snprintf(fetch_wait_max_ms_str, sizeof(fetch_wait_max_ms_str), "%d", fetch_wait_max_ms);
    rd_kafka_conf_set(conf, "fetch.min.bytes", fetch_min_bytes_str, NULL, 0);
    rd_kafka_conf_set(conf, "fetch.wait.max.ms", fetch_wait_max_ms_str, NULL, 0);

    if (rd_kafka_conf_set(conf, "bootstrap.servers", brokers, errstr,
                      sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        fprintf(stderr, "%% %s\n", errstr);
        return 1;
    }

    /* Prepare callback arguments */
    benchmark_cb_args_t cb_args = {0};
    cb_args.process_payload = process_payload;

    /* Select and set callback based on mode */
    void (*callback)(rd_kafka_message_t *, void *) =
        count_only ? benchmark_count_callback : benchmark_process_callback;

    /* Create Kafka consumer */
    rd_kafka_t *rk;
    if (!(rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr)))) {
        fprintf(stderr, "%% Failed to create Kafka consumer: %s\n", errstr);
        return 1;
    }

    /* Create topic handle */
    rd_kafka_topic_t *rkt;
    rkt = rd_kafka_topic_new(rk, topic, NULL);
    if (!rkt) {
        fprintf(stderr, "%% Failed to create topic object: %s\n",
                rd_kafka_err2str(rd_kafka_last_error()));
        rd_kafka_destroy(rk);
        return 1;
    }

    /* Create queue and start consuming */
    rd_kafka_queue_t *rkqu;
    rkqu = rd_kafka_queue_new(rk);
    ret = rd_kafka_consume_start_queue(rkt, partition, offset, rkqu);
    if (ret == -1) {
        fprintf(stderr, "%% Failed to start queue: %s\n",
                rd_kafka_err2str(rd_kafka_last_error()));
        rd_kafka_queue_destroy(rkqu);
        rd_kafka_topic_destroy(rkt);
        rd_kafka_destroy(rk);
        return 1;
    }

    /* Start benchmark */
    uint64_t start = ns_clock();
    uint64_t last_stats_time = start;
    size_t last_packet_count = 0;
    size_t last_byte_count = 0;
    uint64_t stats_interval_ns = (uint64_t)stats_interval_sec * 1000000000ULL;
    uint64_t max_runtime_ns = (uint64_t)max_runtime_sec * 1000000000ULL;
    int exit_loop = 0;

    std::cout << "Starting consumption..." << std::endl;

    rd_kafka_message_t *rkmessages[1024];
    while (!exit_loop) {
        if (max_runtime_sec > 0 && ns_clock() - start >= max_runtime_ns) {
            fprintf(stderr, "Consume timeout reached (%d s), stopping early\n", max_runtime_sec);
            break;
        }

        /* The callback is called automatically by rd_kafka_consume_queue */
        ssize_t r = rd_kafka_consume_batch_queue(rkqu, consume_timeout_ms, rkmessages, 1024);

        maybe_print_periodic_stats(
            stats_interval_sec,
            stats_interval_ns,
            start,
            &cb_args,
            &last_stats_time,
            &last_packet_count,
            &last_byte_count);

        if (r != -1) {
            for (int i = 0; (ssize_t)i < r; i++) {
                rd_kafka_message_t *rkm = rkmessages[i];
                if (rkm->err == RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                    fprintf(stderr, "End of partition %d reached\n", rkm->partition);
                    rd_kafka_message_destroy(rkm);
                    exit_loop = 1;
                    break;
                } else if (rkm->err) {
                    fprintf(stderr, "Error on partition %d: %s\n",
                            rkm->partition, rd_kafka_err2str(rkm->err));
                    rd_kafka_message_destroy(rkm);
                    exit_loop = 1;
                    continue;
                }
                callback(rkmessages[i],
                    (void *) &cb_args);
                rd_kafka_message_destroy(
                    rkmessages[i]);
            }
        }
    }

    uint64_t now = ns_clock();

    /* Cleanup */
    ret = rd_kafka_consume_stop(rkt, partition);
    if (ret == -1) {
        fprintf(stderr, "%% Error in consume_stop: %s\n",
                rd_kafka_err2str(rd_kafka_last_error()));
    }

    rd_kafka_queue_destroy(rkqu);
    rd_kafka_topic_destroy(rkt);
    rd_kafka_destroy(rk);

    /* Print statistics */
    uint64_t delta = now - start;
    double seconds = (double)delta / 1e9;
    double throughput_msgs = cb_args.packet_count / seconds;
    double throughput_mbps = (cb_args.byte_count * 8.0) / (seconds * 1e6);
    double throughput_MBps = throughput_mbps / 8.0;

    std::cout << std::endl;
    std::cout << "=== Results ===" << std::endl;
    std::cout << "Messages processed: " << cb_args.packet_count << std::endl;
    std::cout << "Bytes processed: " << cb_args.byte_count << std::endl;
    std::cout << "Duration: " << delta / NS_PER_MS << " ms (" << seconds << " s)" << std::endl;
    std::cout << "Throughput: " << throughput_msgs << " msg/s" << std::endl;
    std::cout << "Throughput: " << throughput_mbps << " Mbps" << std::endl;
    std::cout << "Throughput: " << throughput_MBps << " MB/s" << std::endl;
    std::cout << "RESULT-THROUGHPUT "<< throughput_MBps << std::endl;

    return 0;
}
