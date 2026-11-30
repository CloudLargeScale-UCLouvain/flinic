#include "kafka_ingestion.h"
#include <vector>

// Global variables
char *BROKERS;
char *TOPIC;
const char *RDMA_SERVER = "10.100.0.5";
uint32_t FIRST_RDMA_PORT = 8061;
int NTHREADS;
int PARALLELISM;
int MAXPARALLELISM = 128;
int NPARTITIONS;
int BATCH_SIZE;
int JSON_OBJECT_SIZE = 300;
int RDMA_OBJECT_SIZE = sizeof(fruit_quantity_reduced_t);
int STATS_WINDOW_S = 10;
int MAX_RUNTIME_S = TIMEOUT_S;
int ENABLE_PARTITION_EOF = 1;
int FETCH_WAIT_MAX_MS = 1000;  // fetch.wait.max.ms
int FETCH_MIN_BYTES = 1;  // fetch.min.bytes
// JSON buffer capacity in messages (-c), independent of the RDMA batch size (-B)
int JSON_BATCH_CAPACITY = 1000;
uint64_t LEARNING_RECORDS = 1000000;
double DKG_THETA = 0.01;
double DKG_EPSILON_FACTOR = 2.0;
double DKG_SPARSE_FACTOR = 1.0;

int main(int argc, char **argv) {
    int opt;
    bool use_dkg = false;
    bool use_kg = false;
    const char *optstr = "b:t:j:p:B:P:M:J:R:f:s:x:e:w:m:c:DKL:Y:E:A:C:";

    while ((opt = getopt(argc, argv, optstr)) != -1) {
        switch (opt) {
            case 'b':
                BROKERS = optarg;
                break;
            case 't':
                TOPIC = optarg;
                break;
            case 'p':
                NPARTITIONS = atoi(optarg);
                break;
            case 'j':
                NTHREADS = atoi(optarg);
                break;
            case 'B':
                BATCH_SIZE = atoi(optarg);
                break;
            case 'P':
                PARALLELISM = atoi(optarg);
                break;
            case 'M':
                MAXPARALLELISM = atoi(optarg);
                break;
            case 'J':
                JSON_OBJECT_SIZE = atoi(optarg);
                break;
            case 'R':
                RDMA_OBJECT_SIZE = atoi(optarg);
                break;
            case 'f': {
                int first_port = atoi(optarg);
                if (first_port <= 0) {
                    fprintf(stderr, "Invalid first RDMA port: %s\n", optarg);
                    exit(1);
                }
                FIRST_RDMA_PORT = (uint32_t) first_port;
                break;
            }
            case 's':
                STATS_WINDOW_S = atoi(optarg);
                break;
            case 'x':
                MAX_RUNTIME_S = atoi(optarg);
                break;
            case 'e': {
                int enable = atoi(optarg);
                if (enable != 0 && enable != 1) {
                    fprintf(stderr, "Invalid enable.partition.eof: %s (expected 0 or 1)\n", optarg);
                    exit(1);
                }
                ENABLE_PARTITION_EOF = enable;
                break;
            }
            case 'w':
                FETCH_WAIT_MAX_MS = atoi(optarg);
                break;
            case 'm':
                FETCH_MIN_BYTES = atoi(optarg);
                break;
            case 'c':
                JSON_BATCH_CAPACITY = atoi(optarg);
                break;
            case 'D':
                use_dkg = true;
                break;
            case 'K':
                use_kg = true;
                break;
            case 'L':
                LEARNING_RECORDS = strtoull(optarg, NULL, 10);
                break;
            case 'Y':
                DKG_THETA = atof(optarg);
                break;
            case 'E':
                DKG_EPSILON_FACTOR = atof(optarg);
                break;
            case 'A':
                DKG_SPARSE_FACTOR = atof(optarg);
                break;
            case 'C':
                CONTROL_PORT = atoi(optarg);
                break;
            default:
                fprintf(stderr, "Unknown option: %c\n", opt);
                exit(1);
        }
    }

    if (NTHREADS <= 0 || PARALLELISM <= 0 || NPARTITIONS <= 0 || BATCH_SIZE <= 0 ||
        JSON_OBJECT_SIZE <= 0 || RDMA_OBJECT_SIZE <= 0 || FIRST_RDMA_PORT == 0 ||
        STATS_WINDOW_S <= 0 || MAX_RUNTIME_S < 0 ||
        FETCH_WAIT_MAX_MS <= 0 || FETCH_MIN_BYTES <= 0 || JSON_BATCH_CAPACITY <= 0 ||
        (ENABLE_PARTITION_EOF != 0 && ENABLE_PARTITION_EOF != 1) ||
        LEARNING_RECORDS == 0 ||
        DKG_THETA <= 0.0 || DKG_THETA > 1.0 ||
        DKG_EPSILON_FACTOR < 1.0 ||
        DKG_SPARSE_FACTOR < 1.0 || CONTROL_PORT < 0
        ) {
        fprintf(stderr, "Invalid args: expected -j <NTHREADS> -p <NPARTITIONS> -P <PARALLELISM> -B <BATCH_SIZE> "
                        "[-J <JSON_OBJECT_SIZE> > 0] [-R <RDMA_OBJECT_SIZE> > 0] [-f <FIRST_RDMA_PORT> > 0] "
                        "[-s <STATS_WINDOW_S> > 0] [-x <MAX_RUNTIME_S> >= 0, 0 disables timeout] "
                        "[-e <enable.partition.eof> 0|1] "
                        "[-w <FETCH_WAIT_MAX_MS> > 0] [-m <FETCH_MIN_BYTES> > 0] "
                        "[-c <JSON_BATCH_CAPACITY> > 0, decoupled from -B]"
                        " [-D enable DKG scheme] [-K enable KG scheme] [-L <learning records> > 0] "
                        "[-Y <theta> in (0,1]] [-E <epsilon factor> >= 1] [-A <sparse factor> >= 1] "
                        "[-C <control port> enable fault tolerance]\n");
        exit(1);
    }

    if (CONTROL_PORT && (use_dkg || use_kg)) {
        fprintf(stderr, "Invalid args: -C (fault tolerance) does not support load-balancing schemes (-D/-K)\n");
        exit(1);
    }

    if (use_dkg && use_kg) {
        fprintf(stderr, "Invalid args: -D (DKG) and -K (KG) are mutually exclusive load-balancing schemes\n");
        exit(1);
    }

#ifdef NO_SHUFFLE
    if (use_dkg || use_kg) {
        fprintf(stderr, "Invalid args: -D/-K (load balancing) require shuffling; this binary was built with -DNO_SHUFFLE\n");
        exit(1);
    }
#endif
#if defined(PARSER_IMPL_Q1) || defined(PARSER_IMPL_Q2)
    if (use_dkg || use_kg) {
        fprintf(stderr, "Invalid args: -D/-K not supported, q1/q2 use thread-local routing\n");
        exit(1);
    }
#endif

    #ifdef NO_SHUFFLE
    std::cout << "WARNING: NO_SHUFFLE is on" << std::endl;
    if (PARALLELISM < NTHREADS) {
        fprintf(stderr, "Invalid args: with NO_SHUFFLE, expected PARALLELISM >= NTHREADS.\n");
        exit(1);
    } else if (PARALLELISM > NTHREADS) {
        fprintf(stderr, "Warning: PARALLELISM > NTHREADS, but without shuffle only NTHREADS subtasks will be reached.\n");
    }
    #endif

    #ifdef NO_JSON
    std::cout << "WARNING: NO_JSON is on" << std::endl;
    #else
    std::cout << "simdjson will use implementation " << simdjson::get_active_implementation()->name() << ": " << simdjson::get_active_implementation()->description() << std::endl;
    #endif
    #ifdef NO_RDMA
    std::cout << "WARNING: NO_RDMA is on" << std::endl;
    #endif
    if (use_dkg) {
        std::cout << "LB_DKG enabled: records=" << LEARNING_RECORDS
                  << ", theta=" << DKG_THETA
                  << ", epsilon_factor=" << DKG_EPSILON_FACTOR
                  << ", sparse_factor=" << DKG_SPARSE_FACTOR
                  << std::endl;
    }
    if (use_kg) {
        std::cout << "LB_KG enabled: records=" << LEARNING_RECORDS << std::endl;
    }


    pthread_t threads[NTHREADS];
    struct targs thread_args[NTHREADS];
    memset(thread_args, 0, NTHREADS * sizeof(struct targs));

    if (NPARTITIONS < NTHREADS) {
        printf("WARNING: Only %d threads needed to process all the partitions, but %d were given.\n",
               NPARTITIONS, NTHREADS);
        NTHREADS = NPARTITIONS;
    }

    if (CONTROL_PORT) {
        std::cout << "Fault tolerance enabled: control channel " << RDMA_SERVER << ":" << CONTROL_PORT << std::endl;
        control_start(RDMA_SERVER, NPARTITIONS);
    }

    dkg::DKGBuilder *shared_dkg_builder = nullptr;
    dkg::DKGHash *shared_dkg_hash = nullptr;
    pthread_barrier_t dkg_barrier;
    std::vector<dkg::DKGThreadState> dkg_thread_states;
    if (use_dkg) {
        shared_dkg_builder = new dkg::DKGBuilder(
            DKG_THETA,
            DKG_EPSILON_FACTOR,
            PARALLELISM,
            DKG_SPARSE_FACTOR,
            LEARNING_RECORDS,
            MAXPARALLELISM
        );
        shared_dkg_hash = new dkg::DKGHash();
        pthread_barrier_init(&dkg_barrier, nullptr, NTHREADS);
        dkg_thread_states.resize(NTHREADS);
    }

    kg::KGBuilder *shared_kg_builder = nullptr;
    kg::KGHash *shared_kg_hash = nullptr;
    pthread_barrier_t kg_barrier;
    std::vector<kg::KGThreadState> kg_thread_states;
    if (use_kg) {
        shared_kg_builder = new kg::KGBuilder(LEARNING_RECORDS, MAXPARALLELISM, PARALLELISM);
        shared_kg_hash = new kg::KGHash();
        pthread_barrier_init(&kg_barrier, nullptr, NTHREADS);
        kg_thread_states.resize(NTHREADS);
    }

    int base_ppt = NPARTITIONS / NTHREADS;
    int remainder_ppt = NPARTITIONS % NTHREADS;
    int current_start_partition = 0;
    for (int i = 0; i < NTHREADS; i++) {
        int n_to_process = base_ppt + (remainder_ppt ? 1 : 0);

        thread_args[i].tid = i;
        thread_args[i].p_start = current_start_partition;
        thread_args[i].p_stop = current_start_partition + n_to_process;
        thread_args[i].json_batch_size = JSON_BATCH_CAPACITY;
        thread_args[i].rdma_batch_size = BATCH_SIZE;
        if (use_dkg) {
            dkg_thread_states[i].builder = (i == 0) ? shared_dkg_builder : nullptr;
            dkg_thread_states[i].hash = shared_dkg_hash;
            dkg_thread_states[i].barrier = &dkg_barrier;
            dkg_thread_states[i].thid = static_cast<uint8_t>(i);
            thread_args[i].lb_ops = &LB_OPS_DKG;
            thread_args[i].lb_state = &dkg_thread_states[i];
        } else if (use_kg) {
            kg_thread_states[i].builder = (i == 0) ? shared_kg_builder : nullptr;
            kg_thread_states[i].hash = shared_kg_hash;
            kg_thread_states[i].barrier = &kg_barrier;
            kg_thread_states[i].thid = static_cast<uint8_t>(i);
            thread_args[i].lb_ops = &LB_OPS_KG;
            thread_args[i].lb_state = &kg_thread_states[i];
        } else {
            thread_args[i].lb_ops = &LB_OPS_NONE;
            thread_args[i].lb_state = nullptr;
        }

        pthread_create(&threads[i], NULL, thread_run, (void*) &thread_args[i]);

        current_start_partition += n_to_process;
        if (remainder_ppt > 0) remainder_ppt--;
    }

    size_t kafka_total = 0, rdma_total = 0;
    uint64_t kafka_bytes_total = 0;
    bool any_timeout = false;
    uint64_t max_time = 0;
    for (int i = 0; i < NTHREADS; i++) {
        pthread_join(threads[i], NULL);
        kafka_total += thread_args[i].kafka_result;
        kafka_bytes_total += thread_args[i].kafka_bytes_result;
        rdma_total += thread_args[i].rdma_result;
        any_timeout = any_timeout || thread_args[i].timeout_triggered;
        uint64_t thread_time = thread_args[i].time_ns;
        if (thread_time > max_time)
            max_time = thread_time;
    }

    double seconds = (double)max_time / 1e9;
    double throughput_msgs = (seconds > 0.0) ? ((double)kafka_total / seconds) : 0.0;
    double throughput_mbps = (seconds > 0.0) ? ((double)kafka_bytes_total * 8.0) / (seconds * 1e6) : 0.0;
    double throughput_MBps = throughput_mbps / 8.0;

    printf("[MAIN] Processed %ld Kafka messages (%llu bytes), sent %ld messages via RDMA, in %ld ms\n",
           kafka_total,
           (unsigned long long)kafka_bytes_total,
           rdma_total,
           max_time / NS_PER_MS);
    printf("[MAIN] Throughput %.0f msg/s, %.2f Mbps (%.2f MB/s)\n",
           throughput_msgs,
           throughput_mbps,
           throughput_MBps);
    if (any_timeout) {
        printf("[MAIN] Timeout condition triggered\n");
    }
    printf("RESULT-DURATION %ld ms\n", max_time / NS_PER_MS);
    printf("RESULT-BYTES %llu\n", (unsigned long long)kafka_bytes_total);
    printf("RESULT-THROUGHPUT %f\n", throughput_MBps);
    printf("RESULT-THROUGHPUT-Mb %f\n", throughput_mbps);
    printf("RESULT-THROUGHPUT-MSGS %f\n", throughput_msgs);
}
