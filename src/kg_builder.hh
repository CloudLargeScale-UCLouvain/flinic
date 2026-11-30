#ifndef KG_BUILDER_HH
#define KG_BUILDER_HH

#include <cstdint>
#include <pthread.h>
#include <vector>

namespace kg {

struct KGHash {
    std::vector<uint32_t> keyGroupToQueue;  // size = maxParallelism
    uint64_t version = 0;
};

// Load balancing per Flink key group (at most maxParallelism exact counters) instead of per heavy-hitter key
class KGBuilder {
public:
    KGBuilder(uint64_t learning_target_records, int32_t max_parallelism, int32_t parallelism);

    void newSample(int32_t key_hash);
    void forceComplete();
    KGHash build();

    bool learningComplete() const { return learning_complete_; }
    bool learningActive() const { return !learning_complete_; }
    uint64_t samplesSeen() const { return samples_seen_; }
    uint64_t learningTargetRecords() const { return learning_target_records_; }
    uint64_t learningStartNs() const { return learning_start_ns_; }
    uint64_t learningEndNs() const { return learning_end_ns_; }

    int32_t maxParallelism() const { return max_parallelism_; }
    const std::vector<uint64_t> &keyGroupCounts() const { return key_group_counts_; }

private:
    void completeLearning();

    int32_t max_parallelism_;
    int32_t parallelism_;
    uint64_t learning_target_records_;
    uint64_t samples_seen_;
    uint64_t learning_start_ns_;
    uint64_t learning_end_ns_;
    bool learning_complete_;
    uint64_t build_version_;

    std::vector<uint64_t> key_group_counts_;  // exact per-key-group sample counts
};

// Per-thread adapter state wrapping KGBuilder/KGHash behind lb_ops_t (see ../lb_scheme.hh).
struct KGThreadState {
    KGBuilder *builder = nullptr;      // non-null only for the leader thread (tid 0)
    KGHash *hash = nullptr;            // shared across all threads
    pthread_barrier_t *barrier = nullptr;
    bool hash_ready = false;
    bool barrier_waited = false;
    bool learning_reported = false;
    uint8_t thid = 0;
};

}  // namespace kg

#endif  // KG_BUILDER_HH
