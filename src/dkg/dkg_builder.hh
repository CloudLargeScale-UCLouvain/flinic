#ifndef DKG_BUILDER_HH
#define DKG_BUILDER_HH

#include <cstdint>
#include <pthread.h>
#include <unordered_map>
#include <vector>

#include "dkg_types.hh"
#include "space_saving.hh"

namespace dkg {

class DKGBuilder {
public:
    DKGBuilder(double theta,
               double epsilon_factor,
               int32_t k,
               double factor,
               uint64_t learning_target_records,
               int32_t max_parallelism);

    void newSample(int32_t key_hash);
    void forceComplete();
    DKGHash build();

    bool learningComplete() const { return learning_complete_; }
    bool learningActive() const { return !learning_complete_; }
    uint64_t samplesSeen() const { return samples_seen_; }
    uint64_t learningTargetRecords() const { return learning_target_records_; }
    uint64_t learningStartNs() const { return learning_start_ns_; }
    uint64_t learningEndNs() const { return learning_end_ns_; }

    int32_t codomainSize() const { return codomain_; }
    const std::vector<double> &hashFunctionDistrib() const { return hash_function_distrib_; }
    std::unordered_map<int32_t, uint64_t> getHeavyHitters() const { return ss_.get_heavy_hitters(); }
    const SpaceSaving &spaceSaving() const { return ss_; }

private:
    int32_t sparseBucketForKeyHash(int32_t key_hash) const;
    void completeLearning();

    double theta_;
    double epsilon_factor_;
    int32_t k_;
    double factor_;
    int32_t max_parallelism_;
    int32_t codomain_;
    uint64_t learning_target_records_;
    uint64_t samples_seen_;
    uint64_t learning_start_ns_;
    uint64_t learning_end_ns_;
    bool learning_complete_;
    uint64_t build_version_;

    SpaceSaving ss_;
    std::vector<double> hash_function_distrib_;
};

// Per-thread adapter state wrapping DKGBuilder/DKGHash behind lb_ops_t (see ../lb_scheme.hh).
struct DKGThreadState {
    DKGBuilder *builder = nullptr;      // non-null only for the leader thread (tid 0)
    DKGHash *hash = nullptr;            // shared across all threads
    pthread_barrier_t *barrier = nullptr;
    bool hash_ready = false;
    bool barrier_waited = false;
    bool learning_reported = false;
    uint8_t thid = 0;
};

}  // namespace dkg

#endif  // DKG_BUILDER_HH
