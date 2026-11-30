#ifndef DKG_TYPES_HH
#define DKG_TYPES_HH

#include <cstdint>
#include <unordered_map>
#include <vector>

namespace dkg {

struct LearningConfig {
    bool enabled = false;
    uint64_t target_records = 0;
    double theta = 0.01;
    double epsilon = 0.005;
    int32_t sparse_bucket_count = 1;
    int32_t max_parallelism = 128;
};

struct DKGHash {
    std::unordered_map<int32_t, double> mostFrequent;
    std::unordered_map<int32_t, uint32_t> heavyHitterToQueue;
    std::vector<uint32_t> sparseBucketToQueue;
    uint64_t version = 0;
};

}  // namespace dkg

#endif  // DKG_TYPES_HH
