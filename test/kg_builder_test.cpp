// Standalone sanity check for KGBuilder, without Kafka or RDMA
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <random>
#include <vector>

#include "../src/kg_builder.hh"

// Globals read by kg_builder.cpp's adapter, defined only for the linker
int MAXPARALLELISM = 0;
int PARALLELISM = 0;

namespace {

kg::KGHash learn(uint32_t seed, int32_t max_parallelism, int32_t parallelism,
                  uint64_t n_samples, int32_t key_pool_size) {
    kg::KGBuilder builder(n_samples, max_parallelism, parallelism);
    std::mt19937 rng(seed);
    std::uniform_int_distribution<int32_t> key_dist(0, key_pool_size - 1);
    for (uint64_t i = 0; i < n_samples; i++) {
        builder.newSample(key_dist(rng));
    }
    if (!builder.learningComplete()) {
        fprintf(stderr, "FAIL: learning did not complete after %llu samples\n",
                (unsigned long long)n_samples);
        exit(1);
    }
    return builder.build();
}

}  // namespace

int main() {
    const int32_t max_parallelism = 128;
    const int32_t parallelism = 8;
    const uint64_t n_samples = 200000;
    int failures = 0;

    // (a) every key group maps to a valid queue in [0, parallelism)
    kg::KGHash hash = learn(42, max_parallelism, parallelism, n_samples, 300);
    if (hash.keyGroupToQueue.size() != static_cast<size_t>(max_parallelism)) {
        fprintf(stderr, "FAIL: keyGroupToQueue size %zu != maxParallelism %d\n",
                hash.keyGroupToQueue.size(), max_parallelism);
        failures++;
    }
    for (size_t kg_id = 0; kg_id < hash.keyGroupToQueue.size(); kg_id++) {
        uint32_t q = hash.keyGroupToQueue[kg_id];
        if (q >= static_cast<uint32_t>(parallelism)) {
            fprintf(stderr, "FAIL: key group %zu mapped to out-of-range queue %u\n", kg_id, q);
            failures++;
        }
    }
    printf("[a] all key groups map to a valid queue: %s\n", failures == 0 ? "PASS" : "FAIL");

    // (b) determinism: identical input -> identical output
    kg::KGHash hash_repeat = learn(42, max_parallelism, parallelism, n_samples, 300);
    bool deterministic = (hash.keyGroupToQueue == hash_repeat.keyGroupToQueue);
    if (!deterministic) {
        fprintf(stderr, "FAIL: build() is not deterministic for identical input\n");
        failures++;
    }
    printf("[b] build() deterministic for identical input: %s\n", deterministic ? "PASS" : "FAIL");

    // (c) balance under a roughly uniform key distribution
    {
        kg::KGBuilder builder(n_samples, max_parallelism, parallelism);
        std::mt19937 rng(7);
        std::uniform_int_distribution<int32_t> key_dist(0, 999);
        for (uint64_t i = 0; i < n_samples; i++) {
            builder.newSample(key_dist(rng));
        }
        kg::KGHash balanced_hash = builder.build();
        const auto &counts = builder.keyGroupCounts();
        std::vector<uint64_t> queue_loads(static_cast<size_t>(parallelism), 0);
        for (size_t kg_id = 0; kg_id < balanced_hash.keyGroupToQueue.size(); kg_id++) {
            queue_loads[balanced_hash.keyGroupToQueue[kg_id]] += counts[kg_id];
        }
        uint64_t min_load = *std::min_element(queue_loads.begin(), queue_loads.end());
        uint64_t max_load = *std::max_element(queue_loads.begin(), queue_loads.end());
        double ratio = static_cast<double>(max_load) / static_cast<double>(std::max<uint64_t>(min_load, 1));
        printf("Queue loads:");
        for (uint64_t load : queue_loads) printf(" %llu", (unsigned long long)load);
        printf(" (max/min=%.3f)\n", ratio);
        bool balanced = ratio < 1.2;
        if (!balanced) failures++;
        printf("[c] uniform-key load balanced across queues: %s\n", balanced ? "PASS" : "FAIL");
    }

    if (failures == 0) {
        printf("All tests passed.\n");
        return 0;
    }
    printf("%d check(s) failed.\n", failures);
    return 1;
}
