#include "dkg_builder.hh"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <limits>
#include <stdexcept>
#include <utility>

#include "../kafka_ingestion.h"
#include "../lb_scheme.hh"

extern int32_t compute_flink_operator_index_for_keyhash(int32_t maxParallelism, int32_t parallelism, int32_t keyHash);
extern uint64_t ns_clock(void);

namespace dkg {

namespace {

uint32_t selectLeastLoadedQueue(const std::vector<double> &queue_loads) {
    return static_cast<uint32_t>(
        std::distance(queue_loads.begin(),
                      std::min_element(queue_loads.begin(), queue_loads.end())));
}

}  // namespace

DKGBuilder::DKGBuilder(double theta,
                       double epsilon_factor,
                       int32_t k,
                       double factor,
                       uint64_t learning_target_records,
                       int32_t max_parallelism)
    : theta_(theta),
      epsilon_factor_(epsilon_factor),
      k_(k),
      factor_(factor),
      max_parallelism_(max_parallelism),
      codomain_(0),
      learning_target_records_(learning_target_records),
      samples_seen_(0),
      learning_start_ns_(0),
      learning_end_ns_(0),
      learning_complete_(false),
      build_version_(0),
      ss_(theta / epsilon_factor, theta),
      hash_function_distrib_() {
    if (!(theta > 0.0) || theta > 1.0) {
        throw std::invalid_argument("DKGBuilder: expected theta in (0,1]");
    }
    if (!(epsilon_factor >= 1.0)) {
        throw std::invalid_argument("DKGBuilder: expected epsilon_factor >= 1");
    }
    if (k <= 0) {
        throw std::invalid_argument("DKGBuilder: expected k > 0");
    }
    if (factor < 1.0) {
        throw std::invalid_argument("DKGBuilder: expected factor >= 1");
    }
    if (max_parallelism <= 0) {
        throw std::invalid_argument("DKGBuilder: expected max_parallelism > 0");
    }

    codomain_ = static_cast<int32_t>(std::ceil(static_cast<double>(k_) * factor_));
    if (codomain_ <= 0) {
        throw std::invalid_argument("DKGBuilder: invalid codomain size");
    }
    if (codomain_ > max_parallelism_) {
        codomain_ = max_parallelism_;
    }

    hash_function_distrib_.assign(static_cast<size_t>(codomain_), 0.0);

    if (learning_target_records_ == 0) {
        learning_complete_ = true;
    }
}

int32_t DKGBuilder::sparseBucketForKeyHash(int32_t key_hash) const {
    if (codomain_ <= 1) {
        return 0;
    }
    int32_t bucket = compute_flink_operator_index_for_keyhash(max_parallelism_, codomain_, key_hash);
    if (bucket < 0 || bucket >= codomain_) {
        throw std::runtime_error("DKGBuilder: sparse bucket out of range");
    }
    return bucket;
}

void DKGBuilder::completeLearning() {
    if (learning_complete_) {
        return;
    }
    learning_complete_ = true;
    learning_end_ns_ = ns_clock();
}

void DKGBuilder::forceComplete() {
    completeLearning();
}

void DKGBuilder::newSample(int32_t key_hash) {
    if (learning_complete_) {
        return;
    }

    if (samples_seen_ == 0) {
        learning_start_ns_ = ns_clock();
    }

    ++samples_seen_;
    ss_.new_sample(key_hash);
    const int32_t sparse_bucket = sparseBucketForKeyHash(key_hash);
    hash_function_distrib_[static_cast<size_t>(sparse_bucket)] += 1.0;

    if (samples_seen_ >= learning_target_records_) {
        completeLearning();
    }
}

DKGHash DKGBuilder::build() {
    if (!learning_complete_) {
        throw std::runtime_error("DKGBuilder: build() called before learning completion");
    }

    dkg_log(
            "[LB_DKG][build] start: samples=%llu target=%llu k=%d codomain=%d\n",
            (unsigned long long)samples_seen_,
            (unsigned long long)learning_target_records_,
            k_,
            codomain_);

    DKGHash dkg_hash;
    dkg_hash.sparseBucketToQueue.resize(static_cast<size_t>(codomain_), 0);

    std::vector<double> residual_hash_function_distrib = hash_function_distrib_;
    std::vector<double> queue_loads(static_cast<size_t>(k_), 0.0);
    std::vector<std::pair<int32_t, double>> most_frequent_entries;
    const auto heavy_hitters = ss_.get_heavy_hitters();

    dkg_log( "[LB_DKG][build] step1 heavy-hitters: count=%zu\n", heavy_hitters.size());

    for (const auto &entry : heavy_hitters) {
        const int32_t key_hash = entry.first;
        const int32_t abs_key_hash = (key_hash < 0) ? -key_hash : key_hash;
        const double estimate = static_cast<double>(entry.second);
        most_frequent_entries.emplace_back(abs_key_hash, estimate);
        dkg_hash.mostFrequent[abs_key_hash] = estimate;

        const int32_t bucket = sparseBucketForKeyHash(key_hash);
        const double current = residual_hash_function_distrib[static_cast<size_t>(bucket)];
        residual_hash_function_distrib[static_cast<size_t>(bucket)] =
            (estimate >= current) ? 0.0 : (current - estimate);

        dkg_log(
                "[LB_DKG][build]   HH key_hash=%x abs_key_hash=%x est=%.0f bucket=%d bucket_before=%.0f bucket_after=%.0f\n",
                key_hash,
                abs_key_hash,
                estimate,
                bucket,
                current,
                residual_hash_function_distrib[static_cast<size_t>(bucket)]);
    }

    dkg_log( "[LB_DKG][build] step2 residual buckets:\n");
    for (int32_t bucket = 0; bucket < codomain_; bucket++) {
        const int32_t partition_id = -(bucket + 1);
        const double load = residual_hash_function_distrib[static_cast<size_t>(bucket)];
        most_frequent_entries.emplace_back(partition_id, load);
        dkg_hash.mostFrequent[partition_id] = load;
        dkg_log(
                "[LB_DKG][build]   bucket=%d partition_id=%d residual_load=%.0f\n",
                bucket,
                partition_id,
                load);
    }

    std::sort(most_frequent_entries.begin(), most_frequent_entries.end(),
              [](const auto &a, const auto &b) { return a.second > b.second; });

    dkg_log( "[LB_DKG][build] step3 sorted partitions:\n");
    for (size_t i = 0; i < most_frequent_entries.size(); i++) {
        const int32_t partition_id = most_frequent_entries[i].first;
        const double load = most_frequent_entries[i].second;
        if (partition_id >= 0) {
            dkg_log(
                    "[LB_DKG][build]   sorted[%zu] HH key_hash=%x load=%.0f\n",
                    i,
                    partition_id,
                    load);
        } else {
            dkg_log(
                    "[LB_DKG][build]   sorted[%zu] bucket=%d load=%.0f\n",
                    i,
                    -partition_id - 1,
                    load);
        }
    }

    dkg_log( "[LB_DKG][build] step4 greedy assignment:\n");
    for (const auto &entry : most_frequent_entries) {
        const int32_t partition_id = entry.first;
        const double load = entry.second;
        const uint32_t queue_id = selectLeastLoadedQueue(queue_loads);
        const double queue_before = queue_loads[queue_id];
        queue_loads[queue_id] += load;
        const double queue_after = queue_loads[queue_id];

        if (partition_id >= 0) {
            dkg_hash.heavyHitterToQueue[partition_id] = queue_id;
            dkg_log(
                    "[LB_DKG][build]   assign HH key_hash=%x load=%.0f -> queue=%u (before=%.0f after=%.0f)\n",
                    partition_id,
                    load,
                    queue_id,
                    queue_before,
                    queue_after);
            continue;
        }

        const int32_t bucket = -partition_id - 1;
        if (bucket >= 0 && bucket < codomain_) {
            dkg_hash.sparseBucketToQueue[static_cast<size_t>(bucket)] = queue_id;
            dkg_log(
                    "[LB_DKG][build]   assign bucket=%d load=%.0f -> queue=%u (before=%.0f after=%.0f)\n",
                    bucket,
                    load,
                    queue_id,
                    queue_before,
                    queue_after);
        }
    }

    dkg_log( "[LB_DKG][build] step5 final queue loads:\n");
    for (size_t queue = 0; queue < queue_loads.size(); queue++) {
        dkg_log( "[LB_DKG][build]   queue[%zu]=%.0f\n", queue, queue_loads[queue]);
    }

    dkg_hash.version = ++build_version_;
    dkg_log(
            "[LB_DKG][build] done: version=%llu hh_to_queue=%zu sparse_to_queue=%zu\n",
            (unsigned long long)dkg_hash.version,
            dkg_hash.heavyHitterToQueue.size(),
            dkg_hash.sparseBucketToQueue.size());
    return dkg_hash;
}

}  // namespace dkg

// lb_ops_t adapter -- wraps the DKG algorithm above behind the scheme-agnostic interface.
namespace {

uint32_t dkg_select_queue(void *state, int32_t hashcode) {
    auto *st = static_cast<dkg::DKGThreadState *>(state);
    if (likely(st->hash_ready && st->hash != nullptr)) {
        // Use absolute value for heavy hitter lookup to disambiguate from bucket IDs (which are negative).
        int32_t abs_hashcode = (hashcode < 0) ? -hashcode : hashcode;
        auto it = st->hash->heavyHitterToQueue.find(abs_hashcode);
        if (it != st->hash->heavyHitterToQueue.end()) {
            return it->second;
        }

        const auto &bucket_to_queue = st->hash->sparseBucketToQueue;
        if (!bucket_to_queue.empty()) {
            int32_t bucket = compute_flink_operator_index_for_keyhash(
                MAXPARALLELISM,
                static_cast<int32_t>(bucket_to_queue.size()),
                hashcode
            );
            if (bucket >= 0 && bucket < static_cast<int32_t>(bucket_to_queue.size())) {
                return bucket_to_queue[static_cast<size_t>(bucket)];
            }
        }
    }

    return compute_flink_operator_index_for_keyhash(MAXPARALLELISM, PARALLELISM, hashcode);
}

bool dkg_should_emit(void *state, int32_t hashcode) {
    auto *st = static_cast<dkg::DKGThreadState *>(state);
    if (unlikely(st->builder != nullptr && st->builder->learningActive())) {
        st->builder->newSample(hashcode);
        return false;
    }

    if (unlikely(!st->hash_ready && st->barrier != nullptr)) {
        if (st->builder != nullptr) {
            // Leader thread builds once, then releases all threads.
            *st->hash = st->builder->build();
            st->hash_ready = true;
            if (!st->barrier_waited) {
                pthread_barrier_wait(st->barrier);
                st->barrier_waited = true;
            }
        } else {
            // Non-leader threads wait for the shared DKG hash to be ready.
            if (!st->barrier_waited) {
                pthread_barrier_wait(st->barrier);
                st->barrier_waited = true;
            }
            st->hash_ready = true;
        }
    }

    return true;
}

bool dkg_is_ready(void *state) {
    return static_cast<dkg::DKGThreadState *>(state)->hash_ready;
}

void dkg_report_summary(void *state) {
    auto *st = static_cast<dkg::DKGThreadState *>(state);
    if (st->learning_reported) return;
    if (st->builder == nullptr) return;
    st->learning_reported = true;

    /* Learning-phase results (heavy hitters) */
    const dkg::DKGBuilder &builder = *st->builder;
    const uint64_t start_ns = builder.learningStartNs();
    const uint64_t end_ns = builder.learningEndNs();
    const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0;
    dkg_log(
            "[%d][LB_DKG] Learning complete: samples=%llu/%llu, duration=%.3f ms\n",
            st->thid,
            (unsigned long long)builder.samplesSeen(),
            (unsigned long long)builder.learningTargetRecords(),
            (double)duration_ns / 1e6);

    std::vector<std::pair<int32_t, uint64_t>> heavy_hitters;
    for (const auto &entry : builder.getHeavyHitters()) {
        heavy_hitters.push_back(entry);
    }
    std::sort(heavy_hitters.begin(), heavy_hitters.end(),
                [](const auto &a, const auto &b) { return a.second > b.second; });
    dkg_log( "[%d][LB_DKG] Heavy hitters (learning result): %zu\n", st->thid, heavy_hitters.size());
    for (size_t i = 0; i < heavy_hitters.size(); i++) {
        dkg_log(
                "[%d][LB_DKG]   HH[%zu] key_hash=%x est=%llu\n",
                st->thid,
                i,
                heavy_hitters[i].first,
                (unsigned long long)heavy_hitters[i].second);
    }

    const std::vector<double> &distrib = builder.hashFunctionDistrib();
    if (!distrib.empty()) {
        double min_load = std::numeric_limits<double>::infinity();
        double max_load = 0.0;
        double total_load = 0.0;
        int min_bucket = -1;
        int max_bucket = -1;
        std::vector<std::pair<int32_t, double>> buckets;
        buckets.reserve(distrib.size());

        for (size_t i = 0; i < distrib.size(); i++) {
            const double load = distrib[i];
            total_load += load;
            buckets.emplace_back(static_cast<int32_t>(i), load);
            if (load < min_load) {
                min_load = load;
                min_bucket = static_cast<int32_t>(i);
            }
            if (load > max_load) {
                max_load = load;
                max_bucket = static_cast<int32_t>(i);
            }
        }

        std::sort(buckets.begin(), buckets.end(),
                    [](const auto &a, const auto &b) { return a.second > b.second; });
        const double avg_load = total_load / static_cast<double>(distrib.size());
        dkg_log(
                "[%d][LB_DKG] Sparse buckets (learning result): codomain=%d min=%.0f(b%d) max=%.0f(b%d) avg=%.2f\n",
                st->thid,
                builder.codomainSize(),
                min_load,
                min_bucket,
                max_load,
                max_bucket,
                avg_load);
        for (size_t i = 0; i < buckets.size(); i++) {
            dkg_log(
                    "[%d][LB_DKG]   Bucket[%zu] id=%d load=%.0f\n",
                    st->thid,
                    i,
                    buckets[i].first,
                    buckets[i].second);
        }
    }

    /* Build-phase results (assignments) - do not compute anything, just print stored mappings */
    if (st->hash != nullptr) {
        const dkg::DKGHash &hash = *st->hash;
        dkg_log( "[%d][LB_DKG] Build result: version=%llu heavyHitterToQueue=%zu sparseBucketToQueue=%zu\n",
                st->thid,
                (unsigned long long)hash.version,
                hash.heavyHitterToQueue.size(),
                hash.sparseBucketToQueue.size());
        dkg_log(
                "[%d][LB_DKG] Final routing: heavy hitters use heavyHitterToQueue; others use bucket=compute_flink_operator_index_for_keyhash(maxParallelism=%d, codomain=%d, key_hash) then sparseBucketToQueue[bucket]\n",
                st->thid,
                MAXPARALLELISM,
                builder.codomainSize());

        if (!hash.heavyHitterToQueue.empty()) {
            dkg_log( "[%d][LB_DKG] Heavy-hitter -> queue assignments:\n", st->thid);
            for (const auto &entry : hash.heavyHitterToQueue) {
                dkg_log( "[%d][LB_DKG]   key_hash=%x -> queue=%u\n", st->thid, entry.first, entry.second);
            }
        }

        if (!hash.sparseBucketToQueue.empty()) {
            dkg_log( "[%d][LB_DKG] Sparse-bucket -> queue assignments (index -> queue):\n", st->thid);
            for (size_t i = 0; i < hash.sparseBucketToQueue.size(); ++i) {
                dkg_log( "[%d][LB_DKG]   bucket[%zu] -> queue=%u\n", st->thid, i, hash.sparseBucketToQueue[i]);
            }
        }
    } else {
        dkg_log( "[%d][LB_DKG] No DKGHash available to report build results\n", st->thid);
    }
}

}  // namespace

const lb_ops_t LB_OPS_DKG = { dkg_select_queue, dkg_should_emit, dkg_is_ready, dkg_report_summary };
