#include "kg_builder.hh"

#include <algorithm>
#include <cstdio>
#include <stdexcept>

#include "kafka_ingestion.h"
#include "lb_scheme.hh"

namespace kg {

namespace {

uint32_t selectLeastLoadedQueue(const std::vector<uint64_t> &queue_loads) {
    return static_cast<uint32_t>(
        std::distance(queue_loads.begin(),
                      std::min_element(queue_loads.begin(), queue_loads.end())));
}

}  // namespace

KGBuilder::KGBuilder(uint64_t learning_target_records, int32_t max_parallelism, int32_t parallelism)
    : max_parallelism_(max_parallelism),
      parallelism_(parallelism),
      learning_target_records_(learning_target_records),
      samples_seen_(0),
      learning_start_ns_(0),
      learning_end_ns_(0),
      learning_complete_(false),
      build_version_(0),
      key_group_counts_() {
    if (max_parallelism <= 0) {
        throw std::invalid_argument("KGBuilder: expected max_parallelism > 0");
    }
    if (parallelism <= 0) {
        throw std::invalid_argument("KGBuilder: expected parallelism > 0");
    }

    key_group_counts_.assign(static_cast<size_t>(max_parallelism_), 0);

    if (learning_target_records_ == 0) {
        learning_complete_ = true;
    }
}

void KGBuilder::completeLearning() {
    if (learning_complete_) {
        return;
    }
    learning_complete_ = true;
    learning_end_ns_ = ns_clock();
}

void KGBuilder::forceComplete() {
    completeLearning();
}

void KGBuilder::newSample(int32_t key_hash) {
    if (learning_complete_) {
        return;
    }

    if (samples_seen_ == 0) {
        learning_start_ns_ = ns_clock();
    }

    ++samples_seen_;
    const int32_t key_group = compute_flink_keygroup_for_keyhash(key_hash, max_parallelism_);
    key_group_counts_[static_cast<size_t>(key_group)]++;

    if (samples_seen_ >= learning_target_records_) {
        completeLearning();
    }
}

KGHash KGBuilder::build() {
    if (!learning_complete_) {
        throw std::runtime_error("KGBuilder: build() called before learning completion");
    }

    KGHash kg_hash;
    kg_hash.keyGroupToQueue.resize(static_cast<size_t>(max_parallelism_), 0);

    // Heaviest key groups first; stable_sort keeps build() deterministic
    std::vector<int32_t> order(static_cast<size_t>(max_parallelism_));
    for (size_t i = 0; i < order.size(); i++) {
        order[i] = static_cast<int32_t>(i);
    }
    std::stable_sort(order.begin(), order.end(), [this](int32_t a, int32_t b) {
        return key_group_counts_[static_cast<size_t>(a)] > key_group_counts_[static_cast<size_t>(b)];
    });

    std::vector<uint64_t> queue_loads(static_cast<size_t>(parallelism_), 0);
    for (int32_t key_group : order) {
        const uint64_t load = key_group_counts_[static_cast<size_t>(key_group)];
        const uint32_t queue_id = selectLeastLoadedQueue(queue_loads);
        queue_loads[queue_id] += load;
        kg_hash.keyGroupToQueue[static_cast<size_t>(key_group)] = queue_id;
    }

    kg_hash.version = ++build_version_;
    return kg_hash;
}

}  // namespace kg

// lb_ops_t adapter -- wraps the KG algorithm above behind the scheme-agnostic interface.
namespace {

uint32_t kg_select_queue(void *state, int32_t hashcode) {
    auto *st = static_cast<kg::KGThreadState *>(state);
    if (likely(st->hash_ready && st->hash != nullptr)) {
        const int32_t key_group = compute_flink_keygroup_for_keyhash(hashcode, MAXPARALLELISM);
        const auto &table = st->hash->keyGroupToQueue;
        if (key_group >= 0 && key_group < static_cast<int32_t>(table.size())) {
            return table[static_cast<size_t>(key_group)];
        }
    }

    return compute_flink_operator_index_for_keyhash(MAXPARALLELISM, PARALLELISM, hashcode);
}

bool kg_should_emit(void *state, int32_t hashcode) {
    auto *st = static_cast<kg::KGThreadState *>(state);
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
            // Non-leader threads wait for the shared KG hash to be ready.
            if (!st->barrier_waited) {
                pthread_barrier_wait(st->barrier);
                st->barrier_waited = true;
            }
            st->hash_ready = true;
        }
    }

    return true;
}

bool kg_is_ready(void *state) {
    return static_cast<kg::KGThreadState *>(state)->hash_ready;
}

void kg_report_summary(void *state) {
    auto *st = static_cast<kg::KGThreadState *>(state);
    if (st->learning_reported) return;
    if (st->builder == nullptr) return;
    st->learning_reported = true;

    const kg::KGBuilder &builder = *st->builder;
    const uint64_t start_ns = builder.learningStartNs();
    const uint64_t end_ns = builder.learningEndNs();
    const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0;
    fprintf(stderr,
            "[%d][LB_KG] Learning complete: samples=%llu/%llu, duration=%.3f ms\n",
            st->thid,
            (unsigned long long)builder.samplesSeen(),
            (unsigned long long)builder.learningTargetRecords(),
            (double)duration_ns / 1e6);

    if (st->hash != nullptr) {
        const auto &table = st->hash->keyGroupToQueue;
        const auto &counts = builder.keyGroupCounts();
        std::vector<uint64_t> queue_loads(static_cast<size_t>(PARALLELISM), 0);
        for (size_t key_group = 0; key_group < table.size(); key_group++) {
            queue_loads[table[key_group]] += counts[key_group];
        }
        fprintf(stderr, "[%d][LB_KG] Build result: version=%llu, final per-queue load:\n",
                st->thid, (unsigned long long)st->hash->version);
        for (size_t q = 0; q < queue_loads.size(); q++) {
            fprintf(stderr, "[%d][LB_KG]   queue[%zu]=%llu\n", st->thid, q, (unsigned long long)queue_loads[q]);
        }
    }
}

}  // namespace

const lb_ops_t LB_OPS_KG = { kg_select_queue, kg_should_emit, kg_is_ready, kg_report_summary };
