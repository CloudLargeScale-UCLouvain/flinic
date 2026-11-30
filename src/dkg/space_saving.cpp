#include "space_saving.hh"

#include <cmath>
#include <stdexcept>

namespace dkg {

SpaceSaving::SpaceSaving(double epsilon, double theta)
    : epsilon_(epsilon),
      theta_(theta),
      l_(),
      l_size_limit_(0),
      min_sets_(),
      m_(0) {
    if (!(epsilon > 0.0) || !(theta > 0.0) || theta > 1.0 || epsilon > theta) {
        throw std::invalid_argument("SpaceSaving: expected 0 < epsilon <= theta <= 1");
    }

    l_size_limit_ = static_cast<std::size_t>(std::ceil(1.0 / epsilon_));
    if (l_size_limit_ == 0) {
        throw std::invalid_argument("SpaceSaving: invalid counter capacity");
    }

    // Explicit initialization sizing, mirroring Java's HashMap pre-sizing behavior.
    l_.reserve(static_cast<std::size_t>(std::ceil(1.0 + l_size_limit_ / 0.75)));
    min_sets_.clear();
}

void SpaceSaving::remove_from_count_bucket(uint64_t count, int32_t identifier) {
    auto it = min_sets_.find(count);
    if (it == min_sets_.end()) {
        return;
    }
    it->second.erase(identifier);
    if (it->second.empty()) {
        min_sets_.erase(it);
    }
}

void SpaceSaving::new_sample(int32_t identifier) {
    ++m_;

    auto existing = l_.find(identifier);
    if (existing != l_.end()) {
        const uint64_t old_count = existing->second.count;
        remove_from_count_bucket(old_count, identifier);
        ++existing->second.count;
        min_sets_[existing->second.count].insert(identifier);
        return;
    }

    if (l_.size() < l_size_limit_) {
        l_.insert({identifier, Elem{1, 0}});
        min_sets_[1].insert(identifier);
        return;
    }

    if (min_sets_.empty()) {
        throw std::runtime_error("SpaceSaving: empty count buckets while full");
    }

    auto victim_bucket = min_sets_.begin();
    auto victim_key_it = victim_bucket->second.begin();
    if (victim_key_it == victim_bucket->second.end()) {
        throw std::runtime_error("SpaceSaving: empty victim bucket");
    }

    const int32_t victim_key = *victim_key_it;
    const Elem victim_entry = l_.at(victim_key);
    l_.erase(victim_key);
    victim_bucket->second.erase(victim_key_it);
    if (victim_bucket->second.empty()) {
        min_sets_.erase(victim_bucket);
    }

    const uint64_t new_count = victim_entry.count + 1;
    l_.insert({identifier, Elem{new_count, victim_entry.count}});
    min_sets_[new_count].insert(identifier);
}

bool SpaceSaving::contains(int32_t identifier) const {
    return l_.find(identifier) != l_.end();
}

uint64_t SpaceSaving::estimate(int32_t identifier) const {
    auto it = l_.find(identifier);
    if (it == l_.end()) {
        return 0;
    }
    return it->second.count;
}

uint64_t SpaceSaving::lower_bound(int32_t identifier) const {
    auto it = l_.find(identifier);
    if (it == l_.end()) {
        return 0;
    }
    return it->second.count - it->second.error;
}

bool SpaceSaving::is_heavy_hitter(int32_t identifier) const {
    auto it = l_.find(identifier);
    if (it == l_.end()) {
        return false;
    }
    const uint64_t threshold = static_cast<uint64_t>(std::ceil(theta_ * static_cast<double>(m_)));
    return (it->second.count - it->second.error) >= threshold;
}

std::unordered_map<int32_t, uint64_t> SpaceSaving::get_heavy_hitters() const {
    std::unordered_map<int32_t, uint64_t> result;
    const uint64_t threshold = static_cast<uint64_t>(std::ceil(theta_ * static_cast<double>(m_)));
    for (const auto &entry : l_) {
        const uint64_t lb = entry.second.count - entry.second.error;
        if (lb >= threshold) {
            result.insert({entry.first, lb});
        }
    }
    return result;
}

}  // namespace dkg
