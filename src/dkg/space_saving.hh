#ifndef DKG_SPACE_SAVING_HH
#define DKG_SPACE_SAVING_HH

#include <cstddef>
#include <cstdint>
#include <map>
#include <unordered_map>
#include <unordered_set>

namespace dkg {

class SpaceSaving {
public:
    SpaceSaving(double epsilon, double theta);

    void new_sample(int32_t identifier);

    bool contains(int32_t identifier) const;
    uint64_t estimate(int32_t identifier) const;
    uint64_t lower_bound(int32_t identifier) const;
    bool is_heavy_hitter(int32_t identifier) const;
    std::unordered_map<int32_t, uint64_t> get_heavy_hitters() const;

    uint64_t sample_count() const { return m_; }
    std::size_t capacity() const { return l_size_limit_; }
    std::size_t tracked_keys() const { return l_.size(); }

private:
    struct Elem {
        uint64_t count;
        uint64_t error;
    };

    void remove_from_count_bucket(uint64_t count, int32_t identifier);

    double epsilon_;
    double theta_;
    std::unordered_map<int32_t, Elem> l_;
    std::size_t l_size_limit_;
    std::map<uint64_t, std::unordered_set<int32_t>> min_sets_;
    uint64_t m_;
};

}  // namespace dkg

#endif  // DKG_SPACE_SAVING_HH
