#ifndef LB_SCHEME_HH
#define LB_SCHEME_HH

#include <cstdint>

// Load-balancing scheme, chosen once per thread at startup
typedef struct lb_ops_s {
    uint32_t (*select_queue)(void *state, int32_t hashcode);
    bool     (*should_emit)(void *state, int32_t hashcode);   // parse-time gate (e.g. learning phase)
    bool     (*is_ready)(void *state);                        // routing table ready? (stats-gating, flush-skip)
    void     (*report_summary)(void *state);                  // end-of-learning/shutdown logging; self-deduping
} lb_ops_t;

extern const lb_ops_t LB_OPS_NONE;
extern const lb_ops_t LB_OPS_DKG;
extern const lb_ops_t LB_OPS_KG;

#endif // LB_SCHEME_HH
