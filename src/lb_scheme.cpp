#include "lb_scheme.hh"
#include "kafka_ingestion.h"

namespace {

uint32_t none_select_queue(void *, int32_t hashcode) {
    return compute_flink_operator_index_for_keyhash(MAXPARALLELISM, PARALLELISM, hashcode);
}
bool none_should_emit(void *, int32_t) { return true; }
bool none_is_ready(void *) { return true; }
void none_report_summary(void *) {}

}  // namespace

const lb_ops_t LB_OPS_NONE = { none_select_queue, none_should_emit, none_is_ready, none_report_summary };
