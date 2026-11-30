#ifndef KAFKA_CONTROL_HH
#define KAFKA_CONTROL_HH

#include <atomic>
#include <cstdint>

// Fault-tolerance control channel to the RDMA source enumerator (-C <port>), line protocol:
// HELLO <nparts> / START <k> <p>:<off>... / CKPT <id> / BYE; losing it exits with FT_EXIT_CODE

#define FT_EXIT_CODE 3
// Marker header word, never a valid event count
#define MARKER_MAGIC 0xFFFFFFFFu
#define FT_CONNECT_TIMEOUT_S 300

extern int CONTROL_PORT;                      // 0 = fault tolerance off
extern std::atomic<uint64_t> REQUESTED_CKPT;  // latest checkpoint id asked by the enumerator
extern int64_t *START_OFFSETS;                // per partition, RD_KAFKA_OFFSET_BEGINNING if unknown

static inline int ft_fail_code() { return CONTROL_PORT ? FT_EXIT_CODE : 1; }

// Blocking: connect (with retries), HELLO, wait for START, then spawn the CKPT reader thread.
void control_start(const char *server, int nparts);
// Idempotent: announce a clean end so the enumerator does not fail the job.
void control_bye();

#endif // KAFKA_CONTROL_HH
