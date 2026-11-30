#include "kafka_ingestion.h"

// C port of Flink's KeyGroupRangeAssignment (flink-runtime), bit-exact with the Java code

// Java's Integer.rotateLeft
static inline uint32_t rotateLeft(uint32_t i, int distance) {
    // Java implicitly masks shift distances to 5 bits (0-31) for 32-bit ints
    uint32_t shift = distance & 31;
    if (shift == 0) return i;
    return (i << shift) | (i >> (32 - shift));
}

// Flink's MathUtils.bitMix (Murmur3 32-bit finalizer)
static inline uint32_t bitMix(uint32_t in) {
    // Using uint32_t ensures '>>' behaves exactly like Java's '>>>'
    in ^= in >> 16;
    in *= 0x85ebca6b;
    in ^= in >> 13;
    in *= 0xc2b2ae35;
    in ^= in >> 16;
    return in;
}

// Flink's MathUtils.murmurHash
inline int32_t murmurHash(int32_t code) {
    // Cast to unsigned to avoid Undefined Behavior during overflow arithmetic
    uint32_t ucode = (uint32_t)code;

    ucode *= 0xcc9e2d51;
    ucode = rotateLeft(ucode, 15);
    ucode *= 0x1b873593;

    ucode = rotateLeft(ucode, 13);
    ucode = ucode * 5 + 0xe6546b64;

    ucode ^= 4;
    ucode = bitMix(ucode);

    // Cast back to signed 32-bit int for the final logic checks
    int32_t final_code = (int32_t)ucode;

    if (final_code >= 0) {
        return final_code;
    } else if (final_code != INT32_MIN) {
        return -final_code;
    } else {
        return 0;
    }
}


// KeyGroupRangeAssignment.computeKeyGroupForKeyHash
int32_t compute_flink_keygroup_for_keyhash(int32_t keyHash, int32_t maxParallelism) {
    return murmurHash(keyHash) % maxParallelism;
}

// KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup
int32_t compute_flink_operator_index_for_keygroup(int32_t maxParallelism, int32_t parallelism, int32_t keyGroupId) {
    return keyGroupId * parallelism / maxParallelism;
}

// Operator index for a key hash
int32_t compute_flink_operator_index_for_keyhash(int32_t maxParallelism, int32_t parallelism, int32_t keyHash) {
    return compute_flink_keygroup_for_keyhash(keyHash, maxParallelism) * parallelism / maxParallelism;
}
