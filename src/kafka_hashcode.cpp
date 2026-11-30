#include "kafka_ingestion.h"
#include <cstdint>
#include <string_view>

// Java's String.hashCode()
int32_t string_hashcode(std::string_view str) {
    uint32_t h = 0;
    for (unsigned char c : str) {
        // h = 31 * h + val[i]
        h = (31 * h) + c;
    }
    return static_cast<int32_t>(h);
}


// Java's Long.hashCode(): (int)(value ^ (value >>> 32))
int32_t long_hashcode(int64_t val) {
    // we use unsigned integer to simulate Java >>> operator
    uint64_t uval = (uint64_t) val;
    return (int32_t) (uval ^ (uval >> 32));
}

// Murmur3 helpers, ported from Flink's MurmurHashUtils (flink-table-common)
static inline uint32_t rotl32(uint32_t x, int r) {
    return (x << r) | (x >> (32 - r));
}

static inline uint32_t murmur_mix_k1(uint32_t k1) {
    k1 *= 0xcc9e2d51;
    k1 = rotl32(k1, 15);
    return k1 * 0x1b873593;
}

static inline uint32_t murmur_mix_h1(uint32_t h1, uint32_t k1) {
    h1 ^= k1;
    h1 = rotl32(h1, 13);
    return h1 * 5 + 0xe6546b64;
}

static inline uint32_t murmur_fmix(uint32_t h1, uint32_t length) {
    h1 ^= length;
    h1 ^= h1 >> 16;
    h1 *= 0x85ebca6b;
    h1 ^= h1 >> 13;
    h1 *= 0xc2b2ae35;
    h1 ^= h1 >> 16;
    return h1;
}

// BinaryRowData.hashCode() of a 1-column BIGINT row: the key hash Flink SQL uses for a BIGINT key
int32_t rowdata_long_hashcode(int64_t val) {
    uint64_t uval = (uint64_t) val;
    const uint32_t words[4] = { 0, 0, (uint32_t) uval, (uint32_t) (uval >> 32) };
    uint32_t h1 = 42;
    for (int i = 0; i < 4; i++) {
        h1 = murmur_mix_h1(h1, murmur_mix_k1(words[i]));
    }
    return (int32_t) murmur_fmix(h1, sizeof(words));
}

static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "BinaryRowData layout below assumes little-endian");

static inline uint32_t load_u32(const void *p) {
    uint32_t w;
    memcpy(&w, p, sizeof(w));
    return w;
}

/**
 * BinaryRowData.hashCode() for a 2-column, non-null (BIGINT, VARCHAR) key row, e.g. q8's GROUP BY id, name.
 * Layout: 8-byte null bits (0) | id | name slot | [name bytes zero-padded to 8, only if len > 7].
 * Slot: len > 7 -> (24 << 32) | len; len <= 7 -> bytes inline, top byte = 0x80 | len (writeBytesToFixLenPart).
 */
int32_t rowdata_long_string_hashcode(int64_t val, std::string_view str) {
    const uint64_t uval = (uint64_t) val;
    const uint32_t len = (uint32_t) str.size();
    uint32_t h1 = 42;
    h1 = murmur_mix_h1(h1, murmur_mix_k1(0));
    h1 = murmur_mix_h1(h1, murmur_mix_k1(0));
    h1 = murmur_mix_h1(h1, murmur_mix_k1((uint32_t) uval));
    h1 = murmur_mix_h1(h1, murmur_mix_k1((uint32_t) (uval >> 32)));

    if (likely(len > 7)) {
        const uint32_t padded = (len + 7) & ~7u;
        h1 = murmur_mix_h1(h1, murmur_mix_k1(len));  // slot low word: size
        h1 = murmur_mix_h1(h1, murmur_mix_k1(24));   // slot high word: offset of the var-length part
        uint32_t i = 0;
        for (; i + 4 <= len; i += 4) {
            h1 = murmur_mix_h1(h1, murmur_mix_k1(load_u32(str.data() + i)));
        }
        if (i < padded) {
            uint8_t tail[8] = {0};  // remaining bytes + zero padding (zeroOutPaddingBytes)
            memcpy(tail, str.data() + i, len - i);
            for (uint32_t j = 0; i + j < padded; j += 4) {
                h1 = murmur_mix_h1(h1, murmur_mix_k1(load_u32(tail + j)));
            }
        }
        return (int32_t) murmur_fmix(h1, 24 + padded);
    }

    uint64_t slot = 0;
    memcpy(&slot, str.data(), len);
    slot |= (uint64_t) (0x80 | len) << 56;
    h1 = murmur_mix_h1(h1, murmur_mix_k1((uint32_t) slot));
    h1 = murmur_mix_h1(h1, murmur_mix_k1((uint32_t) (slot >> 32)));
    return (int32_t) murmur_fmix(h1, 24);
}
