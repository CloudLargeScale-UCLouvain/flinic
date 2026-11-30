#include <cstdint>
#include <climits>
#include <stdio.h>
#include <stdlib.h>
#include <string>
#include <string_view>
#include <vector>

int32_t rowdata_long_hashcode(int64_t);
int32_t rowdata_long_string_hashcode(int64_t, std::string_view);
int32_t compute_flink_keygroup_for_keyhash(int32_t, int32_t);
int32_t compute_flink_operator_index_for_keygroup(int32_t, int32_t, int32_t);

// Must be the same keys, in the same order, as RowDataHashCodeTest.keys()
static std::vector<int64_t> keys() {
    std::vector<int64_t> keys;
    for (int i = 0; i < 1100; i++) {
        keys.push_back(i - 100);
    }
    const int64_t extremes[] = {
        INT64_MIN, INT64_MAX, INT32_MIN, INT32_MAX,
        1LL << 32, -(1LL << 32), (1LL << 32) + 1, 1000000007LL, 123456789012345LL
    };
    for (int64_t k : extremes) {
        keys.push_back(k);
    }
    return keys;
}

// Must be the same strings, in the same order, as RowDataHashCodeTest.names()
static std::vector<std::string> names() {
    const char *first[] = {"Peter", "Paul", "Luke", "John", "Saul", "Vicky", "Kate", "Julie", "Sarah", "Deiter", "Walter"};
    const char *last[] = {"Shultz", "Abrams", "Spencer", "White", "Bartels", "Walton", "Smith", "Jones", "Noris"};
    std::vector<std::string> names;
    for (const char *f : first) {
        for (const char *l : last) {
            names.push_back(std::string(f) + " " + l);
        }
    }
    const char *edge[] = {
        "", "a", "abcdef", "abcdefg", "abcdefgh", "abcdefghi",
        "abcdefghijklmno", "abcdefghijklmnop", "abcdefghijklmnopq",
        "Zo\xc3\xab", "\xc3\x85ngstr\xc3\xb6m \xc3\x9c"  // UTF-8 of the Java edge strings
    };
    for (const char *e : edge) {
        names.push_back(e);
    }
    return names;
}

static const int64_t string_key_ids[] = {0, 1, -1, 1000, INT64_MIN, 123456789012345LL};

int main(int argc, char *argv[]) {
    int parallelism = atoi(argv[1]);
    int maxParallelism = atoi(argv[2]);
    for (int64_t key : keys()) {
        int32_t hashcode = rowdata_long_hashcode(key);
        int32_t kg = compute_flink_keygroup_for_keyhash(hashcode, maxParallelism);
        int32_t op = compute_flink_operator_index_for_keygroup(maxParallelism, parallelism, kg);
        printf("Key %lld rowhash 0x%x kg %d op %d\n", (long long) key, (uint32_t) hashcode, kg, op);
    }
    std::vector<std::string> ns = names();
    for (int64_t id : string_key_ids) {
        for (size_t i = 0; i < ns.size(); i++) {
            int32_t hashcode = rowdata_long_string_hashcode(id, ns[i]);
            int32_t kg = compute_flink_keygroup_for_keyhash(hashcode, maxParallelism);
            int32_t op = compute_flink_operator_index_for_keygroup(maxParallelism, parallelism, kg);
            printf("Key2 %lld name#%zu rowhash 0x%x kg %d op %d\n", (long long) id, i, (uint32_t) hashcode, kg, op);
        }
    }
}
