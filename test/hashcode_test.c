#include <cstdint>
#include <stdio.h>
#include <iostream>
#include <stdlib.h>
#include <string_view>
#include <array>

int32_t string_hashcode(std::string_view);
int32_t compute_flink_keygroup(int32_t, int32_t);

constexpr std::array<std::string_view, 26> fruits = {
        "Apple", "Banana", "Cherry", "Date", "Elderberry", "Fig", "Grape", "Honeydew",
        "Indian Plum", "Jackfruit", "Kiwi", "Lemon", "Mango", "Nectarine", "Orange",
        "Papaya", "Quince", "Raspberry", "Strawberry", "Tangerine", "Ugli Fruit",
        "Victoria Plum", "Watermelon", "Xigua", "Yellow Passionfruit", "Zucchini"
    };

int main(int argc, char *argv[]) {
    int parallelism = atoi(argv[1]);
    int maxParallelism = atoi(argv[2]);
    for (int i = 0; i < 26; i++) {
        int32_t hashcode = string_hashcode(fruits[i]);
        int32_t kg = compute_flink_keygroup(hashcode, maxParallelism);
        std::cout << "Hash of " << fruits[i] << " is 0x"
                  << std::hex << hashcode << std::dec << std::endl;
        std::cout << "KG of " << fruits[i] << " is " << kg * parallelism / maxParallelism << std::endl;
    }
}
