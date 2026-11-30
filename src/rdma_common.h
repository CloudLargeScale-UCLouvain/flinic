#pragma once

// Fixed-size layouts of the legacy sensor and fruit events (Java POJOs in flink-components)
struct __attribute__((packed)) sensor_message {
    double temperature, pressure, vibration;
};

typedef struct __attribute__((packed)) sensor_event {
    /* UUID, without \0. Could be parsed later */
    char message_id[36];
    int sensor_id;
    struct sensor_message message;

    /* ISO 8601, without \0. Could be parsed later */
    char timestamp[30];
} sensor_event_t;

typedef struct __attribute__((packed)) fruit_quantity_reduced {
    int fruit_len;
    char fruit[20];
    int quantity;
} fruit_quantity_reduced_t;
