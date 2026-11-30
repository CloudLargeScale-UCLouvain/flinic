#include "kafka_control.hh"
#include "kafka_ingestion.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <string>

int CONTROL_PORT = 0;
std::atomic<uint64_t> REQUESTED_CKPT{0};
int64_t *START_OFFSETS = nullptr;

static int control_fd = -1;
static std::atomic<bool> bye_sent{false};

// Reads one '\n'-terminated line; returns false on EOF/error.
static bool read_line(std::string &line) {
    line.clear();
    char c;
    while (true) {
        ssize_t n = read(control_fd, &c, 1);
        if (n <= 0) return false;
        if (c == '\n') return true;
        line.push_back(c);
    }
}

static void write_line(const std::string &line) {
    std::string msg = line + "\n";
    if (write(control_fd, msg.data(), msg.size()) != (ssize_t) msg.size()) {
        perror("[CTRL] write");
    }
}

static void *control_reader(void *) {
    std::string line;
    while (read_line(line)) {
        uint64_t id;
        if (sscanf(line.c_str(), "CKPT %lu", &id) == 1) {
            REQUESTED_CKPT.store(id, std::memory_order_release);
            fprintf(stderr, "[CTRL] checkpoint %lu requested\n", id);
        } else {
            fprintf(stderr, "[CTRL] ignoring unknown message: %s\n", line.c_str());
        }
    }
    if (bye_sent.load()) return NULL;
    fprintf(stderr, "[CTRL] control channel lost, exiting with %d for restart\n", FT_EXIT_CODE);
    _exit(FT_EXIT_CODE);
}

void control_start(const char *server, int nparts) {
    START_OFFSETS = (int64_t *) malloc(sizeof(int64_t) * nparts);
    for (int p = 0; p < nparts; p++) START_OFFSETS[p] = RD_KAFKA_OFFSET_BEGINNING;

    struct sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(CONTROL_PORT);
    inet_pton(AF_INET, server, &addr.sin_addr);

    uint64_t deadline = ns_clock() + (uint64_t) FT_CONNECT_TIMEOUT_S * 1000000000ULL;
    while (true) {
        control_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (connect(control_fd, (struct sockaddr *) &addr, sizeof(addr)) == 0) break;
        close(control_fd);
        if (ns_clock() > deadline) {
            fprintf(stderr, "[CTRL] could not reach enumerator at %s:%d\n", server, CONTROL_PORT);
            exit(1);
        }
        usleep(200 * 1000);
    }
    int one = 1;
    setsockopt(control_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    printf("[CTRL] connected to enumerator at %s:%d\n", server, CONTROL_PORT);
    write_line("HELLO " + std::to_string(nparts));

    std::string line;
    if (!read_line(line) || line.rfind("START", 0) != 0) {
        fprintf(stderr, "[CTRL] expected START, got EOF or '%s'\n", line.c_str());
        _exit(FT_EXIT_CODE);
    }
    // "START <k> <p>:<off> ..." -- partitions absent from the checkpoint start at BEGINNING.
    const char *s = line.c_str() + 5;
    int k = 0, used = 0;
    sscanf(s, "%d%n", &k, &used);
    s += used;
    for (int i = 0; i < k; i++) {
        int p;
        long long off;
        if (sscanf(s, " %d:%lld%n", &p, &off, &used) != 2) break;
        s += used;
        if (p >= 0 && p < nparts) START_OFFSETS[p] = off;
    }
    for (int p = 0; p < nparts; p++) {
        printf("[CTRL] partition %d starts at offset %lld\n", p, (long long) START_OFFSETS[p]);
    }

    pthread_t reader;
    pthread_create(&reader, NULL, control_reader, NULL);
    pthread_detach(reader);
}

void control_bye() {
    if (!CONTROL_PORT || bye_sent.exchange(true)) return;
    write_line("BYE");
}
