#include "kafka_ingestion.h"

uint64_t ns_clock(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ((uint64_t)ts.tv_sec * 1000000000LLU) + ((uint64_t)ts.tv_nsec);
}

static int open_rdma_connection_once(int tid, const char *server, uint32_t port, struct rdma_cm_id **id, void *memory_to_register, size_t len_memory, struct ibv_mr **mr) {
    struct rdma_addrinfo hints, *res;
	struct ibv_qp_init_attr attr;
	int ret;

	memset(&hints, 0, sizeof hints);
	hints.ai_port_space = RDMA_PS_TCP;
	char sport[6];
	snprintf(sport, sizeof(sport), "%u", port);
	printf("[%d] Opening connection to %s:%s... \n", tid, server, sport);
	ret = rdma_getaddrinfo(server, sport, &hints, &res);
	if (ret) {
		printf("rdma_getaddrinfo: %s\n", gai_strerror(ret));
		return -1;
	}

	memset(&attr, 0, sizeof attr);
	attr.cap.max_send_wr = attr.cap.max_recv_wr = MAX_WR;
	attr.cap.max_send_sge = attr.cap.max_recv_sge = 1;
	attr.qp_context = *id;
	attr.sq_sig_all = 1;
	ret = rdma_create_ep(id, res, NULL, &attr);
	if (ret) {
		perror("rdma_create_ep");
		return -1;
	}

	*mr = rdma_reg_msgs(*id, memory_to_register, len_memory);
	if (!*mr) {
		perror("rdma_reg_msgs for send_msg");
		return -1;
	}

	ret = rdma_connect(*id, NULL);
	if (ret) {
		perror("rdma_connect");
		rdma_dereg_mr(*mr);
		rdma_destroy_ep(*id);
		rdma_freeaddrinfo(res);
		return -1;
	}

	rdma_freeaddrinfo(res);
	printf("[%d] Connection to %s:%s established!\n", tid, server, sport);
	return 0;
}

// Under fault tolerance the Flink listeners may come back after us (job restart): retry until a deadline.
int open_rdma_connection(int tid, const char *server, uint32_t port, struct rdma_cm_id **id, void *memory_to_register, size_t len_memory, struct ibv_mr **mr) {
	uint64_t deadline = ns_clock() + (uint64_t) FT_CONNECT_TIMEOUT_S * 1000000000ULL;
	while (open_rdma_connection_once(tid, server, port, id, memory_to_register, len_memory, mr)) {
		if (!CONTROL_PORT || ns_clock() > deadline) return -1;
		usleep(200 * 1000);
	}
	return 0;
}
