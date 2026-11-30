CFLAGS += $(shell pkg-config --cflags rdkafka)
LDFLAGS += $(shell pkg-config --libs rdkafka)
LDFLAGS += -libverbs -lrdmacm
INCLUDES += -Isimdjson

CFLAGS += -O3 -DNDEBUG -g -march=native -std=c++17

PROTO_SRC_DIR := control-plane/proto
PROTO_CPP_OUT := src/parsing
PROTO_JAVA_OUT := flink-components/flink-connector-rdma/src/main/java
QUERY_PROTOS := $(wildcard $(PROTO_SRC_DIR)/q*.proto) $(PROTO_SRC_DIR)/legacy.proto
QUERY_PROTO_BASENAMES :=

ifeq ($(strip $(QUERY)),)
  CFLAGS += -DPARSER_IMPL_LEGACY
  QUERY_PROTO_BASENAMES += legacy
else ifeq ($(strip $(QUERY)),q1)
  CFLAGS += -DPARSER_IMPL_Q1
  QUERY_PROTO_BASENAMES += q1_bid
else ifeq ($(strip $(QUERY)),q2)
  CFLAGS += -DPARSER_IMPL_Q2
  QUERY_PROTO_BASENAMES += q2_bid
else ifeq ($(strip $(QUERY)),q3)
  CFLAGS += -DPARSER_IMPL_Q3
  CFLAGS += -DPARSER_TOPIC_$(TOPIC)
  QUERY_PROTO_BASENAMES += q3_auction q3_person
else ifeq ($(strip $(QUERY)),q5)
  CFLAGS += -DPARSER_IMPL_Q5
  QUERY_PROTO_BASENAMES += q5_bid
else ifeq ($(strip $(QUERY)),q8)
  CFLAGS += -DPARSER_IMPL_Q8
  CFLAGS += -DPARSER_TOPIC_$(TOPIC)
  QUERY_PROTO_BASENAMES += q8_auction q8_person
else ifeq ($(strip $(QUERY)),q11)
  CFLAGS += -DPARSER_IMPL_Q11
  QUERY_PROTO_BASENAMES += q11_bid
else
  $(error Please choose an available query)
endif

# Append the 8-byte Kafka timestamp after each event, for RDMALatencyJob (legacy parser only)
ifeq ($(LATENCY),1)
  CFLAGS += -DLATENCY
endif

QUERY_PROTO_OBJS := $(addprefix $(PROTO_CPP_OUT)/,$(addsuffix .pb.o,$(QUERY_PROTO_BASENAMES)))
KAFKA_OBJS := simdjson/simdjson.o src/kafka_ingestion.o src/kafka_callback.o src/kafka_thread.o src/kafka_utils.o src/kafka_control.o src/kafka_hashcode.o src/kafka_keygrouping.o src/lb_scheme.o src/dkg/space_saving.o src/dkg/dkg_builder.o src/kg_builder.o $(QUERY_PROTO_OBJS)

ifneq ($(strip $(QUERY_PROTO_BASENAMES)),)
PROTOBUF_CFLAGS ?= $(shell pkg-config --cflags protobuf 2>/dev/null)
PROTOBUF_LDFLAGS ?= $(shell pkg-config --libs protobuf 2>/dev/null)
CFLAGS += $(PROTOBUF_CFLAGS)
LDFLAGS += $(if $(PROTOBUF_LDFLAGS),$(PROTOBUF_LDFLAGS),-lprotobuf)
endif

kafka: $(KAFKA_OBJS)
	g++ $^ $(CFLAGS) $(LDFLAGS) $(INCLUDES) -o kafka_ingestion -Wl,-rpath=$(LD_LIBRARY_PATH)

benchmark: src/kafka_utils.o
	g++ -g src/kafka_utils.o src/benchmark_test.cpp $(CFLAGS) $(LDFLAGS) $(INCLUDES) -o benchmark_test

benchmark_original: src/kafka_utils.o
	g++ -g src/kafka_utils.o src/benchmark_original_test.cpp $(CFLAGS) $(LDFLAGS) $(INCLUDES) -o benchmark_original_test

%.o: %.cpp
	g++ $(CFLAGS) $(INCLUDES) -o $@ -c $<

%.o: %.cc
	g++ $(CFLAGS) $(INCLUDES) -o $@ -c $<

protobuf:
	@if [ -z "$(QUERY_PROTOS)" ]; then echo "No query protobuf files found in $(PROTO_SRC_DIR)."; exit 1; fi
	@command -v protoc >/dev/null 2>&1 || { echo "protoc not found in PATH."; exit 1; }
	@mkdir -p $(PROTO_CPP_OUT)
	@mkdir -p $(PROTO_JAVA_OUT)
	protoc -I $(PROTO_SRC_DIR) --cpp_out=$(PROTO_CPP_OUT) --java_out=$(PROTO_JAVA_OUT) $(QUERY_PROTOS)

check-protobuf:
	@if [ -z "$(QUERY_PROTOS)" ]; then echo "No query protobuf files found in $(PROTO_SRC_DIR)."; exit 1; fi
	@missing=0; stale=0; \
	for proto in $(QUERY_PROTOS); do \
		base=$$(basename "$$proto" .proto); \
		cc="$(PROTO_CPP_OUT)/$$base.pb.cc"; \
		hh="$(PROTO_CPP_OUT)/$$base.pb.h"; \
		if [ ! -f "$$cc" ] || [ ! -f "$$hh" ]; then \
			echo "Missing generated protobuf files for $$proto"; \
			missing=1; \
			continue; \
		fi; \
		if [ "$$proto" -nt "$$cc" ] || [ "$$proto" -nt "$$hh" ]; then \
			echo "Stale generated protobuf files for $$proto"; \
			stale=1; \
		fi; \
	done; \
	if [ $$missing -ne 0 ] || [ $$stale -ne 0 ]; then \
		echo "Run 'make protobuf' to generate/update protobuf outputs."; \
		exit 1; \
	fi; \
	echo "All query protobuf outputs are present and up-to-date."

copy_to_smartnic:
	rsync -a  --include "*/" \
    --include="*.c" \
    --include="*.cc" \
    --include="*.cpp" \
    --include="*.h" \
    --include="*.hh" \
    --include="*.hpp" \
    --include="CMakeLists.txt" \
    --include="*.sh" \
    --include="meson.build" \
    --include="Makefile" \
    --exclude="*" ./ mvanliefde@192.168.100.2:kafka-rdma

clean:
	rm -rf simdjson/*.o src/*.o kafka_ingestion

.PHONY: clean protobuf check-protobuf
