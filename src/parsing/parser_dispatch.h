#ifndef PARSER_DISPATCH_H
#define PARSER_DISPATCH_H

#include "legacy.pb.h"
#ifndef PARSER_IMPL_LEGACY
#if defined(PARSER_IMPL_Q1)
#include "q1_bid.pb.h"
#endif
#if defined(PARSER_IMPL_Q2)
#include "q2_bid.pb.h"
#endif
#if defined(PARSER_IMPL_Q3)
#include "q3_auction.pb.h"
#include "q3_person.pb.h"
#endif
#if defined(PARSER_IMPL_Q5)
#include "q5_bid.pb.h"
#endif
#if defined(PARSER_IMPL_Q8)
#include "q8_auction.pb.h"
#include "q8_person.pb.h"
#endif
#if defined(PARSER_IMPL_Q11)
#include "q11_bid.pb.h"
#endif
#endif
#include <cstring>
#include "../kafka_ingestion.h"

inline uint8_t* write_u32_native(uint8_t *dst, uint32_t value) {
    std::memcpy(dst, &value, MESSAGE_LENGTH_BYTES);
    return dst + MESSAGE_LENGTH_BYTES;
}

inline uint32_t select_queue_for_hashcode(cb_args_t *cba, int32_t hashcode) {
    return cba->lb_ops->select_queue(cba->lb_state, hashcode);
}

inline bool lb_should_emit(cb_args_t *cba, int32_t hashcode) {
    return cba->lb_ops->should_emit(cba->lb_state, hashcode);
}

// Stateless queries (FORWARD to sink): each thread feeds its own subtask, like vanilla's partition->subtask.
inline uint32_t local_queue_id(cb_args_t *cba) {
    return cba->thid % PARALLELISM;
}

#ifdef PARSER_IMPL_LEGACY

inline uint32_t select_queue_for_string_key(cb_args_t *cba, std::string_view key) {
    return select_queue_for_hashcode(cba, string_hashcode(key));
}

inline void parse_event_legacy(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    /* We parse in the order of appearance of the fields since it is faster */
    std::string_view fruit = from["fruit"].get_string();
    int32_t fruit_hash = string_hashcode(fruit);
    int32_t quantity = from["quantity"].get_int64();
    std::string_view warehouse = from["location"].get_string();

    #ifndef NO_SELECTION
    if (warehouse != "Warehouse A")
        return;
    #endif

    if (unlikely(!lb_should_emit(cba, fruit_hash))) {
        return;
    }

    #ifdef NO_SHUFFLE
    uint32_t queue_id = cba->thid;
    #else
    uint32_t queue_id = select_queue_for_hashcode(cba, fruit_hash);
    #endif
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    #ifdef NO_PROJECTION
    // we parse the rest of the event
    FruitQuantity event;
    std::string_view supplier = from["supplier"].get_string();
    std::string_view batch_id = from["batchId"].get_string();
    std::string_view timestamp = from["timestamp"].get_string();
    std::string_view unit = from["unit"].get_string();
    double weight = from["weight"].get_double();
    std::string_view quality_grade = from["qualityGrade"].get_string();
    std::string_view packaging = from["packaging"].get_string();
    event.set_fruit(fruit);
    event.set_quantity(quantity);
    event.set_location(warehouse);
    event.set_supplier(supplier);
    event.set_batch_id(batch_id);
    event.set_timestamp(timestamp);
    event.set_unit(unit);
    event.set_weight(weight);
    event.set_quality_grade(quality_grade);
    event.set_packaging(packaging);
    #else
    FruitQuantityReduced event;
    event.set_fruit(fruit);
    event.set_quantity(quantity);
    #endif

    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size + LATENCY_TS_BYTES > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);
    pos = event.SerializeWithCachedSizesToArray(pos);

#ifdef LATENCY
    // [len][protobuf][8-byte ts]: the timestamp is outside the length prefix, read by RDMALatencyJob
    uint64_t ts = (uint64_t) cba->current_kafka_ts;
    std::memcpy(pos, &ts, sizeof(uint64_t));
    pos += sizeof(uint64_t);
#endif

    rdma->current_pos = pos;
    rdma->events_index++;
}

#else

// Flink SQL keys state by a 1-column BinaryRowData, so keys are hashed as that row (not Long.hashCode)
inline uint32_t select_queue_for_long_key(cb_args_t *cba, int64_t key) {
    return select_queue_for_hashcode(cba, rowdata_long_hashcode(key));
}

#if defined(PARSER_IMPL_Q1)
inline void parse_event_q1(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    int64_t auction = from["auction"];
    int64_t bidder = from["bidder"];
    int64_t price = from["price"];
    std::string_view date_time = from["dateTime"].get_string();
    std::string_view extra = from["extra"].get_string();

    /* Partition: none, stateless */
    rdma_state_t *rdma = &cba->rdma_states[local_queue_id(cba)];

    /* Projection */
    Q1BidEvent event;
    event.set_auction(auction);
    event.set_bidder(bidder);
    event.set_price(price);
    event.set_datetime(date_time);
    event.set_extra(extra);

    // first we write the message length
    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);

    // then we write the message
    pos = event.SerializeWithCachedSizesToArray(pos);

    rdma->current_pos = pos;
    rdma->events_index++;
}
#endif

#if defined(PARSER_IMPL_Q2)
inline void parse_event_q2(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    /* Selection */
    int64_t auction;
    auction = from["auction"];
    if (auction !=1007 && auction !=1020 && auction !=2001 && auction !=2019 && auction !=2087)
        return;

    /* Partition: none, stateless */
    rdma_state_t *rdma = &cba->rdma_states[local_queue_id(cba)];

    /* Projection */
    Q2BidEvent event;
    event.set_auction(auction);
    event.set_price(from["price"]);

    // first we write the message length
    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);

    // then we write the message
    pos = event.SerializeWithCachedSizesToArray(pos);

    rdma->current_pos = pos;
    rdma->events_index++;
}
#endif

#if defined(PARSER_IMPL_Q3)
inline void parse_event_q3_auction(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    int64_t id, seller, category;
    id = from["id"];
    seller = from["seller"];
    category = from["category"];

    /* Selection */
    if (category != 10)
        return;

    /* Partition */
    int32_t seller_hash = rowdata_long_hashcode(seller);
    if (unlikely(!lb_should_emit(cba, seller_hash))) {
        return;
    }
    uint32_t queue_id = select_queue_for_hashcode(cba, seller_hash);
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    /* Projection */
    Q3AuctionEvent event;
    event.set_id(id);
    event.set_seller(seller);

    // first we write the message length
    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);

    // then we write the message
    pos = event.SerializeWithCachedSizesToArray(pos);

    rdma->current_pos = pos;
    rdma->events_index++;
}

inline void parse_event_q3_person(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    int64_t id;
    std::string_view name;
    std::string_view city;
    std::string_view state;
    id = from["id"];
    name = from["name"];
    city = from["city"];
    state = from["state"];

    /* Selection */
    if (state != "CA" && state != "ID" && state != "OR")
        return;

    /* Partition */
    int32_t id_hash = rowdata_long_hashcode(id);
    if (unlikely(!lb_should_emit(cba, id_hash))) {
        return;
    }
    uint32_t queue_id = select_queue_for_hashcode(cba, id_hash);
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    /* Projection */
    Q3PersonEvent event;
    event.set_id(id);
    event.set_name(name);
    event.set_city(city);
    event.set_state(state);

    // first we write the message length
    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);

    // then we write the message
    pos = event.SerializeWithCachedSizesToArray(pos);

    rdma->current_pos = pos;
    rdma->events_index++;
}
#endif

#if defined(PARSER_IMPL_Q5)
inline void parse_event_q5(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    int64_t auction = from["auction"];
    int32_t auction_hash = rowdata_long_hashcode(auction);
    if (unlikely(!lb_should_emit(cba, auction_hash))) {
        return;
    }
    std::string_view date_time = from["dateTime"].get_string();

    /* Partition */
    uint32_t queue_id = select_queue_for_hashcode(cba, auction_hash);
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    /* Projection */
    Q5BidEvent event;
    event.set_auction(auction);
    event.set_datetime(date_time);

    // first we write the message length
    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);

    // then we write the message
    pos = event.SerializeWithCachedSizesToArray(pos);

    rdma->current_pos = pos;
    rdma->events_index++;
}
#endif

#if defined(PARSER_IMPL_Q8)
inline void parse_event_q8(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
#if defined(PARSER_TOPIC_AUCTION)
    std::string_view date_time = from["dateTime"].get_string();
    int64_t seller = from["seller"];
    int32_t seller_hash = rowdata_long_hashcode(seller);
    if (unlikely(!lb_should_emit(cba, seller_hash))) {
        return;
    }

    /* Partition */
    uint32_t queue_id = select_queue_for_hashcode(cba, seller_hash);
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    /* Projection */
    Q8AuctionEvent event;
    event.set_seller(seller);
    event.set_datetime(date_time);

    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);
    pos = event.SerializeWithCachedSizesToArray(pos);
    rdma->current_pos = pos;
    rdma->events_index++;
#elif defined(PARSER_TOPIC_PERSON)
    int64_t id = from["id"];
    std::string_view name = from["name"].get_string();
    int32_t key_hash = rowdata_long_string_hashcode(id, name);
    if (unlikely(!lb_should_emit(cba, key_hash))) {
        return;
    }
    std::string_view date_time = from["dateTime"].get_string();

    /* Partition */
    uint32_t queue_id = select_queue_for_hashcode(cba, key_hash);
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    /* Projection */
    Q8PersonEvent event;
    event.set_id(id);
    event.set_name(name);
    event.set_datetime(date_time);

    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);
    pos = event.SerializeWithCachedSizesToArray(pos);
    rdma->current_pos = pos;
    rdma->events_index++;
#else
#error "No parser topic selected. Set TOPIC to AUCTION or PERSON."
#endif
}
#endif

#if defined(PARSER_IMPL_Q11)
inline void parse_event_q11(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
    // Extract fields
    int64_t bidder = from["bidder"];
    int32_t bidder_hash = rowdata_long_hashcode(bidder);
    if (unlikely(!lb_should_emit(cba, bidder_hash))) {
        return;
    }
    std::string_view dateTime = from["dateTime"].get_string();

    /* Partition */
    uint32_t queue_id = select_queue_for_hashcode(cba, bidder_hash);
    rdma_state_t *rdma = &cba->rdma_states[queue_id];

    /* Projection */
    Q11BidEvent event;
    event.set_bidder(bidder);
    event.set_datetime(dateTime);

    // first we write the message length
    uint32_t msg_size = event.ByteSizeLong();
    size_t max_bytes = EVENT_COUNT_HEADER_BYTES + (size_t)(MESSAGE_LENGTH_BYTES + RDMA_OBJECT_SIZE) * (cba->json_batch_size + cba->rdma_batch_size);
    if ((size_t)(rdma->current_pos - rdma->memory) + (size_t)MESSAGE_LENGTH_BYTES + (size_t)msg_size > max_bytes) {
        if (unlikely(rdma->events_index == 0)) {
            // Too big even for an empty buffer
            fprintf(stderr, "[%d] Queue %d: event (%u bytes) exceeds buffer capacity (cap=%zu) -- raise -R, -B, or -c\n",
                    cba->thid, rdma->global_queue_id, msg_size, max_bytes);
            exit(1);
        }
        flush_rdma_queue(cba, rdma);
    }
    uint8_t *pos = write_u32_native(rdma->current_pos, msg_size);

    // then we write the message
    pos = event.SerializeWithCachedSizesToArray(pos);

    rdma->current_pos = pos;
    rdma->events_index++;
}
#endif

#endif

inline void parse_and_project_event(cb_args_t *cba, simdjson_result<ondemand::document_reference> &from) {
#if defined(PARSER_IMPL_LEGACY)
    parse_event_legacy(cba, from);
#elif defined(PARSER_IMPL_Q1)
    parse_event_q1(cba, from);
#elif defined(PARSER_IMPL_Q2)
    parse_event_q2(cba, from);
#elif defined(PARSER_IMPL_Q3)
    #if defined(PARSER_TOPIC_AUCTION)
        parse_event_q3_auction(cba, from);
    #elif defined(PARSER_TOPIC_PERSON)
        parse_event_q3_person(cba, from);
    #else
        #error "No parser topic selected. Set TOPIC to AUCTION or PERSON."
    #endif
#elif defined(PARSER_IMPL_Q5)
    parse_event_q5(cba, from);
#elif defined(PARSER_IMPL_Q8)
    parse_event_q8(cba, from);
#elif defined(PARSER_IMPL_Q11)
    parse_event_q11(cba, from);
#else
#error "No parser implementation selected. Set QUERY to q1/q2/q3/q5/q8/q11 or leave empty for legacy."
#endif
}

#endif
