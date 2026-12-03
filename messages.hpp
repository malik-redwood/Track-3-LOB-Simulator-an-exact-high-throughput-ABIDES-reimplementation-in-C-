// messages.hpp — the 12 message types t3-s001 needs, plus the global id counters.
//
// message_id is a GLOBAL construction counter starting at 1, shared by every message type.
// order_id is a separate global counter starting at 0. simulate.py resets both per run:
//     Order._order_id_counter = 0
//     Message.__message_id_counter = 1
// Reproducing the construction ORDER is as important as the values, because message_id is the
// final tie-break in the kernel's delivery order.

#ifndef MESSAGES_HPP
#define MESSAGES_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace t3 {

enum class Side { Bid, Ask };

enum class MsgType {
    WakeupMsg,
    MarketHoursRequestMsg,
    MarketClosePriceRequestMsg,
    MarketHoursMsg,
    MarketClosePriceMsg,
    QuerySpreadMsg,
    QuerySpreadResponseMsg,
    LimitOrderMsg,
    CancelOrderMsg,
    OrderAcceptedMsg,
    OrderExecutedMsg,
    OrderCancelledMsg,
    MarketClosedMsg,
};

inline const char* msg_type_name(MsgType t) {
    switch (t) {
        case MsgType::WakeupMsg:                  return "AGENT_WAKEUP";
        case MsgType::MarketHoursRequestMsg:      return "MarketHoursRequestMsg";
        case MsgType::MarketClosePriceRequestMsg: return "MarketClosePriceRequestMsg";
        case MsgType::MarketHoursMsg:             return "MarketHoursMsg";
        case MsgType::MarketClosePriceMsg:        return "MarketClosePriceMsg";
        case MsgType::QuerySpreadMsg:             return "QuerySpreadMsg";
        case MsgType::QuerySpreadResponseMsg:     return "QuerySpreadResponseMsg";
        case MsgType::LimitOrderMsg:              return "LimitOrderMsg";
        case MsgType::CancelOrderMsg:             return "CancelOrderMsg";
        case MsgType::OrderAcceptedMsg:           return "OrderAcceptedMsg";
        case MsgType::OrderExecutedMsg:           return "OrderExecutedMsg";
        case MsgType::OrderCancelledMsg:          return "OrderCancelledMsg";
        case MsgType::MarketClosedMsg:            return "MarketClosedMsg";
    }
    return "?";
}

// ExchangeAgent splits inbound traffic three ways after market close: OrderMsg is refused,
// QueryMsg is explicitly allowed through, everything else is refused.
inline bool is_order_msg(MsgType t) {
    return t == MsgType::LimitOrderMsg || t == MsgType::CancelOrderMsg;
}
inline bool is_query_msg(MsgType t) { return t == MsgType::QuerySpreadMsg; }

// --------------------------------------------------------------------------- orders
struct Order {
    std::int64_t order_id = -1;
    int agent_id = 0;
    std::int64_t time_placed = 0;
    Side side = Side::Bid;
    std::int64_t quantity = 0;
    std::int64_t limit_price = 0;
    std::int64_t fill_price = 0;
    bool has_fill_price = false;
};

// Order._order_id_counter: global, post-increment, starts at 0, reset per run.
inline std::int64_t g_order_id_counter = 0;

inline std::int64_t next_order_id() { return g_order_id_counter++; }

// --------------------------------------------------------------------------- messages
struct Message {
    std::int64_t message_id = 0;
    MsgType type = MsgType::WakeupMsg;

    // The ledger records an order_id when the message carries an order; -1 means null.
    std::int64_t order_id = -1;

    Order order{};  // order-bearing messages

    // MarketHoursMsg
    std::int64_t mkt_open = 0;
    std::int64_t mkt_close = 0;

    // MarketClosePriceMsg
    std::int64_t close_price = 0;

    // QuerySpreadMsg / QuerySpreadResponseMsg
    int depth = 1;
    bool mkt_closed = false;
    std::int64_t bid = 0, bid_vol = 0, ask = 0, ask_vol = 0, last_trade = 0;

    // Kernel bookkeeping only (never read by agents or written to output): how many times this
    // object was passed to send_message, and the ledger row of its first send.
    int send_count = 0;
    std::int64_t first_ledger_row = -1;
};

// --------------------------------------------------------------------------- message storage
// v5: messages are recycled instead of allocated one by one.
//
// v4 used std::shared_ptr<Message> (one heap allocation per message plus ATOMIC reference
// counting, because the binary is linked with threads). The simulation itself runs on one
// thread, so v5 keeps the same "shared ownership" rules with a plain counter, and returns each
// finished message to a free list that the next make_message() reuses. Nothing about WHICH
// messages exist, their ids, contents or delivery order changes: only where their bytes live.
//
// A recycled slot is reset to a default-constructed Message before reuse, so no field can leak
// from one message to the next.
namespace msgpool {

struct Slot {
    Message msg;
    std::uint32_t refs = 0;
    Slot* next_free = nullptr;
};

struct Pool {
    static constexpr std::size_t kChunk = 4096;
    std::vector<std::unique_ptr<Slot[]>> chunks;
    Slot* free_list = nullptr;

    Slot* acquire() {
        if (free_list == nullptr) grow();
        Slot* s = free_list;
        free_list = s->next_free;
        s->msg = Message{};
        s->refs = 0;
        s->next_free = nullptr;
        return s;
    }
    void release(Slot* s) {
        s->next_free = free_list;
        free_list = s;
    }
    void grow() {
        chunks.emplace_back(new Slot[kChunk]);
        Slot* base = chunks.back().get();
        // Thread the new slots onto the free list in address order.
        for (std::size_t i = kChunk; i-- > 0;) {
            base[i].next_free = free_list;
            free_list = &base[i];
        }
    }
};

// One pool for the process. The simulation is single-threaded (output writing, which uses
// threads, starts after Kernel::run returns and never touches messages).
inline Pool& pool() {
    static Pool* p = new Pool();  // never destroyed: messages may outlive static destruction order
    return *p;
}

}  // namespace msgpool

// Shared, non-atomic, intrusive handle with the same semantics the code relied on from
// std::shared_ptr: copies share one object; the object is released when the last copy goes.
class MessagePtr {
public:
    MessagePtr() = default;
    MessagePtr(std::nullptr_t) {}
    MessagePtr(const MessagePtr& o) : s_(o.s_) { if (s_) ++s_->refs; }
    MessagePtr(MessagePtr&& o) noexcept : s_(o.s_) { o.s_ = nullptr; }
    MessagePtr& operator=(const MessagePtr& o) {
        if (o.s_) ++o.s_->refs;
        drop();
        s_ = o.s_;
        return *this;
    }
    MessagePtr& operator=(MessagePtr&& o) noexcept {
        if (this != &o) {
            drop();
            s_ = o.s_;
            o.s_ = nullptr;
        }
        return *this;
    }
    ~MessagePtr() { drop(); }

    Message* operator->() const { return &s_->msg; }
    Message& operator*() const { return s_->msg; }
    Message* get() const { return s_ ? &s_->msg : nullptr; }
    explicit operator bool() const { return s_ != nullptr; }

    // Hand this handle's reference over as a raw slot pointer (no count change), and take one
    // back. Used by the kernel's event queue, whose entries are plain data.
    msgpool::Slot* release_raw() {
        msgpool::Slot* s = s_;
        s_ = nullptr;
        return s;
    }
    static MessagePtr adopt_raw(msgpool::Slot* s) {
        MessagePtr p;
        p.s_ = s;
        return p;
    }

    static MessagePtr fresh() {
        MessagePtr p;
        p.s_ = msgpool::pool().acquire();
        p.s_->refs = 1;
        return p;
    }

private:
    void drop() {
        if (s_ && --s_->refs == 0) msgpool::pool().release(s_);
        s_ = nullptr;
    }
    msgpool::Slot* s_ = nullptr;
};

// Message.__message_id_counter: global ClassVar, starts at 1, incremented on CONSTRUCTION.
inline std::int64_t g_message_id_counter = 1;

inline void reset_abides_counters() {
    g_order_id_counter = 0;
    g_message_id_counter = 1;
}

inline MessagePtr make_message(MsgType t) {
    MessagePtr m = MessagePtr::fresh();
    m->message_id = g_message_id_counter++;
    m->type = t;
    return m;
}

// Order-bearing messages copy the order and expose its id to the ledger.
inline MessagePtr make_order_message(MsgType t, const Order& o) {
    MessagePtr m = make_message(t);
    m->order = o;
    m->order_id = o.order_id;
    return m;
}

}  // namespace t3

#endif  // MESSAGES_HPP
