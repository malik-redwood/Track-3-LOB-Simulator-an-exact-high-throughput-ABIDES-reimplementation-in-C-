// kernel.hpp — the ABIDES discrete-event kernel, reproduced exactly.
//
// Mirrors abides-core/abides_core/kernel.py at pinned commit f9cbe51 with
// kernel_message_ledger.patch applied.
//
// THE FOUR THINGS THAT DECIDE THE TRACE
//
// 1. TOTAL ORDER. Python pushes `(deliver_at, (sender_id, recipient_id, message))` onto a
//    queue.PriorityQueue, and tuple comparison falls through left to right, with Message.__lt__
//    comparing message_id. So the order is
//        (deliver_at, sender_id, recipient_id, message_id)
//    Verified against the t3-s001 ledger: four wakeups delivered at the same instant carrying
//    ids 17, 22, 19, 21 arrive in src_id order 1,2,3,4 — so sender_id really does outrank
//    message_id.
//
// 2. message_id IS A GLOBAL CONSTRUCTION COUNTER starting at 1, shared by every Message
//    subclass, incremented when the object is CONSTRUCTED (not sent). simulate.py resets it to 1
//    per run. Every object that is built must therefore be built in the same order, including
//    ones that are never sent, and a broadcast must reuse one object across recipients.
//
// 3. REQUEUE WHEN THE AGENT IS IN THE FUTURE. If agent_current_times[recipient] > current_time
//    the SAME message object is pushed back at the agent's availability time and the ledger is
//    NOT written. Only the final delivery is recorded, so requeues are invisible in the ledger
//    but do reorder everything.
//
// 4. COMPUTATION-DELAY ASYMMETRY. On the wakeup branch the agent clock advances AFTER
//    wakeup() returns; on the message branch it advances BEFORE receive_message(), and once per
//    sub-message of a batch. send_message is unaffected because it reads kernel current_time,
//    not the agent clock.

#ifndef KERNEL_HPP
#define KERNEL_HPP

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "messages.hpp"
#include "numpy_legacy_rng.hpp"

namespace t3 {

class Agent;

// --------------------------------------------------------------------------- latency
// config.py ScenarioLatencyModel. Returns 0 and draws NOTHING when sender == recipient.
class LatencyModel {
public:
    enum class Kind { Deterministic, Uniform, LogNormal, Pareto };

    LatencyModel() = default;
    LatencyModel(Kind kind, double mean_ns, double sigma, double min_ns, double max_ns,
                 double alpha, std::uint32_t seed)
        : kind_(kind), mean_ns_(mean_ns), sigma_(sigma), min_ns_(min_ns), max_ns_(max_ns),
          alpha_(alpha), rs_(seed) {
        mu_ = mean_ns_ > 0.0 ? std::log(mean_ns_) : 0.0;
    }

    std::int64_t get_latency(int sender_id, int recipient_id) {
        if (sender_id == recipient_id) return 0;  // no draw
        double v;
        switch (kind_) {
            case Kind::LogNormal: v = rs_.lognormal(mu_, sigma_); break;
            case Kind::Uniform:   v = rs_.uniform(min_ns_, max_ns_); break;
            case Kind::Pareto:    v = (min_ns_ > 0.0 ? min_ns_ : 1.0) * (1.0 + rs_.pareto(alpha_));
                                  break;
            default:              v = mean_ns_; break;
        }
        return nprng::py_round_to_i64(nprng::clip(v, min_ns_, max_ns_));
    }

private:
    Kind kind_ = Kind::Deterministic;
    double mean_ns_ = 0.0, sigma_ = 0.0, min_ns_ = 0.0, max_ns_ = 1e12, alpha_ = 1.5, mu_ = 0.0;
    nprng::LegacyRandomState rs_;
};

// --------------------------------------------------------------------------- ledger
struct LedgerRow {
    std::int64_t seq = -1;          // delivery order, joined on afterwards
    std::int64_t message_id = 0;
    int src_id = 0;
    int dst_id = 0;
    bool has_send = false;        // wakeups carry no send time
    std::int64_t t_send_ns = 0;
    std::int64_t t_recv_ns = 0;
    std::int64_t latency_ns = 0;
    MsgType msg_type = MsgType::WakeupMsg;
    std::int64_t order_id = -1;   // -1 == null
    std::int64_t causal_parent = -1;
};

// --------------------------------------------------------------------------- queue entry
// v6: plain data (no smart pointer inside), so the heap moves entries as raw bytes. The entry
// owns one reference to its message, taken over from the MessagePtr passed in and handed back
// to a MessagePtr when the entry is delivered (Kernel::run) or discarded (~EventQueue).
// The delivery order is the same total order as always:
//     (deliver_at, sender_id, recipient_id, message_id)
// with sender and recipient packed into one word (both are non-negative agent ids, so comparing
// the packed word compares sender first, then recipient -- exactly as before).
struct QueueEntry {
    std::int64_t t;              // deliver_at
    std::uint64_t sr;            // sender_id << 32 | recipient_id (both non-negative ints)
    std::int64_t id;             // message_id
    msgpool::Slot* slot = nullptr;  // owns ONE reference to the message
    std::int64_t ledger_row = -1;
    QueueEntry() = default;
    QueueEntry(std::int64_t deliver, int s, int r, std::int64_t mid, MessagePtr m, std::int64_t row)
        : t(deliver), sr((static_cast<std::uint64_t>(static_cast<std::uint32_t>(s)) << 32) | static_cast<std::uint32_t>(r)),
          id(mid), slot(m.release_raw()), ledger_row(row) {}
    std::int64_t deliver_at() const { return t; }
    int sender_id() const { return static_cast<int>(sr >> 32); }
    int recipient_id() const { return static_cast<int>(sr & 0xffffffffu); }
    void set_deliver_at(std::int64_t v) { t = v; }
    bool before(const QueueEntry& o) const {
        if (t != o.t) return t < o.t;
        if (sr != o.sr) return sr < o.sr;
        return id < o.id;
    }
};

// --------------------------------------------------------------------------- event queue
// v6: a 4-ary min-heap in place of the binary heap (std::priority_queue / std::push_heap).
//
// Why the delivery order cannot change: the queue only has to hand out entries in the
// kernel's order (deliver_at, sender_id, recipient_id, message_id). Two entries can only be
// EQUAL in that order if one message object were sent twice to the same recipient for the same
// instant, which this code never does (every send builds a fresh message, except the closing-
// price broadcast, which goes to distinct subscribers). With no equal entries, ANY correct
// priority queue returns exactly the same sequence; how the heap is laid out internally is
// irrelevant. (Even if two equal entries ever appeared, they would be the same message for the
// same agent at the same time, so the agent sees the same thing either way, and the ledger
// output for a repeated key is decided by delivered_ledger_sorted_original, which gives both
// rows the same seq -- so the files would still not change.)
//
// Why faster: a 4-ary heap is half as deep as a binary one (queues here hold up to a few hundred
// entries), entries are moved through a "hole" instead of swapped, and requeue_top() re-files
// the top entry with ONE sift instead of a pop followed by a push.
class EventQueue {
public:
    EventQueue() = default;
    EventQueue(const EventQueue&) = delete;
    EventQueue& operator=(const EventQueue&) = delete;
    ~EventQueue() {
        for (QueueEntry& e : h_) MessagePtr::adopt_raw(e.slot);  // release the references
    }
    bool empty() const { return h_.empty(); }
    std::size_t size() const { return h_.size(); }
    QueueEntry& top() { return h_.front(); }

    void push(QueueEntry&& e) {
        h_.push_back(std::move(e));
        sift_up(h_.size() - 1);
    }

    QueueEntry pop() {
        QueueEntry out = std::move(h_.front());
        if (h_.size() > 1) {
            QueueEntry last = std::move(h_.back());
            h_.pop_back();
            sift_down(0, std::move(last));
        } else {
            h_.pop_back();
        }
        return out;
    }

    // The top entry is redelivered later (the recipient is busy): same entry, new time.
    // Equivalent to pop() followed by push() of the same entry with deliver_at = t.
    void requeue_top(std::int64_t t) {
        QueueEntry e = std::move(h_.front());
        e.set_deliver_at(t);
        sift_down(0, std::move(e));
    }

private:
    static constexpr std::size_t kArity = 4;
    std::vector<QueueEntry> h_;

    void sift_up(std::size_t i) {
        if (i == 0) return;
        QueueEntry e = std::move(h_[i]);
        while (i > 0) {
            const std::size_t parent = (i - 1) / kArity;
            if (!e.before(h_[parent])) break;
            h_[i] = std::move(h_[parent]);
            i = parent;
        }
        h_[i] = std::move(e);
    }

    // Places e into the hole at index i (whose old content has been moved out).
    void sift_down(std::size_t i, QueueEntry&& e) {
        const std::size_t n = h_.size();
        while (true) {
            const std::size_t first = i * kArity + 1;
            if (first >= n) break;
            const std::size_t last = first + kArity < n ? first + kArity : n;
            std::size_t best = first;
            for (std::size_t c = first + 1; c < last; ++c) {
                if (h_[c].before(h_[best])) best = c;
            }
            if (!h_[best].before(e)) break;
            h_[i] = std::move(h_[best]);
            i = best;
        }
        h_[i] = std::move(e);
    }
};

// --------------------------------------------------------------------------- kernel
class Kernel {
public:
    Kernel(std::int64_t start_time, std::int64_t stop_time, int default_computation_delay)
        : start_time_(start_time), stop_time_(stop_time), current_time_(start_time),
          default_computation_delay_(default_computation_delay) {}

    void set_latency_model(LatencyModel model) { latency_ = std::move(model); }

    // Agents are owned by the caller and registered in construction order; index == agent id.
    void add_agent(Agent* a) {
        agents_.push_back(a);
        agent_current_times_.push_back(start_time_);
        agent_computation_delays_.push_back(default_computation_delay_);
    }

    std::int64_t current_time() const { return current_time_; }
    std::size_t n_agents() const { return agents_.size(); }
    const std::vector<LedgerRow>& ledger() const { return ledger_; }

    // Ledger recording is observation-only. When the unit does not need message_trace.parquet
    // it is switched off; the simulation itself is unchanged.
    void set_record_ledger(bool on) { record_ledger_ = on; }

    // trace.py keeps only DELIVERED messages and sorts them by the kernel's processing order.
    //
    // ORIGINAL semantics: rows are appended at SEND time; afterwards each row is joined to the
    // delivery seq of its key (message_id, recipient) -- the LAST delivery of that key wins --
    // rows whose key was never delivered are dropped, and the rest are sorted by seq.
    //
    // FAST path (identical result): each queue entry carries its ledger row, so a row receives
    // its own delivery seq when delivered. If no key is delivered twice, every seq is unique
    // and owned by exactly one row, so the sorted result is a direct scatter by seq. A key can
    // only repeat when ONE message object is sent twice to the SAME recipient; that is checked
    // exactly (multi-sent objects only), and if it ever happens the original algorithm runs.
    std::vector<LedgerRow> delivered_ledger_sorted() {
        if (has_duplicate_keys()) return delivered_ledger_sorted_original();
        std::vector<LedgerRow> out(static_cast<std::size_t>(deliver_seq_));
        std::size_t filled = 0;
        for (const LedgerRow& r : ledger_) {
            if (r.seq < 0) continue;  // sent but never delivered
            out[static_cast<std::size_t>(r.seq)] = r;
            ++filled;
        }
        if (filled != out.size()) return delivered_ledger_sorted_original();  // defensive
        return out;
    }

    void set_computation_delay(int agent_id, int delay) {
        agent_computation_delays_[agent_id] = delay;
    }

    // Kernel.set_wakeup: constructs a FRESH WakeupMsg, so every wakeup burns a message id.
    void set_wakeup(int sender_id, std::int64_t requested_time) {
        MessagePtr m = make_message(MsgType::WakeupMsg);
        const std::int64_t id = m->message_id;
        queue_push(QueueEntry(requested_time, sender_id, sender_id, id, std::move(m), -1));
    }

    // Kernel.send_message. One latency draw per call; a broadcast is N calls sharing one object.
    void send_message(int sender_id, int recipient_id, const MessagePtr& message, int delay = 0) {
        const std::int64_t sent_time = current_time_ + agent_computation_delays_[sender_id] +
                                       current_agent_additional_delay_ + delay;
        const std::int64_t latency = latency_.get_latency(sender_id, recipient_id);
        const std::int64_t deliver_at = sent_time + latency;
        if (!record_ledger_) {
            queue_push(QueueEntry(deliver_at, sender_id, recipient_id, message->message_id,
                                  message, -1));
            return;
        }
        const std::int64_t row_index = static_cast<std::int64_t>(ledger_.size());
        if (message->send_count++ == 0) {
            message->first_ledger_row = row_index;
        } else {
            if (message->send_count == 2) multi_sent_rows_.push_back(message->first_ledger_row);
            multi_sent_rows_.push_back(row_index);
        }
        queue_push(QueueEntry(deliver_at, sender_id, recipient_id, message->message_id, message,
                              row_index));

        LedgerRow row;
        row.message_id = message->message_id;
        row.src_id = sender_id;
        row.dst_id = recipient_id;
        row.has_send = true;
        row.t_send_ns = sent_time;
        row.t_recv_ns = deliver_at;
        row.latency_ns = deliver_at - sent_time;
        row.msg_type = message->type;
        row.order_id = message->order_id;
        row.causal_parent = current_causal_uid_;
        ledger_.push_back(row);
    }

    void delay_agent(int /*sender_id*/, std::int64_t additional) {
        current_agent_additional_delay_ += additional;
    }

    void run();

private:
    std::int64_t start_time_;
    std::int64_t stop_time_;
    std::int64_t current_time_;
    int default_computation_delay_;

    std::vector<Agent*> agents_;
    std::vector<std::int64_t> agent_current_times_;
    std::vector<int> agent_computation_delays_;
    std::int64_t current_agent_additional_delay_ = 0;

    EventQueue queue_;  // v6: 4-ary heap, see EventQueue
    void queue_push(QueueEntry&& e) { queue_.push(std::move(e)); }
    LatencyModel latency_;

    bool record_ledger_ = true;
    std::vector<LedgerRow> ledger_;
    std::vector<std::int64_t> multi_sent_rows_;  // rows of message objects sent more than once
    std::int64_t deliver_seq_ = 0;

    // Exact check for a (message_id, recipient) key sent twice; only multi-sent objects can.
    bool has_duplicate_keys() const {
        if (multi_sent_rows_.size() < 2) return false;
        std::vector<std::pair<std::int64_t, int>> keys;
        keys.reserve(multi_sent_rows_.size());
        for (std::int64_t i : multi_sent_rows_) {
            const LedgerRow& r = ledger_[static_cast<std::size_t>(i)];
            keys.emplace_back(r.message_id, r.dst_id);
        }
        std::sort(keys.begin(), keys.end());
        return std::adjacent_find(keys.begin(), keys.end()) != keys.end();
    }

    // The original join, verbatim in effect: last delivery per key wins, then sort by seq.
    std::vector<LedgerRow> delivered_ledger_sorted_original() const {
        // Each delivered row holds its own delivery seq; the original map kept the LAST (i.e.
        // largest) seq delivered for each key.
        std::map<std::pair<std::int64_t, int>, std::int64_t> seq_by_key;
        for (const LedgerRow& r : ledger_) {
            if (r.seq < 0) continue;
            auto ins = seq_by_key.emplace(std::make_pair(r.message_id, r.dst_id), r.seq);
            if (!ins.second && r.seq > ins.first->second) ins.first->second = r.seq;
        }
        std::vector<LedgerRow> out;
        out.reserve(ledger_.size());
        for (const LedgerRow& r : ledger_) {
            auto it = seq_by_key.find({r.message_id, r.dst_id});
            if (it == seq_by_key.end()) continue;
            LedgerRow copy = r;
            copy.seq = it->second;
            out.push_back(copy);
        }
        std::sort(out.begin(), out.end(),
                  [](const LedgerRow& a, const LedgerRow& b) { return a.seq < b.seq; });
        return out;
    }
    std::int64_t current_causal_uid_ = -1;
};

}  // namespace t3

#endif  // KERNEL_HPP
