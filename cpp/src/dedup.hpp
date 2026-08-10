#pragma once
#include <cstddef>
#include <list>
#include <string>
#include <unordered_map>

namespace sfp {

// Bounded LRU set for exactly-once-per-event_id semantics within a horizon.
// Kafka gives at-least-once delivery; broker retries and producer re-sends
// create duplicates that would inflate counters, so already-seen event_ids
// are dropped.
class LruDeduper {
public:
    explicit LruDeduper(size_t capacity) : capacity_(capacity) {}

    // Returns true if the id was new (event should be processed).
    bool insert(const std::string& id) {
        auto it = index_.find(id);
        if (it != index_.end()) {
            order_.splice(order_.begin(), order_, it->second); // refresh recency
            return false;
        }
        order_.push_front(id);
        index_[id] = order_.begin();
        if (index_.size() > capacity_) {
            index_.erase(order_.back());
            order_.pop_back();
        }
        return true;
    }

    size_t size() const { return index_.size(); }

private:
    size_t capacity_;
    std::list<std::string> order_;
    std::unordered_map<std::string, std::list<std::string>::iterator> index_;
};

} // namespace sfp
