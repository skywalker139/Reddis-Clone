#include "ListStoreHandler.hpp"

#include <algorithm>

size_t ListStoreHandler::push(const std::string& key,
                              const std::vector<std::string>& elements,
                              bool front) {
    const std::lock_guard<std::mutex> guard(mutex_);
    std::deque<std::string>& list = store_[key];  // creates an empty list on demand

    for (const std::string& element : elements) {
        if (front) {
            // LPUSH a b c leaves the list as [c, b, a] - each element lands
            // at the head, so the last argument ends up first. Same as Redis.
            list.push_front(element);
        } else {
            list.push_back(element);
        }
    }
    return list.size();
}

std::optional<std::string> ListStoreHandler::pop(const std::string& key, bool front) {
    const std::lock_guard<std::mutex> guard(mutex_);
    const auto it = store_.find(key);
    if (it == store_.end() || it->second.empty()) {
        return std::nullopt;
    }

    std::string value;
    if (front) {
        value = std::move(it->second.front());
        it->second.pop_front();
    } else {
        value = std::move(it->second.back());
        it->second.pop_back();
    }

    // Redis removes a list key once it becomes empty; EXISTS must agree.
    if (it->second.empty()) {
        store_.erase(it);
    }
    return value;
}

size_t ListStoreHandler::lpush(const std::string& key, const std::vector<std::string>& elements) {
    return push(key, elements, true);
}

size_t ListStoreHandler::rpush(const std::string& key, const std::vector<std::string>& elements) {
    return push(key, elements, false);
}

std::optional<std::string> ListStoreHandler::lpop(const std::string& key) {
    return pop(key, true);
}

std::optional<std::string> ListStoreHandler::rpop(const std::string& key) {
    return pop(key, false);
}

size_t ListStoreHandler::llen(const std::string& key) const {
    const std::lock_guard<std::mutex> guard(mutex_);
    const auto it = store_.find(key);
    return it == store_.end() ? 0 : it->second.size();
}

std::vector<std::string> ListStoreHandler::lrange(const std::string& key,
                                                  int64_t start,
                                                  int64_t stop) const {
    const std::lock_guard<std::mutex> guard(mutex_);
    const auto it = store_.find(key);
    if (it == store_.end()) {
        return {};
    }

    const auto length = static_cast<int64_t>(it->second.size());

    // Negative indices count back from the end: -1 is the last element.
    if (start < 0) {
        start += length;
    }
    if (stop < 0) {
        stop += length;
    }
    start = std::max<int64_t>(start, 0);
    stop = std::min<int64_t>(stop, length - 1);

    if (start > stop || start >= length) {
        return {};
    }

    std::vector<std::string> range;
    range.reserve(static_cast<size_t>(stop - start + 1));
    for (int64_t index = start; index <= stop; ++index) {
        range.push_back(it->second[static_cast<size_t>(index)]);
    }
    return range;
}

bool ListStoreHandler::exists(const std::string& key) const {
    const std::lock_guard<std::mutex> guard(mutex_);
    return store_.find(key) != store_.end();
}

bool ListStoreHandler::del(const std::string& key) {
    const std::lock_guard<std::mutex> guard(mutex_);
    return store_.erase(key) > 0;
}

size_t ListStoreHandler::size() const {
    const std::lock_guard<std::mutex> guard(mutex_);
    return store_.size();
}

std::vector<std::string> ListStoreHandler::keys() const {
    const std::lock_guard<std::mutex> guard(mutex_);
    std::vector<std::string> names;
    names.reserve(store_.size());
    for (const auto& [key, list] : store_) {
        (void)list;
        names.push_back(key);
    }
    return names;
}

void ListStoreHandler::clear() {
    const std::lock_guard<std::mutex> guard(mutex_);
    store_.clear();
}
