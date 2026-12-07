#ifndef CURATOR_ORDERED_MAP_H
#define CURATOR_ORDERED_MAP_H

#include <cstddef>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace curator {

// Insertion-ordered string map with the subset of the std::map API used by this
// port (find/at/count/operator[]/erase/begin/end). Mirrors Python dict semantics:
// keys iterate in insertion order, reassigning an existing key keeps its position,
// and duplicate-key insertion keeps the last value at the first-seen position.
// Lookups are linear; records carry few columns, so this is not a hot cost.
class OrderedMap {
public:
    using value_type = std::pair<std::string, std::string>;
    using container_type = std::vector<value_type>;
    using iterator = container_type::iterator;
    using const_iterator = container_type::const_iterator;
    using size_type = container_type::size_type;

    OrderedMap() = default;
    OrderedMap(std::initializer_list<value_type> entries) : entries_(entries) {}

    iterator begin() { return entries_.begin(); }
    iterator end() { return entries_.end(); }
    const_iterator begin() const { return entries_.begin(); }
    const_iterator end() const { return entries_.end(); }

    bool empty() const { return entries_.empty(); }
    size_type size() const { return entries_.size(); }
    void clear() { entries_.clear(); }

    iterator find(const std::string& key) {
        return find_impl(entries_.begin(), entries_.end(), key);
    }
    const_iterator find(const std::string& key) const {
        return find_impl(entries_.begin(), entries_.end(), key);
    }

    size_type count(const std::string& key) const { return find(key) == end() ? 0 : 1; }

    // Inserts a default-valued key at the end when absent, like std::map::operator[].
    std::string& operator[](const std::string& key) { return entries_[index_of(key)].second; }

    std::string& at(const std::string& key) {
        const iterator it = find(key);
        if (it == end()) {
            throw std::out_of_range("OrderedMap::at");
        }
        return it->second;
    }
    const std::string& at(const std::string& key) const {
        const const_iterator it = find(key);
        if (it == end()) {
            throw std::out_of_range("OrderedMap::at");
        }
        return it->second;
    }

    // Erases the element at `pos`, returning the next iterator (std::map semantics).
    iterator erase(iterator pos) { return entries_.erase(pos); }
    size_type erase(const std::string& key) {
        const iterator it = find(key);
        if (it == end()) {
            return 0;
        }
        entries_.erase(it);
        return 1;
    }

private:
    template <typename It>
    static It find_impl(It first, It last, const std::string& key) {
        for (; first != last; ++first) {
            if (first->first == key) {
                return first;
            }
        }
        return last;
    }

    size_type index_of(const std::string& key) {
        const iterator it = find(key);
        if (it != end()) {
            return static_cast<size_type>(it - entries_.begin());
        }
        entries_.push_back(value_type(key, std::string()));
        return entries_.size() - 1;
    }

    container_type entries_;
};

}  // namespace curator

#endif
