// Ports of utils/grouping.py.

#include "curator/utils/grouping.h"

#include <algorithm>
#include <stdexcept>

namespace curator {

std::vector<std::vector<std::string>> split_by_chunk_size(const std::vector<std::string>& iterable,
                                                          std::size_t chunk_size,
                                                          bool drop_incomplete_chunk) {
    std::vector<std::vector<std::string>> chunks;
    std::vector<std::string> current;
    std::size_t current_size = 0;
    for (const std::string& value : iterable) {
        current.push_back(value);
        current_size += 1;
        if (current_size >= chunk_size) {
            chunks.push_back(current);
            current.clear();
            current_size = 0;
        }
    }
    if (!current.empty() && !drop_incomplete_chunk) {
        chunks.push_back(current);
    }
    return chunks;
}

std::vector<std::vector<std::string>> split_into_n_chunks(const std::vector<std::string>& iterable,
                                                          std::size_t num_chunks) {
    std::vector<std::vector<std::string>> chunks;
    const std::size_t n = iterable.size();
    if (n == 0) {
        return chunks;  // upstream yields nothing for an empty iterable
    }
    if (num_chunks == 0) {
        throw std::invalid_argument("integer division or modulo by zero");
    }
    if (n <= num_chunks) {
        for (const std::string& value : iterable) {
            chunks.push_back({value});
        }
        return chunks;
    }
    const std::size_t d = n / num_chunks;
    const std::size_t r = n % num_chunks;
    std::size_t start = 0;
    for (std::size_t i = 0; i < num_chunks; ++i) {
        const std::size_t size = i < r ? d + 1 : d;
        chunks.push_back(std::vector<std::string>(iterable.begin() + static_cast<std::ptrdiff_t>(start),
                                                  iterable.begin() + static_cast<std::ptrdiff_t>(start + size)));
        start += size;
    }
    return chunks;
}

std::vector<std::pair<std::string, std::string>> pairwise(const std::vector<std::string>& iterable) {
    std::vector<std::pair<std::string, std::string>> pairs;
    for (std::size_t i = 1; i < iterable.size(); ++i) {
        pairs.emplace_back(iterable[i - 1], iterable[i]);
    }
    return pairs;
}

}  // namespace curator
