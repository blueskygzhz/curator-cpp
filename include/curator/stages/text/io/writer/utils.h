#ifndef CURATOR_STAGES_TEXT_IO_WRITER_UTILS_H
#define CURATOR_STAGES_TEXT_IO_WRITER_UTILS_H

#include <cstddef>
#include <stdexcept>
#include <vector>

namespace curator {

// Port of nemo_curator/stages/text/io/writer/utils.py batched().
// Eager equivalent of the upstream generator: batches `iterable` into
// consecutive groups of width `n`, with a shorter final group when the
// length is not an exact multiple (empty input yields no groups).
// n < 1 raises std::invalid_argument with the upstream ValueError message.
template <typename T>
std::vector<std::vector<T> > batched(const std::vector<T>& iterable, long long n) {
    if (n < 1) {
        throw std::invalid_argument("n must be at least one");
    }
    std::vector<std::vector<T> > batches;
    const std::size_t width = static_cast<std::size_t>(n);
    for (std::size_t offset = 0; offset < iterable.size(); offset += width) {
        const std::size_t end = offset + width < iterable.size() ? offset + width : iterable.size();
        batches.emplace_back(iterable.begin() + static_cast<std::ptrdiff_t>(offset),
                             iterable.begin() + static_cast<std::ptrdiff_t>(end));
    }
    return batches;
}

}  // namespace curator

#endif  // CURATOR_STAGES_TEXT_IO_WRITER_UTILS_H
