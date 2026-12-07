#ifndef CURATOR_UTILS_GROUPING_H
#define CURATOR_UTILS_GROUPING_H

#include <cstddef>
#include <string>
#include <utility>
#include <vector>

namespace curator {

// All three follow the upstream generators with the default custom_size_func (weight 1).
std::vector<std::vector<std::string>> split_by_chunk_size(const std::vector<std::string>& iterable,
                                                          std::size_t chunk_size,
                                                          bool drop_incomplete_chunk = false);
std::vector<std::vector<std::string>> split_into_n_chunks(const std::vector<std::string>& iterable,
                                                          std::size_t num_chunks);
std::vector<std::pair<std::string, std::string>> pairwise(const std::vector<std::string>& iterable);

}  // namespace curator

#endif
