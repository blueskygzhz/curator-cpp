#ifndef CURATOR_UTILS_DECODER_UTILS_H
#define CURATOR_UTILS_DECODER_UTILS_H

#include <cstddef>
#include <vector>

namespace curator {

// Port of nemo_curator/utils/decoder_utils.py find_closest_indices(): for each
// element of `dst` (both arrays monotonically increasing), the index of the
// closest element in `src`; exact ties resolve to the left index, and values
// beyond the last source element map to len(src) - 1. The rest of the module
// (video decoding via PyNvVideoCodec/av, metadata extraction) is not ported.

std::vector<int> find_closest_indices(const std::vector<float>& src,
                                      const std::vector<float>& dst);

}  // namespace curator

#endif  // CURATOR_UTILS_DECODER_UTILS_H
