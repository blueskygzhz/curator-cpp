#include "curator/utils/decoder_utils.h"

#include <cmath>
#include <stdexcept>
#include <string>

namespace curator {

std::vector<int> find_closest_indices(const std::vector<float>& src,
                                      const std::vector<float>& dst) {
    if (src.empty()) {
        // The upstream expression src[-1] raises on an empty array.
        throw std::invalid_argument("index -1 is out of bounds for axis 0 with size 0");
    }
    std::vector<int> closest(dst.size(), 0);
    for (std::size_t i = 0; i < dst.size(); ++i) {
        // np.searchsorted default side="left"; NaN sorts to the end.
        long long right;
        if (std::isnan(dst[i])) {
            right = static_cast<long long>(src.size());
        } else {
            right = 0;
            while (right < static_cast<long long>(src.size()) && src[static_cast<std::size_t>(right)] < dst[i]) {
                ++right;
            }
        }
        // np.clip(right, 1, len(src) - 1); the numpy quirk that a_min > a_max
        // yields a_max matters for the single-element source (right becomes 0 and
        // closest becomes the Python negative index -1).
        if (1 > static_cast<long long>(src.size()) - 1) {
            right = static_cast<long long>(src.size()) - 1;
        } else {
            if (right < 1) {
                right = 1;
            }
            if (right > static_cast<long long>(src.size()) - 1) {
                right = static_cast<long long>(src.size()) - 1;
            }
        }
        long long idx = right - 1;
        // Python negative indexing: closest == -1 reads the last element.
        const float left = src[idx < 0 ? static_cast<std::size_t>(idx + static_cast<long long>(src.size()))
                                       : static_cast<std::size_t>(idx)];
        const float right_value = src[static_cast<std::size_t>(right)];
        if (std::abs(dst[i] - right_value) < std::abs(dst[i] - left)) {
            idx = right;
        }
        if (dst[i] >= src.back()) {
            idx = static_cast<long long>(src.size()) - 1;
        }
        closest[i] = static_cast<int>(idx);
    }
    return closest;
}

}  // namespace curator
