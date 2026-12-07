#include "curator/utils/decoder_utils.h"

#include <cmath>

namespace curator {

std::vector<int> find_closest_indices(const std::vector<float>& src,
                                      const std::vector<float>& dst) {
    std::vector<int> closest(dst.size(), 0);
    for (std::size_t i = 0; i < dst.size(); ++i) {
        // np.searchsorted side="left": first index with src[idx] >= dst[i].
        std::size_t right = 0;
        while (right < src.size() && src[right] < dst[i]) {
            ++right;
        }
        // np.clip(right, 1, len(src) - 1)
        if (right < 1) {
            right = 1;
        }
        if (right > src.size() - 1) {
            right = src.size() - 1;
        }
        std::size_t idx = right - 1;
        const float left_distance = std::abs(dst[i] - src[idx]);
        const float right_distance = std::abs(dst[i] - src[right]);
        if (right_distance < left_distance) {
            idx = right;
        }
        if (dst[i] >= src.back()) {
            idx = src.size() - 1;
        }
        closest[i] = static_cast<int>(idx);
    }
    return closest;
}

}  // namespace curator
