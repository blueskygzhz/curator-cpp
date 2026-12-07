// Port of utils/hash_utils.get_deterministic_hash.

#include "curator/utils/hash_utils.h"

#include "detail/sha256.h"

#include <algorithm>
#include <string>

namespace curator {

std::string get_deterministic_hash(std::vector<std::string> inputs, const std::string& seed) {
    std::sort(inputs.begin(), inputs.end());
    std::string combined;
    for (std::size_t i = 0; i < inputs.size(); ++i) {
        if (i != 0) {
            combined.push_back('|');
        }
        combined += inputs[i];
    }
    combined.push_back('|');
    combined += seed;
    return detail::sha256_hex(combined).substr(0, 12);
}

}  // namespace curator
