// Port of the placement validation in Comms.__init__ (backends/internal/raft/ray_comms.py).

#include "curator/backends/internal/raft/ray_comms.h"

#include <stdexcept>

namespace curator {

std::string validate_nccl_root_location(std::string location) {
    std::string lowered = location;
    for (char& c : lowered) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c + ('a' - 'A'));
        }
    }
    // Upstream uses `lowered not in Comms.valid_nccl_placements` where valid_nccl_placements is
    // the plain string "ray-actor", so Python `in` is substring containment: "" and "ray" are
    // accepted. Replicated verbatim.
    if (lowered.size() > 9 || std::string("ray-actor").find(lowered) == std::string::npos) {
        throw std::invalid_argument("nccl_root_location must be one of: ray-actor");
    }
    return lowered;
}

}  // namespace curator
