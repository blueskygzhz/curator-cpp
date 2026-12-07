#ifndef CURATOR_BACKENDS_INTERNAL_RAFT_RAY_COMMS_H
#define CURATOR_BACKENDS_INTERNAL_RAFT_RAY_COMMS_H

#include <string>

namespace curator {

// Port of the placement validation in Comms.__init__ (backends/internal/raft/ray_comms.py).
// The NCCL/uuid session machinery stays with the Ray+NCCL runtime and is not ported.
// Returns the lower-cased location; throws std::invalid_argument with the upstream message
// (valid_nccl_placements is the plain string "ray-actor", so the upstream message lists it
// without tuple formatting).
std::string validate_nccl_root_location(std::string location);

}  // namespace curator

#endif
