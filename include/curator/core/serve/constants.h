#ifndef CURATOR_CORE_SERVE_CONSTANTS_H
#define CURATOR_CORE_SERVE_CONSTANTS_H

#include <string>

namespace curator {

// Port of nemo_curator/core/serve/constants.py: subprocess/placement tunables.
// Dict values are exposed as canonical JSON object text.

long long serve_default_port();
long long serve_default_health_timeout_s();
long long sigterm_wait_s();
long long sigkill_wait_s();
long long placement_group_ready_timeout_s();
const std::string& worker_node_label_json();
const std::string& noset_cuda_runtime_env_json();

}  // namespace curator

#endif  // CURATOR_CORE_SERVE_CONSTANTS_H
