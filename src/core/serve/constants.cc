#include "curator/core/serve/constants.h"

#include <string>

namespace curator {
namespace {
const long long serve_default_port_data = 8000;
const long long serve_default_health_timeout_s_data = 300;
const long long sigterm_wait_s_data = 10;
const long long sigkill_wait_s_data = 5;
const long long placement_group_ready_timeout_s_data = 180;
const std::string worker_node_label_data = "{\"ray.io/node-type\": \"worker\"}";
const std::string noset_cuda_runtime_env_data = "{\"env_vars\": {\"RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES\": \"1\"}}";
}  // namespace

long long serve_default_port() {
    return serve_default_port_data;
}

long long serve_default_health_timeout_s() {
    return serve_default_health_timeout_s_data;
}

long long sigterm_wait_s() {
    return sigterm_wait_s_data;
}

long long sigkill_wait_s() {
    return sigkill_wait_s_data;
}

long long placement_group_ready_timeout_s() {
    return placement_group_ready_timeout_s_data;
}

const std::string& worker_node_label_json() {
    return worker_node_label_data;
}

const std::string& noset_cuda_runtime_env_json() {
    return noset_cuda_runtime_env_data;
}

}  // namespace curator
