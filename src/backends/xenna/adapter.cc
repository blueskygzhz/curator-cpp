// Ports of the pure pieces of upstream backends/xenna/adapter.py.

#include "curator/backends/xenna/adapter.h"

#include "curator/stages/text/io/jsonl.h"

namespace curator {

CuratorRuntimeEnv::CuratorRuntimeEnv(std::vector<std::pair<std::string, std::string>> runtime_env)
    : runtime_env_(std::move(runtime_env)) {
    // extra_env_vars = dict(runtime_env.get("env_vars", {}))
    for (const auto& entry : runtime_env_) {
        if (entry.first == "env_vars") {
            const std::string fragment = entry.second;
            const std::size_t begin = fragment.find_first_not_of(" \t\n\r");
            if (begin != std::string::npos && fragment[begin] == '{') {
                extra_env_vars_ = decode_json_object(fragment);
            }
            break;
        }
    }
    // format(): "runtime_env_keys: " + ", ".join(self._runtime_env.keys())
    formatted_ = "runtime_env_keys: ";
    bool first = true;
    for (const auto& entry : runtime_env_) {
        if (!first) {
            formatted_ += ", ";
        }
        first = false;
        formatted_ += entry.first;
    }
}

long long xenna_stage_batch_size(bool has_batch_size, long long batch_size) {
    return has_batch_size ? batch_size : 1;
}

bool xenna_env_info_present(bool has_runtime_env, const JsonMap& runtime_env) {
    return has_runtime_env && !runtime_env.empty();
}

std::string xenna_adapter_class_name(const std::string& stage_class_name) {
    return stage_class_name;
}

}  // namespace curator
