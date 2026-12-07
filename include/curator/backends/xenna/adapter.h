#ifndef CURATOR_BACKENDS_XENNA_ADAPTER_H
#define CURATOR_BACKENDS_XENNA_ADAPTER_H

#include <string>
#include <utility>
#include <vector>

#include "curator/backends/utils.h"

namespace curator {

// Ports of the pure pieces of upstream backends/xenna/adapter.py. The XennaStageAdapter class
// itself (process_data/setup plumbing), the Ray-facing to_ray_runtime_env(), and the Xenna
// resource/metadata conversions stay with the Ray/Xenna runtimes and are not ported.

// CuratorRuntimeEnv port. The ordered pair vector mirrors Python dict insertion order, which
// format() preserves; to_ray_runtime_env() is not ported. extra_env_vars_ is public because
// Xenna both reads and writes it (per-actor vars such as CUDA_VISIBLE_DEVICES), initialized as
// a copy of the env_vars entry (empty when absent).
class CuratorRuntimeEnv {
public:
    explicit CuratorRuntimeEnv(std::vector<std::pair<std::string, std::string>> runtime_env);

    const std::vector<std::pair<std::string, std::string>>& runtime_env() const {
        return runtime_env_;
    }
    const std::string& format() const { return formatted_; }

    JsonMap extra_env_vars_;

private:
    std::vector<std::pair<std::string, std::string>> runtime_env_;
    std::string formatted_;
};

// XennaStageAdapter.stage_batch_size: the stage batch size when set, else 1.
long long xenna_stage_batch_size(bool has_batch_size, long long batch_size);

// XennaStageAdapter.env_info presence: upstream returns None when the stage runtime_env is
// empty/None, a CuratorRuntimeEnv otherwise.
bool xenna_env_info_present(bool has_runtime_env, const JsonMap& runtime_env);

// create_named_xenna_stage_adapter() observable effect: the adapter's class name becomes the
// wrapped stage's class name (dynamic subclass). Returns the stage class name unchanged.
std::string xenna_adapter_class_name(const std::string& stage_class_name);

}  // namespace curator

#endif
