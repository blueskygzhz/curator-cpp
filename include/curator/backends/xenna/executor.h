#ifndef CURATOR_BACKENDS_XENNA_EXECUTOR_H
#define CURATOR_BACKENDS_XENNA_EXECUTOR_H

#include <string>

#include "curator/backends/utils.h"

namespace curator {

// Ports of the pure configuration logic of upstream backends/xenna/executor.py. The
// XennaExecutor execution itself drives Cosmos-Xenna and Ray (pipelines_v1.StageSpec,
// run_pipeline, ray.init/shutdown) and is not ported.

// XennaExecutor._default_pipeline_config (raw JSON fragments).
const JsonMap& xenna_default_pipeline_config();

// XennaExecutor.__init__ validation: upstream raises ValueError when ignore_head_node is set.
void validate_xenna_executor_config(bool ignore_head_node);

// XennaExecutor._get_pipeline_config(): config value when present, else the default, else the
// JSON null fragment (upstream returns None).
std::string xenna_pipeline_config(const JsonMap* config, const std::string& key);

struct XennaStageSizing {
    bool has_num_workers = false;
    long long num_workers = 0;
    bool has_num_workers_per_node = false;
    double num_workers_per_node = 0.0;
};

// Port of the stage-configuration validation block of XennaExecutor.execute()
// (backends/xenna/executor.py), in upstream order:
//  1. "num_workers" present in xenna_stage_spec() -> ValueError
//  2. the method num_workers_per_node() value is validated (like get_stage_num_workers_per_node)
//  3. the spec's legacy "num_workers_per_node" value is validated
//  4. both per-node sources set -> ValueError
//  5. the per-node fallback (method wins over legacy) is combined with num_workers(), which
//     must not be set together with any per-node sizing -> ValueError
// The returned struct is what StageSpec would receive (num_workers=None and
// num_workers_per_node=None both possible upstream).
XennaStageSizing validate_xenna_stage_sizing(const std::string& stage_name,
                                             const JsonMap& xenna_stage_spec, bool has_num_workers,
                                             long long num_workers,
                                             bool has_method_num_workers_per_node,
                                             double method_num_workers_per_node);

}  // namespace curator

#endif
