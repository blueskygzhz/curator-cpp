#ifndef CURATOR_BACKENDS_XENNA_BRIDGE_H
#define CURATOR_BACKENDS_XENNA_BRIDGE_H

// Xenna backend: runs a pipeline on upstream Cosmos-Xenna (the scheduler, autoscaler, worker placement,
// retries and ignore_failures handling of nemo_curator's XennaExecutor) with the C++ stages.
//
// The C++ driver is the front end: it splits the pipeline at its driver barriers (ExactDuplicates,
// whole-input deduplication), writes each segment's batches to a work directory, and calls
// tools/xenna_runner.py, which hands the segment to pipelines_v1.run_pipeline. Each Xenna stage
// actor runs one `curator-ray-api stage-worker` process that executes the C++ stage.

#include <string>
#include <utility>
#include <vector>

#include "curator/backends/pipeline_spec.h"
#include "curator/backends/ray.h"  // StageRunStats

namespace curator {

struct XennaRunOptions {
    std::string python = "python3";
    // tools/xenna_runner.py.
    std::string runner;
    // This binary, run as `stage-worker` by each Xenna stage actor. Must be an absolute path.
    std::string worker_binary;
    // GCS address of the Ray cluster; empty lets Ray pick (RAY_ADDRESS).
    std::string ray_address;
    // Directory for segment inputs and outputs. Empty creates a fresh one under TMPDIR.
    std::string work_dir;
    // Driver-wide env vars (executor config runtime_env.env_vars + --env-vars), set on every actor.
    std::vector<std::pair<std::string, std::string>> env;
    // Resolved executor config: execution_mode, ignore_failures, logging/autoscale intervals.
    PipelineOptions pipeline;
    bool verbose = false;
};

// Runs the pipeline over `batches` (JSONL text, one per file partition) and returns the final stage's
// batches in input order, like RayExecutor::run_pipeline. Stage statistics are per segment: Xenna
// does not report per-stage counts to the driver.
std::vector<std::string> run_xenna_pipeline(const XennaRunOptions& options,
                                            const std::vector<StagePlan>& plans,
                                            const std::vector<std::string>& batches,
                                            std::vector<StageRunStats>* stats);

}  // namespace curator

#endif
