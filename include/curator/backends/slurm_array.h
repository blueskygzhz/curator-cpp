#ifndef CURATOR_BACKENDS_SLURM_ARRAY_H
#define CURATOR_BACKENDS_SLURM_ARRAY_H

#include <string>
#include <vector>

#include "curator/tasks/tasks.h"

namespace curator {

// Ports of the pure environment/sharding/retry-planning logic of upstream
// backends/slurm_array.py. Completion-manifest checkpoint I/O (build_slurm_array_completion_manifest
// / find_slurm_array_retries) stays with the Slurm runtime and is not ported.

const char* const kSlurmArrayEnabledEnvVar = "NEMO_CURATOR_SLURM_ARRAY_ENABLED";
const char* const kSlurmArrayShardIndexEnvVar = "NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX";
const char* const kSlurmArrayTotalShardsEnvVar = "NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS";
const char* const kSlurmArrayMinimumShardIndexEnvVar = "NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX";

// Source-task sharding settings for one Slurm array task.
struct SlurmArrayConfig {
    long long shard_index;
    long long total_shards;
    long long minimum_shard_index = 0;

    // from_env(): false when sharding is disabled or no Slurm/Curator env var is present;
    // throws std::invalid_argument with the upstream messages on malformed values.
    static bool from_env(SlurmArrayConfig& out);
};

// configure_slurm_array_source_filtering(): sets the four env vars consumed by from_env().
void configure_slurm_array_source_filtering(long long shard_index, long long total_shards,
                                            long long minimum_shard_index);

// resolve_slurm_array_config(): false for non-source stages or when from_env() is unset.
// Throws std::invalid_argument with the upstream messages on invalid shard settings; the
// out-of-range text (upstream logger.warning) goes to `warning` when provided, else stderr.
bool resolve_slurm_array_config(bool is_source_stage, SlurmArrayConfig& out,
                                std::string* warning = nullptr);

// is_slurm_array_driver_process(): SLURM_NODEID unset or "0" (head node / local run).
bool is_slurm_array_driver_process();

// Pure counterparts of the upstream frozen dataclasses.
struct SlurmArrayRetryPlan {
    std::vector<long long> shard_indices;
    long long total_shards;
    long long minimum_shard_index;
};

struct SlurmArrayRetrySubmission {
    std::vector<long long> array_indices;
    long long shard_index_offset;
};

// build_slurm_array_retry_submissions(): maps missing logical shards to physical Slurm arrays;
// max_array_size < 0 mirrors upstream max_array_size=None (single submission, offset 0).
// Groups are ordered by ascending shard_index_offset; indices keep plan order within a group.
std::vector<SlurmArrayRetrySubmission> build_slurm_array_retry_submissions(
    const SlurmArrayRetryPlan& plan, long long max_array_size = -1);

// Assigns a task to a shard by hashing its deterministic task id
// (int(sha256(task_id).hexdigest()[:16], 16) % total_shards + minimum_shard_index).
long long slurm_array_shard_for_task(const std::string& task_id, const SlurmArrayConfig& slurm_array);

// Keeps only source tasks assigned to the active shard; rejects "r"-prefixed (ambiguous)
// task ids like the upstream ValueError.
std::vector<const TaskBase*> filter_slurm_array_source_tasks(const std::vector<const TaskBase*>& tasks,
                                                             const SlurmArrayConfig* slurm_array,
                                                             const std::string& stage_name);

// Formats shard indices as a compact Slurm --array expression ("0-4,7").
std::string format_slurm_array_indices(std::vector<long long> indices);

}  // namespace curator

#endif
