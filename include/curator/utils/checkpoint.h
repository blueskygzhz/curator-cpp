#ifndef CURATOR_UTILS_CHECKPOINT_H
#define CURATOR_UTILS_CHECKPOINT_H

// Checkpoint/resumability metadata compatible with NeMo Curator's on-disk layout. Upstream keeps
// the completed-source set in per-writer LMDB files; this port uses per-writer JSON files in the
// same `.nemo_curator_metadata` directory. The completion manifests, run.json and failed-task
// markers are byte-for-byte the upstream JSON documents (sorted keys, compact separators).

#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace curator {

const char* const kMetadataDirname = ".nemo_curator_metadata";

// --- failed_task_markers.py --------------------------------------------------------------
const char* const kFailedTasksDirEnvVar = "NEMO_CURATOR_FAILED_TASKS_DIR";
const char* const kFailedTaskManifestFilename = "failed_tasks.json";

// configure_failed_task_manifest_dir: attempt-scoped `.failed_tasks/local_attempt_<uuid>`
// directory under checkpoint_path, unless NEMO_CURATOR_FAILED_TASKS_DIR is already set.
std::string configure_failed_task_manifest_dir(const std::string& checkpoint_path);

// configure_slurm_array_failed_task_manifest_dir: `.failed_tasks/slurm_job_<id>/array_task_<n>/
// restart_<n>/shard_<n>` under checkpoint_path, unless the env var is already set.
std::string configure_slurm_array_failed_task_manifest_dir(const std::string& checkpoint_path,
                                                           long long shard_index);

// record_failed_tasks: create the attempt's failed_tasks.json marker (no-op when unconfigured).
void record_failed_tasks();

// failed_task_manifest_exists: with a null directory, checks the configured attempt directory.
bool failed_task_manifest_exists();
bool failed_task_manifest_exists(const std::string& manifest_dir);

// --- retry_manifest.py --------------------------------------------------------------------
// _safe_token: every character outside [A-Za-z0-9._-] becomes '_'.
std::string safe_token(const std::string& value);

// CompletionManifestRecord: one parsed completion manifest file.
struct CompletionManifestRecord {
    std::string path;
    std::string payload_json;  // the raw JSON object text (without the trailing newline)
};

// read_completion_manifests: completed manifests of one namespace, sorted by file name.
// Throws std::invalid_argument for unreadable/malformed files, non-string or non-'completed'
// status.
std::vector<CompletionManifestRecord> read_completion_manifests(const std::string& checkpoint_path,
                                                                const std::string& namespace_name,
                                                                const std::string& completion_dirname = "");

// CompletionManifest: durable proof that work identified by stable fields completed.
class CompletionManifest {
public:
    CompletionManifest(std::string checkpoint_path, std::string namespace_name,
                       std::string identity_json, std::string metadata_json = "",
                       std::string completion_dirname = "", bool enabled = true,
                       bool flatten_identity = true, bool flatten_metadata = false);

    // mark_completed: atomically write the manifest; returns the path ("" when disabled).
    std::string mark_completed(const std::string& extra_json = "");

    std::string manifest_dir() const;
    std::string filename_prefix() const;
    const std::string& manifest_file() const { return manifest_file_; }
    bool enabled() const { return enabled_; }

private:
    std::string checkpoint_path_;
    std::string namespace_name_;
    std::string identity_json_;
    std::string metadata_json_;
    std::string completion_dirname_;
    bool enabled_;
    bool flatten_identity_;
    bool flatten_metadata_;
    std::string manifest_file_;
};

// --- slurm_array.py checkpoint helpers ----------------------------------------------------
const char* const kSlurmArrayCompletionManifestNamespace = "slurm_array";
const char* const kSlurmArrayCompletionDirname = ".slurm_array_completion";
const char* const kSlurmArrayRunConfigFilename = "run.json";

// build_slurm_array_completion_manifest: validates shard arguments, ensures run.json exists with
// the same (minimum_shard_index, total_shards), and returns the shard's manifest. With
// checkpoint_path empty, returns nullptr (upstream None).
CompletionManifest* build_slurm_array_completion_manifest(const std::string& checkpoint_path,
                                                          long long shard_index, long long total_shards,
                                                          long long minimum_shard_index);

// find_slurm_array_retries: returns false when there is no run.json; otherwise sets the
// outstanding shards (expected minus completed). Throws std::invalid_argument on malformed
// metadata or mismatched run configuration.
bool find_slurm_array_retries(const std::string& checkpoint_path, std::vector<long long>* shard_indices,
                              long long* total_shards, long long* minimum_shard_index);

// --- resumability state (resumability_actor.py, file/JSON compatible layer) --------------
// One (task_id, source_id, delta) entry, as emitted by BaseStageAdapter.
struct ResumabilityDelta {
    std::string task_id;
    std::string source_id;
    int delta;
};

// ResumabilityState: per-writer completed-source tracking. Each writer owns
// `<checkpoint_path>/.nemo_curator_metadata/<writer_id>.json`; on startup the completed set is
// the union over every `*.json` writer file in that directory. apply_deltas follows upstream's
// dedup / rewrite / un-complete rules and never throws for counter anomalies.
class ResumabilityState {
public:
    // writer_id empty -> "<hostname>-<pid>". The directory is created on demand.
    ResumabilityState(const std::string& checkpoint_path, const std::string& writer_id = "");
    ~ResumabilityState();

    // are_completed: parallel flags, which of source_ids are complete.
    std::vector<bool> are_completed(const std::vector<std::string>& source_ids) const;

    // apply_deltas: see upstream ResumabilityActor.apply_deltas.
    void apply_deltas(const std::vector<ResumabilityDelta>& per_task);

    // close: drop late deltas after this point (idempotent).
    void close();

    std::string writer_path() const { return path_; }
    bool is_closed() const { return closed_; }
    const std::set<std::string>& completed_sources() const { return completed_; }

private:
    void load_completed();
    void persist_completed(const std::vector<std::string>& source_ids);
    void remove_from_completed(const std::string& source_id);

    std::string dir_;
    std::string path_;
    bool closed_;
    std::set<std::string> completed_;
    std::map<std::string, int> pending_;
    std::vector<std::pair<std::string, int> > applied_;  // (task_id, last delta)
};

// The default writer id: "<hostname>-<pid>".
std::string default_resumability_writer_id();

// mkdirs: create `path` and its parents (existing directories are fine).
void make_directories(const std::string& path);

}  // namespace curator

#endif
