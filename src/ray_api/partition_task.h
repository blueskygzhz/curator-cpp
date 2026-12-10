#ifndef CURATOR_RAY_API_PARTITION_TASK_H
#define CURATOR_RAY_API_PARTITION_TASK_H

#include <string>
#include <vector>

// RunPartition: one file partition of a curator-ray job, run as a Ray task (RAY_REMOTE in
// libcurator-ray-worker.so, so Ray workers load it through code_search_path like StageActor).
//
// The curator-cpp CLI runs as [cpp_path, pipeline_args..., --input f1, --input f2, ...] with stdout
// written to output_file, the way the Python executor's _run_partition did:
//  * env_pairs is a flat list key, value, key, value, ...; it is merged over the worker's
//    environment (later pairs win), like dict(os.environ).update(env_vars);
//  * the output file is created before the run and removed when curator-cpp exits non-zero.
//
// Returns "OK\n<rows_in>\n<rows_out>" on success, where the row counts are newline counts of the
// inputs and of the output and are 0 unless verbose; or "ERR\n<last 2000 characters of stderr>"
// when curator-cpp exits non-zero. Throws (a Ray task error on the driver) when the output cannot
// be created or curator-cpp cannot be executed, which the Python executor also raised for.
// os.makedirs(path, exist_ok=True) for the directory part of a path.
void make_directories(const std::string& path);

std::string RunPartition(std::string cpp_path, std::vector<std::string> pipeline_args,
                         std::vector<std::string> partition, std::string output_file,
                         std::vector<std::string> env_pairs, bool verbose);

#endif
