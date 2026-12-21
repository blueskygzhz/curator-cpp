// curator-ray-api: C++ driver that runs a curator pipeline on Ray through the Ray C++ API
// (libray_api). The pipeline is described as JSON (class name + config per stage); every stage runs
// as its own actor pool, and the batches one stage produces feed the next, like the upstream
// Xenna/Ray execution path.
//
// This file is only the command-line front end: the Ray orchestration lives in the executor backend
// (curator::RayExecutor, include/curator/backends/ray.h), and the stage actor implementation in
// libcurator-ray-worker.so (loaded by Ray workers via code_search_path).
//
// Cluster mode (verified end to end against ray 2.60.1):
//
//   ray start --head --port 6379
//   # the token loader is selected by RAY_AUTH_MODE; RAY_AUTH_TOKEN alone is
//   # ignored while the mode is "disabled", which shows up as InvalidAuthToken
//   export RAY_AUTH_MODE=token RAY_AUTH_TOKEN=$(ray get-auth-token)
//   # the address must be the one the nodes registered with (the raylet's
//   # --node-ip-address), not 127.0.0.1
//   ./build-rayapi/curator-ray-api --ray-address 21.6.70.125:6379 \
//       --input-dir /data/in --output-dir /data/out --pipeline pipeline.json \
//       --files-per-partition 8 --executor-config ray.json --verbose
//
// Without --ray-address the driver runs libray_api in local mode (it starts its own single-node
// cluster), which needs no token and no node address.
//
// Executors (--executor): the default is "loop", the C++ port of cosmos-xenna's scheduler (the same
// code path as --executor loop). "pools" selects the older one-actor-pool-per-stage path, and is only used
// when asked for explicitly.
//
// Nodes (loop): by default the loop reads the cluster's live nodes from the dashboard (--dashboard URL, default
// http://<host of --ray-address>:8265; RAY_ADDRESS when --ray-address is not given). Each node is a scheduler node named by
// its Ray node id, its CPUs and GPUs are the node's own (raylet.resourcesTotal), its GPU indices are the dashboard's GPU
// list, and each actor is pinned to its allocation node with the node's "node:<ip>" resource (ray_actor_runtime.h).
// --num-nodes, --cluster-cpus or --cluster-gpus declares a virtual topology instead: node_count virtual nodes (node-0..n-1,
// default 1) split the declared --cluster-cpus and --cluster-gpus (the values read from the dashboard when not given), and no
// actor is pinned. A virtual topology cannot run GPU stages (the run is refused before it starts); --executor pools runs
// them. The loop sizes its pools from the CPUs of the nodes, and allocates GPUs to stages (CUDA_VISIBLE_DEVICES is the
// allocation's GPU indices).
//
// Actor death (--actor-death, loop only): by default a stage actor that dies in the middle of a call fails the run
// (exit 2, the message names the stage and the actor), as upstream cosmos-xenna does. --actor-death retry is a
// non-upstream option: the calls the dead actor held are resubmitted to a replacement actor, and the run prints
// "non-upstream: retry on actor death". See ActorDeathPolicy (include/curator/backends/ray.h).
//
// Serving (--execution-mode serving, or "execution_mode": "serving" in the executor config): the input directory is a
// queue (inputs are *.jsonl files, STOP is the end) and the output directory receives one result file per input. See
// directory_queue.h and README.md, "serving 模式（目录即队列）".

#include "cluster_cpus.h"
#include "directory_queue.h"

#include "curator/backends/partition.h"
#include "curator/backends/pipeline_spec.h"
#include "curator/backends/ray.h"
#include "curator/backends/resumable_run.h"
#include "curator/backends/slurm_array.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/utils/atomic_io.h"
#include "curator/utils/checkpoint.h"
#include "curator/utils/hash_utils.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

std::vector<std::string> list_files(const std::string& root, const std::string& extension) {
    std::vector<std::string> found;
    std::vector<std::string> pending(1, root);
    while (!pending.empty()) {
        const std::string dir = pending.back();
        pending.pop_back();
        if (DIR* handle = opendir(dir.c_str())) {
            while (dirent* entry = readdir(handle)) {
                const std::string name = entry->d_name;
                if (name == "." || name == "..") {
                    continue;
                }
                const std::string path = dir + "/" + name;
                struct stat info;
                if (stat(path.c_str(), &info) == 0) {
                    if (S_ISDIR(info.st_mode)) {
                        pending.push_back(path);
                    } else if (name.size() >= extension.size() &&
                               name.compare(name.size() - extension.size(), extension.size(),
                                            extension) == 0) {
                        found.push_back(path);
                    }
                }
            }
            closedir(handle);
        }
    }
    std::sort(found.begin(), found.end());
    return found;
}

std::string read_text_file(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    if (!in) {
        throw std::invalid_argument("cannot read input file: " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

std::string join(const std::vector<std::string>& items, const char* separator) {
    std::string joined;
    for (std::size_t i = 0; i < items.size(); ++i) {
        if (i != 0) {
            joined += separator;
        }
        joined += items[i];
    }
    return joined;
}

void ensure_directory(const std::string& path) {
    std::string partial;
    for (const char c : path) {
        partial.push_back(c);
        if (c == '/' && partial.size() > 1) {
            mkdir(partial.c_str(), 0755);
        }
    }
    mkdir(path.c_str(), 0755);
}

std::string directory_of(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? "." : path.substr(0, slash);
}

// The directory of this driver binary: the Ray workers find libcurator-ray-worker.so there (code_search_path).
std::string code_search_path() {
    char self[4096];
    if (readlink("/proc/self/exe", self, sizeof self) > 0) {
        return directory_of(self);
    }
    return ".";
}

bool is_regular_file(const std::string& path) {
    struct stat info;
    return stat(path.c_str(), &info) == 0 && S_ISREG(info.st_mode);
}

// The JSONL texts of one source's outputs, joined so every record ends with a newline.
std::string join_jsonl(const std::vector<std::string>& texts) {
    std::string joined;
    for (const std::string& text : texts) {
        joined += text;
        if (!text.empty() && text.back() != '\n') {
            joined.push_back('\n');
        }
    }
    return joined;
}

}  // namespace

int main(int argc, char** argv) {
    curator::RayExecutorOptions options;
    std::string input_dir, output_dir, pipeline_path, files_per_partition, blocksize, node_count, cluster_cpus, stall_timeout, cluster_gpus;
    bool allow_gpu = false;   // --allow-gpu: GPU stages may run (off by default; see check_accelerator_gate)
    bool allow_spmd = false;  // --allow-spmd: SPMD stages may run (off by default)
    std::string executor, worker_cpus, dashboard, actor_death, checkpoint_path;
    try {
        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            const auto value = [&](const char* name) -> std::string {
                if (++i == argc || argv[i][0] == '\0') {
                    throw std::invalid_argument(std::string("missing value for ") + name);
                }
                return argv[i];
            };
            if (arg == "--input-dir") input_dir = value("--input-dir");
            else if (arg == "--output-dir") output_dir = value("--output-dir");
            else if (arg == "--pipeline") pipeline_path = value("--pipeline");
            else if (arg == "--files-per-partition") files_per_partition = value("--files-per-partition");
            else if (arg == "--blocksize") blocksize = value("--blocksize");
            else if (arg == "--num-nodes") node_count = value("--num-nodes");
            else if (arg == "--cluster-cpus") cluster_cpus = value("--cluster-cpus");
            else if (arg == "--stall-timeout-s") stall_timeout = value("--stall-timeout-s");
            else if (arg == "--cluster-gpus") cluster_gpus = value("--cluster-gpus");
            else if (arg == "--executor") executor = value("--executor");
            else if (arg == "--allow-gpu") allow_gpu = true;
            else if (arg == "--allow-spmd") allow_spmd = true;
            else if (arg == "--actor-death") actor_death = value("--actor-death");
            else if (arg == "--execution-mode") options.execution_mode = value("--execution-mode");
            else if (arg == "--worker-cpus") worker_cpus = value("--worker-cpus");
            else if (arg == "--ray-address") options.address = value("--ray-address");
            else if (arg == "--dashboard") dashboard = value("--dashboard");
            else if (arg == "--executor-config") options.executor_config = value("--executor-config");
            else if (arg == "--existing-executor-config")
                options.existing_executor_config = value("--existing-executor-config");
            else if (arg == "--checkpoint-path") checkpoint_path = value("--checkpoint-path");
            else if (arg == "--env-vars") options.env_vars = value("--env-vars");
            else if (arg == "--verbose") options.verbose = true;
            else {
                throw std::invalid_argument("unknown option: " + arg);
            }
        }
        if (input_dir.empty() || output_dir.empty() || pipeline_path.empty()) {
            throw std::invalid_argument(
                "usage: curator-ray-api --input-dir DIR --output-dir DIR --pipeline FILE "
                "[--files-per-partition N | --blocksize S] [--num-nodes N] [--cluster-cpus N] [--stall-timeout-s S] [--cluster-gpus N] "
                "[--executor loop|pools] [--actor-death fail|retry] [--allow-gpu] [--allow-spmd] [--execution-mode streaming|batch|serving] [--worker-cpus N] "
                "[--ray-address HOST:PORT] [--dashboard URL] [--executor-config JSON_FILE] "
                "[--existing-executor-config JSON_FILE] [--env-vars JSON] [--checkpoint-path DIR] [--verbose]");
        }
        if (!files_per_partition.empty() && !blocksize.empty()) {
            throw std::invalid_argument("Both 'files_per_partition' and 'blocksize' were "
                                        "specified, but only one is allowed");
        }
        if (!node_count.empty()) {
            options.node_count = std::atoll(node_count.c_str());
            if (options.node_count < 1) {
                throw std::invalid_argument("--num-nodes must be at least 1");
            }
        }

        if (!cluster_cpus.empty()) {
            options.cluster_cpus = std::atof(cluster_cpus.c_str());
            if (options.cluster_cpus <= 0) {
                throw std::invalid_argument("--cluster-cpus must be positive");
            }
        }
        if (!stall_timeout.empty()) {
            options.stall_timeout_s = std::atof(stall_timeout.c_str());
            if (options.stall_timeout_s <= 0) {
                throw std::invalid_argument("--stall-timeout-s must be positive");
            }
        }
        if (!cluster_gpus.empty()) {
            options.cluster_gpus = std::atof(cluster_gpus.c_str());
            if (options.cluster_gpus <= 0) {
                throw std::invalid_argument("--cluster-gpus must be positive");
            }
        }
        // loop is the default; "loop" is also accepted as the explicit name of the default.
        if (executor.empty() || executor == "loop") {
            options.execution_path = curator::RayExecutionPath::kStreamingLoop;
        } else if (executor == "pools") {
            options.execution_path = curator::RayExecutionPath::kStageActorPools;
        } else {
            throw std::invalid_argument("--executor must be 'loop' (default) or 'pools'");
        }
        if (!actor_death.empty()) {
            // The pools path has its own failure handling, so the option is refused there rather than ignored.
            if (options.execution_path != curator::RayExecutionPath::kStreamingLoop) {
                throw std::invalid_argument("--actor-death applies to the loop executor only (--executor loop)");
            }
            if (actor_death == "fail") {
                options.actor_death = curator::ActorDeathPolicy::kFail;
            } else if (actor_death == "retry") {
                options.actor_death = curator::ActorDeathPolicy::kRetry;
            } else {
                throw std::invalid_argument("--actor-death must be 'fail' (default, as upstream) or 'retry' "
                                            "(non-upstream)");
            }
        }
        if (!worker_cpus.empty()) {
            options.worker_cpus = std::atof(worker_cpus.c_str());
            if (options.worker_cpus <= 0) {
                throw std::invalid_argument("--worker-cpus must be positive");
            }
        }
        options.checkpoint_path = checkpoint_path;
        const curator::PipelineDescription description =
            curator::read_pipeline_description(pipeline_path);
        std::vector<curator::StagePlan> plans = curator::plan_stages(description.stages, options.node_count);
        curator::check_accelerator_gate(plans, allow_gpu, allow_spmd);

        // The loop schedules on the cluster's real nodes, read from the dashboard, unless a virtual topology is declared
        // with --num-nodes, --cluster-cpus or --cluster-gpus (then the nodes are virtual, see ray.h). With real nodes each
        // actor is pinned to its node and node_count is the number of live nodes.
        const bool virtual_nodes = !node_count.empty() || !cluster_cpus.empty() || !cluster_gpus.empty();
        const bool loop = options.execution_path == curator::RayExecutionPath::kStreamingLoop;
        if (loop) {
            bool needs_gpus = false;
            for (const curator::StagePlan& plan : plans) {
                needs_gpus = needs_gpus || plan.resources.gpus > 0;
            }
            // The C++ Ray API cannot query the cluster, so the dashboard of the cluster is asked. A failure here stops the
            // run (exit 2).
            const auto dashboard_for_cluster = [&]() {
                std::string address = options.address;
                if (address.empty()) {
                    if (const char* env_address = std::getenv("RAY_ADDRESS")) {
                        address = env_address;
                    }
                }
                return dashboard.empty() ? curator::dashboard_url_for_address(address) : dashboard;
            };
            if (!virtual_nodes) {
                const std::vector<curator::ClusterNode> nodes = curator::query_cluster_nodes(dashboard_for_cluster());
                double total_cpus = 0.0;
                double total_gpus = 0.0;
                for (const curator::ClusterNode& node : nodes) {
                    total_cpus += node.cpus;
                    total_gpus += node.gpus;
                }
                if (total_cpus <= 0.0) {
                    throw std::runtime_error("the live nodes report no CPU resource; pass --cluster-cpus N");
                }
                options.cluster_nodes = nodes;
                options.node_count = static_cast<long long>(nodes.size());
                options.cluster_cpus = total_cpus;
                options.cluster_gpus = total_gpus;
                // The pool count per node (num_workers_per_node) and the per-node split follow the real node count.
                plans = curator::plan_stages(description.stages, options.node_count);
                std::cerr << "curator-ray-api: scheduling on " << nodes.size() << " live node(s): " << total_cpus
                          << " CPUs, " << total_gpus << " GPUs (read from the dashboard; each actor is pinned to its node)\n";
                if (options.verbose) {
                    for (const curator::ClusterNode& node : nodes) {
                        std::cerr << "curator-ray-api: node " << node.node_id << " ip " << node.ip << " " << node.cpus
                                  << " CPUs " << node.gpus << " GPUs\n";
                    }
                }
            } else if (cluster_cpus.empty() || (needs_gpus && cluster_gpus.empty())) {
                // Virtual nodes: the totals the loop splits over them are read when they are not given.
                const curator::ClusterCpus detected = curator::query_cluster_cpus(dashboard_for_cluster());
                if (cluster_cpus.empty()) {
                    options.cluster_cpus = detected.cpus;
                    std::cerr << "curator-ray-api: detected " << detected.cpus << " CPUs on " << detected.live_nodes
                              << " live node(s) from " << detected.dashboard << " (--cluster-cpus not given)\n";
                }
                if (needs_gpus && cluster_gpus.empty()) {
                    options.cluster_gpus = detected.gpus;
                    std::cerr << "curator-ray-api: detected " << detected.gpus << " GPUs on " << detected.live_nodes
                              << " live node(s) from " << detected.dashboard << " (--cluster-gpus not given)\n";
                }
            }
        }

        // The executor merges the executor configs here, once; its resolved execution mode picks the way the inputs are
        // read: a whole input directory (batch, streaming) or the directory queue (serving).
        curator::RayExecutor ray_executor(options);
        if (ray_executor.serving_mode()) {
            if (!checkpoint_path.empty()) {
                throw std::invalid_argument("--checkpoint-path does not apply to serving: a serving run has no fixed "
                                            "set of sources to complete");
            }
            // Serving: the inputs arrive while the run is going, so the input directory is not read up front, and an
            // input is a file, not a partition (the partition flags do not apply).
            if (!files_per_partition.empty() || !blocksize.empty()) {
                throw std::invalid_argument("execution_mode serving takes one input per file: --files-per-partition "
                                            "and --blocksize do not apply");
            }
            // The directory queue is the serving input and output (see directory_queue.h).
            curator::DirectoryQueue queue(input_dir, output_dir, description.output);
            std::cerr << "curator-ray-api: serving from " << input_dir << " to " << output_dir << ", " << plans.size()
                      << " stages (the run ends when the STOP file is taken)\n";
            ray_executor.init(code_search_path());
            std::vector<curator::StageRunStats> stats;
            ray_executor.run_serving(plans, queue, &stats);
            std::cout << "curator-ray-api: serving: " << queue.inputs() << " inputs, " << queue.results()
                      << " results -> " << output_dir << "\n";
            return 0;
        }

        const auto files = list_files(input_dir, ".jsonl");
        if (files.empty()) {
            throw std::invalid_argument("no .jsonl input files under " + input_dir);
        }
        std::vector<std::vector<std::string>> partitions;
        if (!files_per_partition.empty()) {
            partitions = curator::partition_files_by_count(
                files, static_cast<std::size_t>(std::atoll(files_per_partition.c_str())));
        } else if (!blocksize.empty()) {
            partitions = curator::partition_files_by_size(files,
                                                          curator::parse_blocksize(blocksize));
        } else {
            partitions = curator::partition_files_by_count(files, 1);
        }

        // One batch per partition, matching FilePartitioningStage / JsonlReaderStage batching: a
        // batch is the concatenation of its partition's files, in path order.
        std::vector<std::string> batches;
        batches.reserve(partitions.size());
        for (const auto& partition : partitions) {
            std::string batch;
            for (const auto& file : partition) {
                batch += read_text_file(file);
            }
            batches.push_back(std::move(batch));
        }

        std::cerr << "curator-ray-api: " << files.size() << " files in " << partitions.size()
                  << " batches, " << plans.size() << " stages\n";
        if (options.verbose) {
            for (std::size_t index = 0; index < plans.size(); ++index) {
                std::cerr << "curator-ray-api: stage " << index << " " << plans[index].name << " ("
                          << plans[index].class_name << ") ";
                if (plans[index].barrier) {
                    // Whole-input barrier on the driver: no actor pool, so no worker count applies.
                    std::cerr << "driver barrier";
                } else {
                    std::cerr << plans[index].num_workers << " workers, batch_size "
                              << plans[index].batch_size;
                }
                std::cerr << "\n";
            }
        }

        // The workers load StageActor from libcurator-ray-worker.so, which lives next to this
        // driver binary.
        ray_executor.init(code_search_path());

        std::vector<curator::StageRunStats> stats;
        std::vector<std::string> outputs;
        if (checkpoint_path.empty()) {
            outputs = ray_executor.run_pipeline(plans, batches, &stats);
            batches.clear();
        } else {
            // Pipeline.run(checkpoint_path=...): every partition is a source. Its id is the deterministic hash of its
            // paths; it completes when its output is written, so a failed run keeps the sources it finished.
            std::vector<std::string> source_ids;
            source_ids.reserve(partitions.size());
            for (const auto& partition : partitions) {
                source_ids.push_back(curator::get_deterministic_hash(partition));
            }
            curator::validate_resumable(plans);
            curator::SlurmArrayConfig slurm_config;
            const bool slurm_array = curator::SlurmArrayConfig::from_env(slurm_config);
            std::unique_ptr<curator::CompletionManifest> completion_manifest;
            if (slurm_array) {
                if (curator::is_slurm_array_driver_process()) {
                    curator::configure_slurm_array_failed_task_manifest_dir(checkpoint_path, slurm_config.shard_index);
                    completion_manifest.reset(curator::build_slurm_array_completion_manifest(
                        checkpoint_path, slurm_config.shard_index, slurm_config.total_shards,
                        slurm_config.minimum_shard_index));
                }
            } else {
                curator::configure_failed_task_manifest_dir(checkpoint_path);
            }

            // Slurm array: this shard runs only the sources assigned to it (filter_slurm_array_source_tasks).
            std::vector<std::string> active_ids;
            std::vector<std::string> active_batches;
            for (std::size_t i = 0; i < source_ids.size(); ++i) {
                if (!slurm_array ||
                    curator::slurm_array_shard_for_task("0_" + source_ids[i], slurm_config) ==
                        slurm_config.shard_index) {
                    active_ids.push_back(source_ids[i]);
                    active_batches.push_back(batches[i]);
                }
            }
            batches.clear();

            // <output>/.parts/<source_id>.jsonl holds each completed source's outputs; the run's output is their
            // concatenation in input order, so earlier runs' results are kept.
            const std::string parts_dir = output_dir + "/.parts";
            ensure_directory(parts_dir);
            const auto part_path = [&](std::size_t active_index) {
                return parts_dir + "/" + active_ids[active_index] + ".jsonl";
            };
            const curator::ResumableRunResult run = curator::run_resumable_pipeline(
                plans, checkpoint_path, "", active_ids,
                [&](const std::vector<std::size_t>& kept, const curator::SourceDone& done) {
                    std::vector<std::string> run_batches;
                    for (const std::size_t index : kept) {
                        run_batches.push_back(active_batches[index]);
                    }
                    ray_executor.run_pipeline(plans, run_batches, &stats,
                                              [&](std::size_t position, const std::vector<std::string>& texts, bool ok) {
                                                  done(kept[position], texts, ok);
                                              });
                },
                [&](std::size_t active_index, const std::vector<std::string>& texts) {
                    curator::write_text_atomically(part_path(active_index), join_jsonl(texts));
                });

            for (const std::size_t index : run.failed_indices) {
                std::cerr << "curator-ray-api: source " << active_ids[index]
                          << " did not complete (a stage failed one of its batches); it stays pending for the next run\n";
            }
            std::vector<bool> was_complete(active_ids.size(), false);
            for (const std::size_t index : run.skipped_indices) {
                was_complete[index] = true;
            }
            for (std::size_t index = 0; index < active_ids.size(); ++index) {
                const std::string path = part_path(index);
                if (is_regular_file(path)) {
                    outputs.push_back(read_text_file(path));
                } else if (was_complete[index]) {
                    throw std::runtime_error("source " + active_ids[index] + " is complete in the checkpoint but its "
                                             "output " + path + " is missing; restore that file or remove the "
                                             "source from the checkpoint");
                }
            }

            if (completion_manifest != nullptr) {
                if (run.failed_indices.empty() && !curator::failed_task_manifest_exists()) {
                    const std::string manifest_file = completion_manifest->mark_completed();
                    std::cerr << "curator-ray-api: wrote Slurm array completion manifest to " << manifest_file << "\n";
                } else {
                    std::cerr << "curator-ray-api: the shard is incomplete (failed sources or a FailedTask manifest) "
                                 "and will be selected for retry\n";
                }
            }
        }

        // The final stage's batches, concatenated in order. The output column list is the union of
        // the batches' columns in first-seen order, which is what the CLI's whole-input read sees;
        // it is written with one fixed column list so every line shares one schema.
        curator::DocumentBatch merged;
        std::size_t rows = 0;
        for (const auto& output : outputs) {
            if (curator::count_jsonl_records(output) == 0) {
                continue;
            }
            std::istringstream input(output);
            curator::DocumentBatch batch = curator::read_jsonl(input);
            for (auto& record : batch.records) {
                merged.records.push_back(std::move(record));
            }
            // First-seen order with duplicates removed, like a single read of the whole input.
            for (const auto& column : batch.columns) {
                if (std::find(merged.columns.begin(), merged.columns.end(), column) ==
                    merged.columns.end()) {
                    merged.columns.push_back(column);
                }
            }
            rows += batch.records.size();
        }

        ensure_directory(output_dir);
        const std::string output_path = output_dir + "/part-00000.jsonl";
        std::ofstream out(output_path.c_str(), std::ios::binary);
        if (!out) {
            throw std::runtime_error("cannot open output file: " + output_path);
        }
        const std::vector<std::string>& fields =
            description.output.fields.empty() ? merged.columns : description.output.fields;
        if (rows == 0 && !fields.empty()) {
            // Keep the CLI's "no records" shape: a single empty line.
            out << '\n';
        } else {
            curator::write_jsonl(merged, out, fields, description.output.force_ascii);
        }
        out.flush();
        if (!out) {
            throw std::runtime_error("failed to write output file: " + output_path);
        }

        std::cout << "curator-ray-api: " << rows << " records -> " << output_path << "\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "curator-ray-api: " << error.what() << '\n';
        return 2;
    }
}
