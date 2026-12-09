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

#include "curator/backends/partition.h"
#include "curator/backends/pipeline_spec.h"
#include "curator/backends/ray.h"
#include "curator/backends/xenna_bridge.h"
#include "curator/stages/text/io/jsonl.h"

#include "stage_actor.h"  // stage-worker mode reuses the actor's batch logic

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <iostream>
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

}  // namespace

// stage-worker mode: runs one stage in this process for an external scheduler (the Xenna bridge in
// tools/xenna_runner.py). Protocol, one message per line on stdin/stdout:
//   startup : "READY" once the stage is built and set up, or "ERR <json string>" and exit
//   request : a JSON string holding one JSONL batch
//   reply   : "OK <json string>" with the output JSONL, or "ERR <json string>" with the message
// The stage is built and set up once, before the first request, exactly like a Ray stage actor.
// Retries are left to the scheduler, so the actor runs with one attempt and no restart policy.
int stage_worker_main(int argc, char** argv) {
    std::string class_name, config = "{}";
    for (int i = 2; i < argc; ++i) {
        const std::string option = argv[i];
        if (i + 1 >= argc) {
            std::cerr << "curator-ray-api: missing value for " << option << "\n";
            return 2;
        }
        if (option == "--class") {
            class_name = argv[++i];
        } else if (option == "--config") {
            config = argv[++i];
        } else {
            std::cerr << "curator-ray-api: unknown stage-worker option: " << option << "\n";
            return 2;
        }
    }
    if (class_name.empty()) {
        std::cerr << "curator-ray-api: stage-worker requires --class\n";
        return 2;
    }
    StageActor* actor = StageActor::FactoryCreate(class_name, config, "");
    const std::string init_error = actor->Init();
    if (!init_error.empty()) {
        std::cout << "ERR " << curator::encode_json_string(init_error) << '\n' << std::flush;
        delete actor;
        return 1;
    }
    // Announces that the stage is built and set up, so the scheduler can tell a failed setup from a
    // batch failure.
    std::cout << "READY\n" << std::flush;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line.empty()) {
            continue;
        }
        std::string reply;
        try {
            const std::string batch = curator::decode_json_string(line);
            const std::string result = actor->ProcessBatch(batch);
            if (result.compare(0, 3, "OK\n") == 0) {
                reply = "OK " + curator::encode_json_string(result.substr(3));
            } else {
                const std::size_t newline = result.find('\n');
                const std::string message = newline == std::string::npos ? result : result.substr(newline + 1);
                reply = "ERR " + curator::encode_json_string(message);
            }
        } catch (const std::exception& error) {
            reply = std::string("ERR ") + curator::encode_json_string(error.what());
        }
        std::cout << reply << '\n' << std::flush;
    }
    delete actor;
    return 0;
}

int main(int argc, char** argv) {
    if (argc > 1 && std::string(argv[1]) == "stage-worker") {
        return stage_worker_main(argc, argv);
    }
    curator::RayExecutorOptions options;
    std::string input_dir, output_dir, pipeline_path, files_per_partition, blocksize, node_count, cluster_cpus, stall_timeout, cluster_gpus;
    // --backend ray (default, libray_api actor pools) or xenna (upstream cosmos_xenna, via tools/xenna_runner.py).
    std::string backend = "ray", python_bin = "python3", xenna_runner, work_dir;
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
            else if (arg == "--backend") backend = value("--backend");
            else if (arg == "--python") python_bin = value("--python");
            else if (arg == "--xenna-runner") xenna_runner = value("--xenna-runner");
            else if (arg == "--work-dir") work_dir = value("--work-dir");
            else if (arg == "--ray-address") options.address = value("--ray-address");
            else if (arg == "--executor-config") options.executor_config = value("--executor-config");
            else if (arg == "--existing-executor-config")
                options.existing_executor_config = value("--existing-executor-config");
            else if (arg == "--env-vars") options.env_vars = value("--env-vars");
            else if (arg == "--verbose") options.verbose = true;
            else {
                throw std::invalid_argument("unknown option: " + arg);
            }
        }
        if (input_dir.empty() || output_dir.empty() || pipeline_path.empty()) {
            throw std::invalid_argument(
                "usage: curator-ray-api --input-dir DIR --output-dir DIR --pipeline FILE "
                "[--files-per-partition N | --blocksize S] [--num-nodes N] [--cluster-cpus N] [--stall-timeout-s S] [--cluster-gpus N] [--backend ray|xenna] [--python EXE] [--xenna-runner FILE] [--work-dir DIR] "
                "[--ray-address HOST:PORT] [--executor-config JSON_FILE] "
                "[--existing-executor-config JSON_FILE] [--env-vars JSON] [--verbose]");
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
        const curator::PipelineDescription description =
            curator::read_pipeline_description(pipeline_path);
        const std::vector<curator::StagePlan> plans =
            curator::plan_stages(description.stages, options.node_count);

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
                if (plans[index].class_name == "ExactDuplicates") {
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
        char self[4096];
        std::string search_path = ".", self_path;
        if (const ssize_t length = readlink("/proc/self/exe", self, sizeof self - 1); length > 0) {
            self[length] = '\0';
            self_path = self;
            search_path = directory_of(self);
        }
        curator::RayExecutor executor(options);

        std::vector<curator::StageRunStats> stats;
        std::vector<std::string> outputs;
        if (backend == "xenna") {
            // Upstream Xenna schedules the stages; the RayExecutor above only resolved the executor
            // config (env, pipeline knobs) and did not connect to Ray.
            if (xenna_runner.empty()) {
                xenna_runner = search_path + "/../tools/xenna_runner.py";
            }
            if (self_path.empty()) {
                throw std::runtime_error("cannot locate this binary for the stage workers");
            }
            curator::XennaRunOptions xenna;
            xenna.python = python_bin;
            xenna.runner = xenna_runner;
            xenna.worker_binary = self_path;
            xenna.ray_address = options.address;
            if (xenna.ray_address.empty() && std::getenv("RAY_ADDRESS") != nullptr) {
                xenna.ray_address = std::getenv("RAY_ADDRESS");
            }
            xenna.work_dir = work_dir;
            xenna.env = executor.env();
            xenna.pipeline = executor.pipeline_options();
            xenna.verbose = options.verbose;
            outputs = curator::run_xenna_pipeline(xenna, plans, batches, &stats);
        } else if (backend == "ray") {
            executor.init(search_path);
            outputs = executor.run_pipeline(plans, batches, &stats);
        } else {
            throw std::invalid_argument("unknown --backend: " + backend + " (ray or xenna)");
        }
        batches.clear();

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
