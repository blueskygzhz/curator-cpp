// curator-ray-api: C++ driver that submits curator-cpp partitions to Ray through
// the Ray C++ API (libray_api). One Ray task per file partition; each task runs a
// single curator-cpp invocation over the partition's files, so one partition ==
// one batch, matching upstream FilePartitioningStage / JsonlReaderStage batching.
//
// Cluster mode (the same binary is the driver; Ray workers load the remote
// function from libcurator-ray-worker.so via code_search_path):
//
//   ray start --head --port 6379
//   ./build2/curator-ray-api --ray-address 127.0.0.1:6379 \
//       --input-dir /data/in --output-dir /data/out \
//       --files-per-partition 8 --curator-cpp ./build2/curator-cpp \
//       --executor-config ray.json \
//       -- score-filter --filter word-count --min 5 --max 200 --score-field wc
//
// Known runtime issue: ray 2.60's prebuilt libray_api.so crashes inside
// ray::Init (SIGSEGV in ConfigInternal::Init, and std::length_error in local
// mode) on this platform; the code below is complete against the public C++ API
// and links/runs on Ray versions where that component works.

#include "ray_task.h"

#include "curator/backends/utils.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <ray/api.h>

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// Note: no RAY_REMOTE here — the registration lives in libcurator-ray-worker.so
// (linked below); its static initializer runs at driver startup, so
// ray::Task(ProcessPartition) resolves the descriptor without a duplicate.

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

std::vector<std::vector<std::string>> partition_by_count(const std::vector<std::string>& files,
                                                         std::size_t count) {
    std::vector<std::vector<std::string>> partitions;
    for (std::size_t i = 0; i < files.size(); i += count) {
        partitions.push_back(std::vector<std::string>(
            files.begin() + static_cast<std::ptrdiff_t>(i),
            files.begin() + static_cast<std::ptrdiff_t>(
                std::min(i + count, files.size()))));
    }
    return partitions;
}

std::vector<std::vector<std::string>> partition_by_size(std::vector<std::string> files,
                                                        long long blocksize) {
    std::sort(files.begin(), files.end(), [](const std::string& a, const std::string& b) {
        struct stat sa, sb;
        const long long size_a = stat(a.c_str(), &sa) == 0 ? sa.st_size : 0;
        const long long size_b = stat(b.c_str(), &sb) == 0 ? sb.st_size : 0;
        return size_a < size_b;
    });
    std::vector<std::vector<std::string>> partitions;
    std::vector<std::string> current;
    long long current_size = 0;
    for (const auto& path : files) {
        struct stat info;
        const long long size = stat(path.c_str(), &info) == 0 ? info.st_size : 0;
        if (!current.empty() && current_size + size > blocksize) {
            partitions.push_back(current);
            current.clear();
            current_size = 0;
        }
        current.push_back(path);
        current_size += size;
    }
    if (!current.empty()) {
        partitions.push_back(current);
    }
    return partitions;
}

long long parse_bytes(const std::string& text) {
    static const struct {
        const char* suffix;
        long long factor;
    } kSuffixes[] = {{"gib", 1LL << 30}, {"mib", 1LL << 20}, {"kib", 1LL << 10},
                     {"gb", 1000000000LL}, {"mb", 1000000LL}, {"kb", 1000LL},
                     {"b", 1}};
    std::string lower = text;
    std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
    for (const auto& entry : kSuffixes) {
        const std::string suffix = entry.suffix;
        if (lower.size() > suffix.size() &&
            lower.compare(lower.size() - suffix.size(), suffix.size(), suffix) == 0) {
            return static_cast<long long>(std::atof(lower.substr(0, lower.size() - suffix.size()).c_str())) *
                   entry.factor;
        }
    }
    return std::atoll(lower.c_str());
}

std::string absolute_path(const std::string& path) {
    char resolved[4096];
    if (realpath(path.c_str(), resolved) == nullptr) {
        return path;
    }
    return resolved;
}

std::string directory_of(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? "." : path.substr(0, slash);
}

}  // namespace

int main(int argc, char** argv) {
    std::string input_dir, output_dir, cpp_path, files_per_partition, blocksize;
    std::string ray_address, executor_config, existing_config, env_vars;
    bool verbose = false;
    std::vector<std::string> pipeline;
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
            else if (arg == "--curator-cpp") cpp_path = value("--curator-cpp");
            else if (arg == "--files-per-partition") files_per_partition = value("--files-per-partition");
            else if (arg == "--blocksize") blocksize = value("--blocksize");
            else if (arg == "--ray-address") ray_address = value("--ray-address");
            else if (arg == "--executor-config") executor_config = value("--executor-config");
            else if (arg == "--existing-executor-config") existing_config = value("--existing-executor-config");
            else if (arg == "--env-vars") env_vars = value("--env-vars");
            else if (arg == "--verbose") verbose = true;
            else if (arg == "--") {
                while (++i < argc) {
                    pipeline.emplace_back(argv[i]);
                }
                break;
            } else {
                throw std::invalid_argument("unknown option: " + arg);
            }
        }
        if (input_dir.empty() || output_dir.empty() || cpp_path.empty()) {
            throw std::invalid_argument(
                "usage: curator-ray-api --input-dir DIR --output-dir DIR "
                "--curator-cpp PATH [--files-per-partition N | --blocksize S] "
                "[--ray-address HOST:PORT] [--executor-config JSON_FILE] "
                "[--existing-executor-config JSON_FILE] [--env-vars JSON] [--verbose] "
                "-- <pipeline args>");
        }
        if (!files_per_partition.empty() && !blocksize.empty()) {
            throw std::invalid_argument("Both 'files_per_partition' and 'blocksize' were "
                                        "specified, but only one is allowed");
        }
        if (pipeline.empty()) {
            throw std::invalid_argument("provide the curator-cpp pipeline command after --");
        }
        cpp_path = absolute_path(cpp_path);

        // Executor configs are processed here, in C++, against the ported
        // backends/utils.py logic: deep-merge, env override warning, sizing
        // validation. The merged env_vars are passed to each task and applied
        // by the worker in the child process before exec.
        std::vector<std::pair<std::string, std::string>> env;
        {
            const auto read_config = [](const std::string& path) {
                std::ifstream in(path.c_str());
                if (!in) {
                    throw std::invalid_argument("cannot read config file: " + path);
                }
                std::ostringstream buffer;
                buffer << in.rdbuf();
                return buffer.str();
            };
            curator::JsonMap base_config, override_config;
            const curator::JsonMap* base_ptr = nullptr;
            const curator::JsonMap* override_ptr = nullptr;
            if (!existing_config.empty()) {
                base_config = curator::decode_json_object(read_config(existing_config));
                base_ptr = &base_config;
            }
            if (!executor_config.empty()) {
                override_config = curator::decode_json_object(read_config(executor_config));
                override_ptr = &override_config;
            }
            const curator::JsonMap merged =
                curator::merge_executor_configs(base_ptr, override_ptr);

            curator::warn_on_env_var_override(base_ptr, &merged);
            const auto nwpn = merged.find("num_workers_per_node");
            if (nwpn != merged.end() && nwpn->second != "null") {
                if (!curator::detail::fragment_is_number(nwpn->second)) {
                    throw std::invalid_argument(
                        "num_workers_per_node for stage curator-ray-api must be a positive number.");
                }
                curator::validate_num_workers_per_node(
                    true, curator::detail::fragment_to_double(nwpn->second), "curator-ray-api");
            }

            const auto env_it = merged.find("runtime_env");
            if (env_it != merged.end() && curator::detail::fragment_is_object(env_it->second)) {
                const curator::JsonMap runtime_env = curator::decode_json_object(env_it->second);
                const auto vars_it = runtime_env.find("env_vars");
                if (vars_it != runtime_env.end() &&
                    curator::detail::fragment_is_object(vars_it->second)) {
                    for (const auto& var : curator::decode_json_object(vars_it->second)) {
                        env.emplace_back(var.first, curator::decode_json_string(var.second));
                    }
                }
            }
        }
        if (!env_vars.empty()) {
            // --env-vars JSON object, merged last (wins over config env_vars).
            for (const auto& var : curator::decode_json_object(env_vars)) {
                env.emplace_back(var.first, curator::decode_json_string(var.second));
            }
        }

        const auto files = list_files(input_dir, ".jsonl");
        if (files.empty()) {
            throw std::invalid_argument("no .jsonl input files under " + input_dir);
        }
        std::vector<std::vector<std::string>> partitions;
        if (!files_per_partition.empty()) {
            partitions = partition_by_count(files, static_cast<std::size_t>(std::atoll(files_per_partition.c_str())));
        } else if (!blocksize.empty()) {
            partitions = partition_by_size(files, parse_bytes(blocksize));
        } else {
            partitions = partition_by_count(files, 1);
        }
        std::cerr << "curator-ray-api: " << files.size() << " files in " << partitions.size()
                  << " partitions\n";

        // The workers load ProcessPartition from libcurator-ray-worker.so, which
        // lives next to this driver binary.
        char self[4096];
        std::string search_path = ".";
        if (readlink("/proc/self/exe", self, sizeof self) > 0) {
            search_path = directory_of(self);
        }
        ray::RayConfig config;
        config.code_search_path = {search_path};
        // libray_api's config.address takes a literal host:port GCS address —
        // "auto" (the RAY_ADDRESS default) is not supported by that layer.
        if (ray_address.empty()) {
            const char* from_env = std::getenv("RAY_ADDRESS");
            if (from_env != nullptr) {
                ray_address = from_env;
            }
        }
        if (!ray_address.empty()) {
            const std::string prefix = "ray://";
            if (ray_address.compare(0, prefix.size(), prefix) == 0) {
                ray_address = ray_address.substr(prefix.size());
            }
            if (ray_address == "auto") {
                throw std::invalid_argument(
                    "RAY_ADDRESS=auto is not supported by libray_api; "
                    "pass --ray-address HOST:PORT");
            }
            config.address = ray_address;
        }
        // Only the program name is forwarded: libray_api's absl flags would
        // reject this driver's own options (--input-dir, ...).
        const char* ray_argv[] = {argv[0], nullptr};
        ray::Init(config, 1, const_cast<char**>(ray_argv));

        std::vector<ray::ObjectRef<std::string>> futures;
        for (std::size_t index = 0; index < partitions.size(); ++index) {
            char name[64];
            std::snprintf(name, sizeof name, "part-%05zu.jsonl", index);
            futures.push_back(ray::Task(ProcessPartition)
                                  .Remote(partitions[index], output_dir + "/" + name, cpp_path,
                                          pipeline, env, verbose));
        }
        const auto results = ray::Get(futures);
        ray::Shutdown();

        int failures = 0;
        for (std::size_t index = 0; index < results.size(); ++index) {
            if (!results[index]) {
                std::cerr << "FAILED " << index << ": task returned no value\n";
                ++failures;
                continue;
            }
            const std::string& result = *results[index];
            if (result.compare(0, 3, "OK ") == 0 || result == "OK") {
                if (verbose) {
                    std::cerr << "curator-ray-api: partition " << index << " " << result << "\n";
                }
                continue;
            }
            std::cerr << "FAILED partition " << index << ": " << result << "\n";
            ++failures;
        }
        if (failures != 0) {
            std::cerr << "curator-ray-api: " << failures << "/" << partitions.size()
                      << " partitions failed\n";
            return 1;
        }
        std::cout << "curator-ray-api: processed " << partitions.size() << " partitions -> "
                  << output_dir << "\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "curator-ray-api: " << error.what() << '\n';
        return 2;
    }
}
