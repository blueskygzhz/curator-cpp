// curator-ray-api: C++ driver that submits curator-cpp partitions to Ray through
// the Ray C++ API (libray_api). One Ray task per file partition; each task runs a
// single curator-cpp invocation over the partition's files, so one partition ==
// one batch, matching upstream FilePartitioningStage / JsonlReaderStage batching.
//
// This file is only the command-line front end: the Ray orchestration lives in
// the executor backend (curator::RayExecutor, include/curator/backends/ray.h),
// and the remote task implementation in libcurator-ray-worker.so (loaded by Ray
// workers via code_search_path).
// Cluster mode (verified end to end against ray 2.60.1):
//
//   ray start --head --port 6379
//   # the token loader is selected by RAY_AUTH_MODE; RAY_AUTH_TOKEN alone is
//   # ignored while the mode is "disabled", which shows up as InvalidAuthToken
//   export RAY_AUTH_MODE=token RAY_AUTH_TOKEN=$(ray get-auth-token)
//   # the address must be the one the nodes registered with (the raylet's
//   # --node-ip-address), not 127.0.0.1
//   ./build-rayapi/curator-ray-api --ray-address 21.6.70.125:6379 \
//       --input-dir /data/in --output-dir /data/out \
//       --files-per-partition 8 --curator-cpp ./build2/curator-cpp \
//       --executor-config ray.json \
//       -- score-filter --filter word-count --min 5 --max 200 --score-field wc
//
// Without --ray-address the driver runs libray_api in local mode (it starts its
// own single-node cluster), which needs no token and no node address.

#include "curator/backends/partition.h"
#include "curator/backends/ray.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <iostream>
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
    curator::RayExecutorOptions options;
    std::string input_dir, output_dir, cpp_path, files_per_partition, blocksize;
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
            else if (arg == "--ray-address") options.address = value("--ray-address");
            else if (arg == "--executor-config") options.executor_config = value("--executor-config");
            else if (arg == "--existing-executor-config")
                options.existing_executor_config = value("--existing-executor-config");
            else if (arg == "--env-vars") options.env_vars = value("--env-vars");
            else if (arg == "--verbose") options.verbose = true;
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
        std::cerr << "curator-ray-api: " << files.size() << " files in " << partitions.size()
                  << " partitions\n";

        // The workers load ProcessPartition from libcurator-ray-worker.so, which
        // lives next to this driver binary.
        char self[4096];
        std::string search_path = ".";
        if (readlink("/proc/self/exe", self, sizeof self) > 0) {
            search_path = directory_of(self);
        }
        curator::RayExecutor executor(options);
        executor.init(search_path);

        const int failures =
            executor.run_partitions(partitions, output_dir, cpp_path, pipeline);
        if (failures != 0) {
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
