// curator-ray-exec: the entrypoint of a curator-ray job (src/ray_job.cc submits it as the job command).
// It replaces the Python scheduler that was tools/curator_ray (__main__.py, executor.py,
// partitioning.py; last present at commit 901585e): the input files are partitioned like
// FilePartitioningStage, every partition is one Ray task (RunPartition in
// libcurator-ray-worker.so) that runs the curator-cpp CLI over the partition's files, and the
// partitions' outputs are written as part-NNNNN.jsonl.
//
//   curator-ray-exec --curator-cpp PATH --input-dir DIR --output-dir DIR
//       [--files-per-partition N | --blocksize S] [--env-vars JSON] [--ray-address HOST:PORT]
//       [--verbose] -- <curator-cpp pipeline command>
//
// Inside a Ray job RAY_ADDRESS is set and the driver joins that cluster; without an address
// libray_api starts its own local cluster (not exercised by the job path). The environment for the partitions' curator-cpp runs
// is the --env-vars object (the job's merged executor-config env_vars, with --env-vars already
// applied by the submitter), which is what executor.py passed to every task.

#include "partition_task.h"

#include <ray/api.h>

#include "curator/backends/job_partition.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

const char kUsage[] =
    "usage: curator-ray-exec --curator-cpp PATH --input-dir DIR --output-dir DIR "
    "[--files-per-partition N | --blocksize S] [--env-vars JSON] [--ray-address HOST:PORT] "
    "[--verbose] -- <curator-cpp pipeline command>";

struct Options {
    std::string curator_cpp;
    std::string input_dir;
    std::string output_dir;
    bool has_files_per_partition = false;
    long long files_per_partition = 0;
    bool has_blocksize = false;
    std::string blocksize;
    std::string env_vars;
    std::string ray_address;
    bool verbose = false;
    std::vector<std::string> pipeline;
};

// argparse usage error: message on stderr and exit status 2.
struct UsageError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Python int(text) for an argparse type=int value: surrounding whitespace, an optional sign and
// digits with single underscores between digits.
bool parse_python_int(const std::string& text, long long* value) {
    std::size_t begin = 0;
    std::size_t end = text.size();
    while (begin < end && std::isspace(static_cast<unsigned char>(text[begin]))) {
        ++begin;
    }
    while (end > begin && std::isspace(static_cast<unsigned char>(text[end - 1]))) {
        --end;
    }
    bool negative = false;
    if (begin < end && (text[begin] == '+' || text[begin] == '-')) {
        negative = text[begin] == '-';
        ++begin;
    }
    unsigned long long magnitude = 0;
    std::size_t digits = 0;
    for (std::size_t i = begin; i < end; ++i) {
        const char c = text[i];
        if (c >= '0' && c <= '9') {
            const unsigned long long digit = static_cast<unsigned long long>(c - '0');
            if (magnitude > (std::numeric_limits<unsigned long long>::max() - digit) / 10) {
                return false;
            }
            magnitude = magnitude * 10 + digit;
            ++digits;
        } else if (c == '_' && digits > 0 && i + 1 < end && text[i + 1] >= '0' && text[i + 1] <= '9') {
            continue;
        } else {
            return false;
        }
    }
    const unsigned long long limit =
        negative ? 9223372036854775808ULL : 9223372036854775807ULL;
    if (digits == 0 || magnitude > limit) {
        return false;
    }
    *value = negative ? static_cast<long long>(0ULL - magnitude) : static_cast<long long>(magnitude);
    return true;
}

Options parse_arguments(int argc, char** argv) {
    Options options;
    bool has_input_dir = false;
    bool has_output_dir = false;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--") {
            for (int j = i + 1; j < argc; ++j) {
                options.pipeline.emplace_back(argv[j]);
            }
            break;
        }
        const auto value = [&](const char* name) -> std::string {
            if (++i == argc) {
                throw UsageError(std::string("argument ") + name + ": expected one argument");
            }
            return argv[i];
        };
        if (arg == "--curator-cpp") {
            options.curator_cpp = value("--curator-cpp");
        } else if (arg == "--input-dir") {
            options.input_dir = value("--input-dir");
            has_input_dir = true;
        } else if (arg == "--output-dir") {
            options.output_dir = value("--output-dir");
            has_output_dir = true;
        } else if (arg == "--files-per-partition") {
            const std::string text = value("--files-per-partition");
            if (!parse_python_int(text, &options.files_per_partition)) {
                throw UsageError("argument --files-per-partition: invalid int value: '" + text + "'");
            }
            if (options.has_blocksize) {
                throw UsageError("argument --files-per-partition: not allowed with argument --blocksize");
            }
            options.has_files_per_partition = true;
        } else if (arg == "--blocksize") {
            options.blocksize = value("--blocksize");
            if (options.has_files_per_partition) {
                throw UsageError("argument --blocksize: not allowed with argument --files-per-partition");
            }
            options.has_blocksize = true;
        } else if (arg == "--env-vars") {
            options.env_vars = value("--env-vars");
        } else if (arg == "--ray-address") {
            options.ray_address = value("--ray-address");
        } else if (arg == "--verbose") {
            options.verbose = true;
        } else {
            throw UsageError("unrecognized arguments: " + arg);
        }
    }
    if (!has_input_dir) {
        throw UsageError("the following arguments are required: --input-dir");
    }
    if (!has_output_dir) {
        throw UsageError("the following arguments are required: --output-dir");
    }
    if (options.curator_cpp.empty()) {
        throw UsageError("the following arguments are required: --curator-cpp");
    }
    if (options.pipeline.empty()) {
        throw UsageError("provide the curator-cpp pipeline command after --");
    }
    return options;
}

// os.path.abspath: relative paths are joined to the working directory, then normalised lexically.
std::string absolute_path(const std::string& path) {
    std::string full = path;
    if (full.empty() || full[0] != '/') {
        char cwd[4096];
        if (getcwd(cwd, sizeof cwd) == nullptr) {
            throw std::runtime_error(std::string("cannot read the working directory: ") + std::strerror(errno));
        }
        full = std::string(cwd) + "/" + full;
    }
    std::vector<std::string> parts;
    std::size_t start = 0;
    while (start <= full.size()) {
        const std::size_t slash = full.find('/', start);
        const std::string part = full.substr(start, slash == std::string::npos ? std::string::npos : slash - start);
        if (part == "..") {
            if (!parts.empty()) {
                parts.pop_back();
            }
        } else if (!part.empty() && part != ".") {
            parts.push_back(part);
        }
        if (slash == std::string::npos) {
            break;
        }
        start = slash + 1;
    }
    std::string out;
    for (const std::string& part : parts) {
        out += "/" + part;
    }
    return out.empty() ? "/" : out;
}

// os.path.join(directory, name)
std::string join_path(const std::string& directory, const std::string& name) {
    if (directory.empty() || directory.back() == '/') {
        return directory + name;
    }
    return directory + "/" + name;
}

// The entry values of --env-vars, as str values (json.loads + env.update).
std::vector<std::string> env_pairs_from_json(const std::string& json) {
    std::vector<std::string> pairs;
    if (json.empty()) {
        return pairs;
    }
    const curator::JsonMap object = curator::decode_json_object(json);
    for (const auto& entry : object) {
        if (!curator::detail::fragment_is_string(entry.second)) {
            throw std::runtime_error("env_vars value for " + entry.first + " must be a string");
        }
        pairs.push_back(entry.first);
        pairs.push_back(curator::decode_json_string(entry.second));
    }
    return pairs;
}

std::string executable_directory() {
    char self[4096];
    const ssize_t length = readlink("/proc/self/exe", self, sizeof self - 1);
    if (length <= 0) {
        return ".";
    }
    self[length] = '\0';
    const std::string path = self;
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? "." : path.substr(0, slash);
}

// Shuts the Ray runtime down on every exit path once it has been started.
class RayRuntime {
public:
    RayRuntime() = default;
    RayRuntime(const RayRuntime&) = delete;
    RayRuntime& operator=(const RayRuntime&) = delete;
    ~RayRuntime() {
        if (started_) {
            ray::Shutdown();
        }
    }

    void start(const std::string& address) {
        // libray_api's config.address takes a literal host:port; "auto" is not supported.
        ray::RayConfig config;
        config.code_search_path = {executable_directory()};
        std::string resolved = address;
        if (resolved.empty()) {
            const char* from_env = std::getenv("RAY_ADDRESS");
            if (from_env != nullptr) {
                resolved = from_env;
            }
        }
        const std::string prefix = "ray://";
        if (resolved.compare(0, prefix.size(), prefix) == 0) {
            resolved = resolved.substr(prefix.size());
        }
        if (resolved == "auto") {
            throw std::invalid_argument(
                "RAY_ADDRESS=auto is not supported by libray_api; pass an explicit address (host:port)");
        }
        config.address = resolved;
        const char* ray_argv[] = {"curator-ray-exec", nullptr};
        ray::Init(config, 1, const_cast<char**>(ray_argv));
        started_ = true;
    }

    void stop() {
        if (started_) {
            ray::Shutdown();
            started_ = false;
        }
    }

private:
    bool started_ = false;
};

// One partition's outcome, as RunPartition reports it.
struct PartitionResult {
    bool ok = false;
    std::string error;
    long long rows_in = 0;
    long long rows_out = 0;
};

PartitionResult parse_partition_result(const std::string& text) {
    PartitionResult result;
    const std::size_t newline = text.find('\n');
    const std::string status = text.substr(0, newline);
    const std::string rest = newline == std::string::npos ? "" : text.substr(newline + 1);
    if (status == "OK") {
        result.ok = true;
        const std::size_t second = rest.find('\n');
        result.rows_in = std::atoll(rest.substr(0, second).c_str());
        result.rows_out = second == std::string::npos ? 0 : std::atoll(rest.substr(second + 1).c_str());
    } else {
        result.error = rest;
    }
    return result;
}

int run(const Options& options) {
    // CuratorCppRayExecutor.__init__ checks.
    for (const std::string& arg : options.pipeline) {
        if (arg == "--input") {
            throw std::invalid_argument("do not pass --input in pipeline_args; the executor injects "
                                        "the partition's files per task");
        }
    }
    struct stat info;
    if (stat(options.curator_cpp.c_str(), &info) != 0 || !S_ISREG(info.st_mode)) {
        throw std::invalid_argument("curator-cpp binary not found: " + options.curator_cpp);
    }
    const std::string cpp_path = absolute_path(options.curator_cpp);
    const std::vector<std::string> env_pairs = env_pairs_from_json(options.env_vars);

    // executor.run(): partition (warnings go to stderr), then check for files.
    curator::JobPartitionOptions partition_options;
    partition_options.has_files_per_partition = options.has_files_per_partition;
    partition_options.files_per_partition = options.files_per_partition;
    partition_options.has_blocksize = options.has_blocksize;
    partition_options.blocksize = options.blocksize;
    std::vector<std::string> warnings;
    const std::vector<std::vector<std::string>> partitions =
        curator::partition_files(options.input_dir, partition_options, &warnings);
    for (const std::string& warning : warnings) {
        std::cerr << warning << '\n';
    }
    if (partitions.empty()) {
        throw std::invalid_argument("no input files found under " + options.input_dir);
    }
    make_directories(options.output_dir);

    RayRuntime runtime;
    runtime.start(options.ray_address);

    // One task per partition. The workers get absolute paths: a relative path would resolve against
    // each worker's own working directory, not the job's.
    std::vector<ray::ObjectRef<std::string>> futures;
    futures.reserve(partitions.size());
    for (std::size_t index = 0; index < partitions.size(); ++index) {
        char name[64];
        std::snprintf(name, sizeof name, "part-%05zu.jsonl", index);
        std::vector<std::string> inputs;
        for (const std::string& path : partitions[index]) {
            inputs.push_back(absolute_path(path));
        }
        futures.push_back(ray::Task(RunPartition)
                              .Remote(cpp_path, options.pipeline, inputs,
                                      absolute_path(join_path(options.output_dir, name)), env_pairs,
                                      options.verbose));
    }
    const std::vector<std::shared_ptr<std::string>> values = ray::Get(futures);
    runtime.stop();

    std::vector<PartitionResult> results;
    results.reserve(values.size());
    for (const auto& value : values) {
        results.push_back(parse_partition_result(*value));
    }

    std::size_t failures = 0;
    for (std::size_t index = 0; index < results.size(); ++index) {
        if (!results[index].ok) {
            ++failures;
            std::cerr << "FAILED " << curator::detail::py_repr_string_list(partitions[index]) << '\n'
                      << results[index].error << '\n';
        }
    }
    if (options.verbose) {
        for (std::size_t index = 0; index < results.size(); ++index) {
            if (results[index].ok) {
                std::cout << "curator_ray: " << curator::detail::py_repr_string_list(partitions[index])
                          << ": input rows " << results[index].rows_in << ", retained "
                          << results[index].rows_out << '\n';
            }
        }
    }
    if (failures > 0) {
        throw std::runtime_error(std::to_string(failures) + "/" + std::to_string(partitions.size()) +
                                 " partitions failed");
    }
    std::cout << "processed " << partitions.size() << " partitions -> " << options.output_dir << '\n';
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    Options options;
    try {
        options = parse_arguments(argc, argv);
    } catch (const UsageError& error) {
        std::cerr << kUsage << "\ncurator-ray-exec: error: " << error.what() << '\n';
        return 2;
    }
    try {
        return run(options);
    } catch (const std::exception& error) {
        std::cerr << "curator_ray: " << error.what() << '\n';
        return 1;
    }
}
