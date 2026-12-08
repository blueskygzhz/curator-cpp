// Ray worker for curator-ray-api: the remote task implementation, built as a
// shared library that Ray workers load through code_search_path. Each task runs
// one curator-cpp invocation over a partition of input files (one batch per
// partition, matching upstream FilePartitioningStage / JsonlReaderStage batching).

#include "ray_task.h"

#include <ray/api.h>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <stdexcept>

namespace {

long long count_lines(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    if (!in) {
        return -1;
    }
    long long count = 0;
    std::string line;
    while (std::getline(in, line)) {
        ++count;
    }
    return count;
}

std::string file_tail(const std::string& path, std::size_t max_bytes) {
    std::ifstream in(path.c_str(), std::ios::binary | std::ios::ate);
    if (!in) {
        return "";
    }
    const std::streamoff size = in.tellg();
    const std::streamoff start = size > static_cast<std::streamoff>(max_bytes)
                                     ? size - static_cast<std::streamoff>(max_bytes)
                                     : 0;
    in.seekg(start);
    std::string text(static_cast<std::size_t>(size - start), '\0');
    in.read(&text[0], size - start);
    return text;
}

}  // namespace

std::string ProcessPartition(std::vector<std::string> files, std::string output_file,
                             std::string cpp_path, std::vector<std::string> pipeline_args,
                             std::vector<std::pair<std::string, std::string>> env, bool verbose) {
    // Ensure the output directory exists.
    const std::string out_dir = output_file.substr(0, output_file.find_last_of('/'));
    if (!out_dir.empty()) {
        std::string partial;
        for (const char c : out_dir) {
            partial.push_back(c);
            if (c == '/' && partial.size() > 1) {
                mkdir(partial.c_str(), 0755);
            }
        }
        mkdir(out_dir.c_str(), 0755);
    }

    const std::string err_file = output_file + ".stderr";
    const int out_fd = open(output_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out_fd < 0) {
        return "ERR 1 cannot open output file: " + output_file;
    }
    const int err_fd = open(err_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (err_fd < 0) {
        close(out_fd);
        return "ERR 1 cannot open stderr capture: " + err_file;
    }

    std::vector<std::string> args;
    args.push_back(cpp_path);
    args.insert(args.end(), pipeline_args.begin(), pipeline_args.end());
    for (const auto& file : files) {
        args.push_back("--input");
        args.push_back(file);
    }
    std::vector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(&arg[0]);
    }
    argv.push_back(nullptr);

    const pid_t pid = fork();
    if (pid == 0) {
        // Executor-config env_vars are applied in the child before exec so they
        // cannot leak into the Ray worker process itself.
        for (const auto& var : env) {
            setenv(var.first.c_str(), var.second.c_str(), 1);
        }
        dup2(out_fd, STDOUT_FILENO);
        dup2(err_fd, STDERR_FILENO);
        close(out_fd);
        close(err_fd);
        execv(cpp_path.c_str(), argv.data());
        _exit(127);
    }
    close(out_fd);
    close(err_fd);
    if (pid < 0) {
        return "ERR 1 fork() failed";
    }
    int status = 0;
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {
    }

    std::ostringstream result;
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
        unlink(err_file.c_str());
        result << "OK";
        if (verbose) {
            long long rows_in = 0;
            for (const auto& file : files) {
                const long long n = count_lines(file);
                rows_in += n > 0 ? n : 0;
            }
            const long long rows_out = count_lines(output_file);
            result << " " << rows_in << " " << rows_out;
        }
        return result.str();
    }
    const int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    const std::string tail = file_tail(err_file, 2000);
    unlink(err_file.c_str());
    std::string detail = tail;
    for (char& c : detail) {
        if (c == '\n') {
            c = ' ';
        }
    }
    result << "ERR " << code << " " << detail;
    unlink(output_file.c_str());
    return result.str();
}

RAY_REMOTE(ProcessPartition);
