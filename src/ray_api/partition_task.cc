// RunPartition: one file partition of a curator-ray job, as a Ray task in libcurator-ray-worker.so.
// It is the C++ counterpart of executor.py's _run_partition: the curator-cpp CLI is executed
// directly (fork + execve, no shell), with stdout going to the partition's output file.

#include "partition_task.h"

#include <ray/api.h>

#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <vector>

extern char** environ;

namespace {

// The stderr tail the executor keeps: decode("utf-8", "replace")[-2000:], counted in characters.
std::string stderr_tail(const std::string& text) {
    std::size_t start = text.size();
    std::size_t characters = 0;
    while (start > 0) {
        --start;
        if ((static_cast<unsigned char>(text[start]) & 0xC0) != 0x80 && ++characters == 2000) {
            break;
        }
    }
    return text.substr(start);
}

std::string directory_of(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    if (slash == std::string::npos) {
        return ".";
    }
    return slash == 0 ? "/" : path.substr(0, slash);
}

// executor.py _count_lines: newline bytes in the file.
long long count_lines(const std::string& path) {
    FILE* handle = std::fopen(path.c_str(), "rb");
    if (handle == nullptr) {
        throw std::runtime_error("cannot open " + path + ": " + std::strerror(errno));
    }
    long long count = 0;
    char buffer[1 << 16];
    std::size_t got;
    while ((got = std::fread(buffer, 1, sizeof buffer, handle)) > 0) {
        for (std::size_t i = 0; i < got; ++i) {
            count += buffer[i] == '\n';
        }
    }
    std::fclose(handle);
    return count;
}

}  // namespace

void make_directories(const std::string& path) {
    std::string partial;
    for (std::size_t i = 0; i <= path.size(); ++i) {
        if (i == path.size() || path[i] == '/') {
            if (!partial.empty() && mkdir(partial.c_str(), 0777) != 0 && errno != EEXIST) {
                throw std::runtime_error("cannot create directory " + partial + ": " +
                                         std::strerror(errno));
            }
        }
        if (i < path.size()) {
            partial.push_back(path[i]);
        }
    }
}

std::string RunPartition(std::string cpp_path, std::vector<std::string> pipeline_args,
                         std::vector<std::string> partition, std::string output_file,
                         std::vector<std::string> env_pairs, bool verbose) {
    // env = dict(os.environ); env.update(env_vars)
    std::vector<std::string> env_entries;
    for (char** entry = environ; entry != nullptr && *entry != nullptr; ++entry) {
        env_entries.push_back(*entry);
    }
    for (std::size_t i = 0; i + 1 < env_pairs.size(); i += 2) {
        const std::string prefix = env_pairs[i] + "=";
        for (auto it = env_entries.begin(); it != env_entries.end();) {
            it = it->compare(0, prefix.size(), prefix) == 0 ? env_entries.erase(it) : it + 1;
        }
        env_entries.push_back(prefix + env_pairs[i + 1]);
    }

    make_directories(directory_of(output_file));
    long long rows_in = 0;
    if (verbose) {
        for (const std::string& path : partition) {
            rows_in += count_lines(path);
        }
    }

    // open(output_file, "wb"): the file exists (possibly empty) before curator-cpp runs.
    const int out_fd = open(output_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0666);
    if (out_fd < 0) {
        throw std::runtime_error("cannot open " + output_file + ": " + std::strerror(errno));
    }

    // cmd = [cpp_path, *pipeline_args, "--input", path, ...]
    std::vector<std::string> argv_entries;
    argv_entries.push_back(cpp_path);
    argv_entries.insert(argv_entries.end(), pipeline_args.begin(), pipeline_args.end());
    for (const std::string& path : partition) {
        argv_entries.push_back("--input");
        argv_entries.push_back(path);
    }
    std::vector<char*> argv;
    for (std::string& entry : argv_entries) {
        argv.push_back(&entry[0]);
    }
    argv.push_back(nullptr);
    std::vector<char*> envp;
    for (std::string& entry : env_entries) {
        envp.push_back(&entry[0]);
    }
    envp.push_back(nullptr);

    // Everything the child needs is built above: between fork and execve it makes only
    // async-signal-safe calls. Pipes: stderr capture, and a close-on-exec pipe that carries
    // errno back when execve fails.
    int err_pipe[2];
    int status_pipe[2];
    if (pipe2(err_pipe, O_CLOEXEC) != 0 || pipe2(status_pipe, O_CLOEXEC) != 0) {
        close(out_fd);
        throw std::runtime_error(std::string("pipe2 failed: ") + std::strerror(errno));
    }
    const long open_max = sysconf(_SC_OPEN_MAX);
    const int highest_fd = static_cast<int>(open_max > 0 && open_max < 65536 ? open_max : 65536);

    const pid_t pid = fork();
    if (pid < 0) {
        const int error = errno;
        close(out_fd);
        close(err_pipe[0]);
        close(err_pipe[1]);
        close(status_pipe[0]);
        close(status_pipe[1]);
        throw std::runtime_error(std::string("fork failed: ") + std::strerror(error));
    }
    if (pid == 0) {
        dup2(out_fd, STDOUT_FILENO);
        dup2(err_pipe[1], STDERR_FILENO);
        // subprocess.run(close_fds=True): the child inherits only stdin, stdout and stderr.
        for (int fd = STDERR_FILENO + 1; fd < highest_fd; ++fd) {
            if (fd != status_pipe[1]) {
                close(fd);
            }
        }
        signal(SIGPIPE, SIG_DFL);
        execve(cpp_path.c_str(), argv.data(), envp.data());
        const int error = errno;
        const ssize_t written = write(status_pipe[1], &error, sizeof error);
        (void)written;
        _exit(127);
    }

    close(out_fd);
    close(err_pipe[1]);
    close(status_pipe[1]);

    int exec_error = 0;
    ssize_t got = 0;
    do {
        got = read(status_pipe[0], &exec_error, sizeof exec_error);
    } while (got < 0 && errno == EINTR);
    close(status_pipe[0]);

    std::string stderr_text;
    char buffer[4096];
    for (;;) {
        const ssize_t n = read(err_pipe[0], buffer, sizeof buffer);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            break;
        }
        stderr_text.append(buffer, static_cast<std::size_t>(n));
    }
    close(err_pipe[0]);

    int status = 0;
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {
    }

    if (got == static_cast<ssize_t>(sizeof exec_error)) {
        throw std::runtime_error("cannot execute " + cpp_path + ": " + std::strerror(exec_error));
    }
    // proc.returncode != 0 (a signal death is a non-zero return code as well).
    if (!(WIFEXITED(status) && WEXITSTATUS(status) == 0)) {
        unlink(output_file.c_str());
        return "ERR\n" + stderr_tail(stderr_text);
    }
    const long long rows_out = verbose ? count_lines(output_file) : 0;
    return "OK\n" + std::to_string(rows_in) + "\n" + std::to_string(rows_out);
}

RAY_REMOTE(RunPartition);
