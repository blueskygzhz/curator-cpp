// Port of nemo_curator/utils/atomic_io.py (POSIX only: fsync, link, rename).

#include "curator/utils/atomic_io.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

namespace curator {
namespace {

std::string directory_of(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? std::string(".") : path.substr(0, slash == 0 ? 1 : slash);
}

void make_parent_directories(const std::string& path) {
    const std::string parent = directory_of(path);
    std::string partial;
    for (std::size_t i = 0; i < parent.size(); ++i) {
        partial.push_back(parent[i]);
        if (parent[i] == '/' && partial.size() > 1) {
            if (mkdir(partial.c_str(), 0755) != 0 && errno != EEXIST) {
                throw std::runtime_error("cannot create directory " + partial + ": " + std::strerror(errno));
            }
        }
    }
    if (mkdir(parent.c_str(), 0755) != 0 && errno != EEXIST) {
        throw std::runtime_error("cannot create directory " + parent + ": " + std::strerror(errno));
    }
}

void unlink_best_effort(const std::string& path) {
    if (unlink(path.c_str()) != 0 && errno != ENOENT) {
        // best effort, like upstream _unlink_best_effort
    }
}

// Creates a fsynced temporary file beside `path` holding `content` verbatim; returns its path (caller renames
// or links it).
std::string write_temp_file(const std::string& path, const std::string& content) {
    make_parent_directories(path);
    const std::string base = directory_of(path);
    const std::size_t slash = path.find_last_of('/');
    const std::string name = slash == std::string::npos ? path : path.substr(slash + 1);
    std::string tmpl = base + "/." + name + ".XXXXXX";
    std::vector<char> buffer(tmpl.begin(), tmpl.end());
    buffer.push_back('\0');
    const int fd = mkstemp(buffer.data());
    if (fd < 0) {
        throw std::runtime_error("cannot create temporary file beside " + path + ": " + std::strerror(errno));
    }
    const std::string tmp_path(buffer.data());
    std::size_t written = 0;
    while (written < content.size()) {
        const ssize_t n = write(fd, content.data() + written, content.size() - written);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            const int saved = errno;
            close(fd);
            unlink_best_effort(tmp_path);
            throw std::runtime_error("cannot write temporary file " + tmp_path + ": " + std::strerror(saved));
        }
        written += static_cast<std::size_t>(n);
    }
    if (fsync(fd) != 0) {
        const int saved = errno;
        close(fd);
        unlink_best_effort(tmp_path);
        throw std::runtime_error("cannot fsync temporary file " + tmp_path + ": " + std::strerror(saved));
    }
    close(fd);
    return tmp_path;
}

}  // namespace

void fsync_directory(const std::string& path) {
    int flags = O_RDONLY;
#ifdef O_DIRECTORY
    flags |= O_DIRECTORY;
#endif
    const int fd = open(path.c_str(), flags);
    if (fd < 0) {
        throw std::runtime_error("cannot open directory " + path + ": " + std::strerror(errno));
    }
    const int saved_errno = errno;
    const int result = fsync(fd);
    const int fsync_errno = errno;
    close(fd);
    errno = saved_errno;
    if (result != 0) {
        throw std::runtime_error("cannot fsync directory " + path + ": " + std::strerror(fsync_errno));
    }
}

void write_text_atomically(const std::string& path, const std::string& text) {
    const std::string tmp_path = write_temp_file(path, text);
    if (std::rename(tmp_path.c_str(), path.c_str()) != 0) {
        const int saved = errno;
        unlink_best_effort(tmp_path);
        throw std::runtime_error("cannot rename " + tmp_path + " to " + path + ": " + std::strerror(saved));
    }
    try {
        fsync_directory(directory_of(path));
    } catch (const std::exception&) {
        // best effort, like upstream _fsync_directory_best_effort
    }
}

void write_json_atomically(const std::string& path, const std::string& payload) {
    const std::string tmp_path = write_temp_file(path, payload + "\n");
    if (std::rename(tmp_path.c_str(), path.c_str()) != 0) {
        const int saved = errno;
        unlink_best_effort(tmp_path);
        throw std::runtime_error("cannot rename " + tmp_path + " to " + path + ": " + std::strerror(saved));
    }
    try {
        fsync_directory(directory_of(path));
    } catch (const std::exception&) {
        // best effort, like upstream _fsync_directory_best_effort
    }
}

bool write_json_atomically_if_absent(const std::string& path, const std::string& payload) {
    const std::string tmp_path = write_temp_file(path, payload + "\n");
    if (link(tmp_path.c_str(), path.c_str()) != 0) {
        const int saved = errno;
        unlink_best_effort(tmp_path);
        if (saved == EEXIST) {
            return false;
        }
        throw std::runtime_error("cannot link " + tmp_path + " to " + path + ": " + std::strerror(saved));
    }
    unlink_best_effort(tmp_path);
    try {
        fsync_directory(directory_of(path));
    } catch (const std::exception&) {
        // best effort
    }
    return true;
}

}  // namespace curator
