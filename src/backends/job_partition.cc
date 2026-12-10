// File partitioning for curator-ray jobs: a C++ port of tools/curator_ray/partitioning.py.
// No Ray dependency: this translation unit is part of the C++11 curator library.

#include "curator/backends/job_partition.h"

#include <dirent.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <stdexcept>
#include <utility>

#include "curator/stages/detail/fragments.h"

namespace curator {
namespace {

// partitioning.py DEFAULT_BLOCKSIZE: the per-partition safeguard, also the warning threshold.
const long long kSafeguardBytes = 512LL * 1024 * 1024;

std::string ascii_lower(std::string text) {
    for (char& c : text) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c - 'A' + 'a');
        }
    }
    return text;
}

bool ends_with(const std::string& text, const std::string& suffix) {
    return text.size() >= suffix.size() &&
           text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

// os.path.join(dir, name) for the names os.walk yields.
std::string join_path(const std::string& dir, const std::string& name) {
    if (dir.empty()) {
        return name;
    }
    if (dir.back() == '/') {
        return dir + name;
    }
    return dir + "/" + name;
}

bool is_python_space(char c) {
    const unsigned char u = static_cast<unsigned char>(c);
    return u == ' ' || u == '\t' || u == '\n' || u == '\r' || u == '\v' || u == '\f' ||
           (u >= 0x1c && u <= 0x1f);
}

// os.walk(root) for the job suffixes: os.walk does not descend into symlinked directories and
// never lists them, while a symlink to a file (or a broken link) is listed like a file.
void walk_for_job_files(const std::string& top, std::vector<std::string>* found) {
    DIR* handle = opendir(top.c_str());
    if (handle == nullptr) {
        return;  // os.walk ignores unreadable directories
    }
    std::vector<std::string> names;
    while (dirent* entry = readdir(handle)) {
        const std::string name = entry->d_name;
        if (name != "." && name != "..") {
            names.push_back(name);
        }
    }
    closedir(handle);
    for (const std::string& name : names) {
        const std::string path = join_path(top, name);
        struct stat info;
        const bool is_dir = stat(path.c_str(), &info) == 0 && S_ISDIR(info.st_mode);
        if (is_dir) {
            struct stat link_info;
            if (lstat(path.c_str(), &link_info) == 0 && S_ISLNK(link_info.st_mode)) {
                continue;
            }
            walk_for_job_files(path, found);
            continue;
        }
        const std::string lower = ascii_lower(name);
        if (ends_with(lower, ".jsonl") || ends_with(lower, ".json") ||
            ends_with(lower, ".parquet")) {
            found->push_back(path);
        }
    }
}

// os.path.getsize(path) for one path; a missing path raises like Python does.
long long file_size_of(const std::string& path) {
    struct stat info;
    if (stat(path.c_str(), &info) != 0) {
        const int error = errno;
        throw std::runtime_error("[Errno " + std::to_string(error) + "] " +
                                 std::string(std::strerror(error)) + ": " +
                                 detail::py_repr_string(path));
    }
    return static_cast<long long>(info.st_size);
}

// partitioning.py file_sizes(): (path, size) pairs in input order.
std::vector<std::pair<std::string, long long>> file_sizes(const std::vector<std::string>& paths) {
    std::vector<std::pair<std::string, long long>> sized;
    sized.reserve(paths.size());
    for (const std::string& path : paths) {
        sized.emplace_back(path, file_size_of(path));
    }
    return sized;
}

// Python float() on an already lower-cased, space-free string. CPython's grammar: an optional
// sign, then either inf/infinity/nan or digits with an optional fraction and exponent, where
// single underscores may separate digits.
bool parse_python_float(const std::string& text, double* value) {
    const std::size_t n = text.size();
    std::size_t i = 0;
    bool negative = false;
    if (i < n && (text[i] == '+' || text[i] == '-')) {
        negative = text[i] == '-';
        ++i;
    }
    const std::string rest = text.substr(i);
    if (rest == "inf" || rest == "infinity") {
        *value = negative ? -std::numeric_limits<double>::infinity()
                          : std::numeric_limits<double>::infinity();
        return true;
    }
    if (rest == "nan") {
        *value = std::numeric_limits<double>::quiet_NaN();
        return true;
    }

    std::string cleaned = negative ? "-" : "";
    const auto read_digits = [&]() {
        std::size_t count = 0;
        while (i < n) {
            const char c = text[i];
            if (c >= '0' && c <= '9') {
                cleaned.push_back(c);
                ++i;
                ++count;
            } else if (c == '_' && count > 0 && i + 1 < n && text[i + 1] >= '0' &&
                       text[i + 1] <= '9') {
                ++i;
            } else {
                break;
            }
        }
        return count;
    };
    const std::size_t integer_digits = read_digits();
    std::size_t fraction_digits = 0;
    if (i < n && text[i] == '.') {
        cleaned.push_back('.');
        ++i;
        fraction_digits = read_digits();
    }
    if (integer_digits + fraction_digits == 0) {
        return false;
    }
    if (i < n && (text[i] == 'e' || text[i] == 'E')) {
        cleaned.push_back('e');
        ++i;
        if (i < n && (text[i] == '+' || text[i] == '-')) {
            cleaned.push_back(text[i]);
            ++i;
        }
        if (read_digits() == 0) {
            return false;
        }
    }
    if (i != n) {
        return false;
    }
    *value = std::strtod(cleaned.c_str(), nullptr);
    return true;
}

// int(x) for a float x: truncates toward zero, with CPython's errors for NaN and infinity.
long long python_int_of_float(double value) {
    if (std::isnan(value)) {
        throw std::invalid_argument("cannot convert float NaN to integer");
    }
    if (std::isinf(value)) {
        throw std::overflow_error("cannot convert float infinity to integer");
    }
    // 2**63 as a double: anything at or beyond it does not fit a C long long.
    if (value >= 9223372036854775808.0 || value < -9223372036854775808.0) {
        throw std::overflow_error("Python int too large to convert to C long");
    }
    return static_cast<long long>(value);
}

double python_float_or_throw(const std::string& text) {
    double value = 0.0;
    if (!parse_python_float(text, &value)) {
        throw std::invalid_argument("could not convert string to float: " + detail::py_repr_string(text));
    }
    return value;
}

// partitioning.py split_files_as_per_blocksize(): greedy packing of size-sorted files.
std::vector<std::vector<std::string>> split_as_per_blocksize(
    const std::vector<std::pair<std::string, long long>>& sorted_files, long long blocksize) {
    std::vector<std::vector<std::string>> partitions;
    std::vector<std::string> current;
    long long current_size = 0;
    for (const auto& entry : sorted_files) {
        if (!current.empty() && current_size + entry.second > blocksize) {
            partitions.push_back(current);
            current.clear();
            current_size = 0;
        }
        current.push_back(entry.first);
        current_size += entry.second;
    }
    if (!current.empty()) {
        partitions.push_back(current);
    }
    return partitions;
}

}  // namespace

std::vector<std::string> list_job_files(const std::string& root) {
    std::vector<std::string> found;
    walk_for_job_files(root, &found);
    std::sort(found.begin(), found.end());
    return found;
}

long long parse_partition_blocksize(const std::string& value) {
    // str.strip().lower().replace(" ", "")
    std::size_t begin = 0;
    std::size_t end = value.size();
    while (begin < end && is_python_space(value[begin])) {
        ++begin;
    }
    while (end > begin && is_python_space(value[end - 1])) {
        --end;
    }
    std::string text;
    for (std::size_t i = begin; i < end; ++i) {
        if (value[i] != ' ') {
            text.push_back(value[i]);
        }
    }
    text = ascii_lower(text);

    // _SUFFIXES, tried longest first (sorted(..., key=len, reverse=True) keeps dict order
    // within a length): "kib" before "kb" before "b", so "1.5kib" is not read as "1.5ki" + "b".
    static const struct {
        const char* suffix;
        long long factor;
    } kSuffixes[] = {{"kib", 1024},
                     {"mib", 1024LL * 1024},
                     {"gib", 1024LL * 1024 * 1024},
                     {"kb", 1024},
                     {"mb", 1024LL * 1024},
                     {"gb", 1024LL * 1024 * 1024},
                     {"b", 1}};
    for (const auto& entry : kSuffixes) {
        const std::string suffix = entry.suffix;
        if (ends_with(text, suffix)) {
            const std::string number = text.substr(0, text.size() - suffix.size());
            const double scaled = python_float_or_throw(number) * static_cast<double>(entry.factor);
            return python_int_of_float(scaled);
        }
    }
    return python_int_of_float(python_float_or_throw(text));
}

std::vector<std::vector<std::string>> partition_files(const std::string& root,
                                                      const JobPartitionOptions& options,
                                                      std::vector<std::string>* warnings) {
    if (options.has_files_per_partition && options.has_blocksize) {
        throw std::invalid_argument("Both 'files_per_partition' and 'blocksize' were specified, "
                                    "but only one is allowed");
    }
    const std::vector<std::string> files = list_job_files(root);
    if (files.empty()) {
        return {};
    }

    std::vector<std::vector<std::string>> partitions;
    if (options.has_files_per_partition && options.files_per_partition != 0) {
        // Python range(0, n, count): a negative count yields no partitions at all.
        const long long count = options.files_per_partition;
        if (count > 0) {
            const std::size_t step = static_cast<std::size_t>(count);
            for (std::size_t i = 0; i < files.size(); i += step) {
                const std::size_t stop = std::min(i + step, files.size());
                partitions.emplace_back(files.begin() + static_cast<std::ptrdiff_t>(i),
                                        files.begin() + static_cast<std::ptrdiff_t>(stop));
            }
        }
    } else if (options.has_blocksize && !options.blocksize.empty()) {
        const long long blocksize = parse_partition_blocksize(options.blocksize);
        auto sized = file_sizes(files);
        // sorted(..., key=size) is stable: equal sizes keep their path order.
        std::stable_sort(sized.begin(), sized.end(),
                         [](const std::pair<std::string, long long>& a,
                            const std::pair<std::string, long long>& b) {
                             return a.second < b.second;
                         });
        partitions = split_as_per_blocksize(sized, blocksize);
    } else {
        for (const std::string& path : files) {
            partitions.push_back(std::vector<std::string>(1, path));
        }
    }

    // The per-partition safeguard. Python prints these to stderr; the caller does that.
    std::map<std::string, long long> sizes;
    for (const auto& entry : file_sizes(files)) {
        sizes[entry.first] = entry.second;
    }
    for (const auto& partition : partitions) {
        long long total = 0;
        for (const std::string& path : partition) {
            total += sizes[path];
        }
        if (total > kSafeguardBytes && warnings != nullptr) {
            warnings->push_back("curator_ray: file group exceeded the " +
                                std::to_string(kSafeguardBytes) + "-byte per-partition safeguard (" +
                                std::to_string(total) + " bytes): " +
                                detail::py_repr_string_list(partition));
        }
    }
    return partitions;
}

}  // namespace curator
