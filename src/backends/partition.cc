// File partitioning for the Ray backend (upstream FilePartitioningStage). No Ray
// dependency: this translation unit is part of the C++11 curator library.

#include "curator/backends/partition.h"

#include <sys/stat.h>

#include <algorithm>
#include <cstdlib>
#include <stdexcept>

namespace curator {
namespace {

long long file_size(const std::string& path) {
    struct stat info;
    return stat(path.c_str(), &info) == 0 ? static_cast<long long>(info.st_size) : 0;
}

}  // namespace

std::vector<std::vector<std::string>> partition_files_by_count(
    const std::vector<std::string>& files, std::size_t count) {
    if (count == 0) {
        throw std::invalid_argument("files_per_partition must be greater than 0");
    }
    std::vector<std::vector<std::string>> partitions;
    for (std::size_t i = 0; i < files.size(); i += count) {
        partitions.push_back(std::vector<std::string>(
            files.begin() + static_cast<std::ptrdiff_t>(i),
            files.begin() +
                static_cast<std::ptrdiff_t>(std::min(i + count, files.size()))));
    }
    return partitions;
}

std::vector<std::vector<std::string>> partition_files_by_size(std::vector<std::string> files,
                                                              long long blocksize) {
    if (blocksize <= 0) {
        throw std::invalid_argument("blocksize must be greater than 0");
    }
    // Smallest first, so the leftovers pack into the final partitions.
    std::sort(files.begin(), files.end(),
              [](const std::string& a, const std::string& b) {
                  const long long size_a = file_size(a);
                  const long long size_b = file_size(b);
                  return size_a != size_b ? size_a < size_b : a < b;
              });
    std::vector<std::vector<std::string>> partitions;
    std::vector<std::string> current;
    long long current_size = 0;
    for (const auto& path : files) {
        const long long size = file_size(path);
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

long long parse_blocksize(const std::string& text) {
    // Longest first: every shorter suffix is a tail of a longer one ("b" is a
    // suffix of "kib"), so ordering matters.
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
        if (lower.size() <= suffix.size() ||
            lower.compare(lower.size() - suffix.size(), suffix.size(), suffix) != 0) {
            continue;
        }
        // The remaining prefix must be numeric on its own: without this check
        // "1.5kib" would match the "b" entry with the prefix "1.5ki".
        const std::string number = lower.substr(0, lower.size() - suffix.size());
        bool numeric = !number.empty();
        for (const char c : number) {
            if (!((c >= '0' && c <= '9') || c == '.')) {
                numeric = false;
                break;
            }
        }
        if (numeric) {
            // Scale before truncating: "1.5kib" is 1536 bytes, not 1024.
            return static_cast<long long>(std::atof(number.c_str()) * entry.factor);
        }
    }
    return std::atoll(lower.c_str());
}

}  // namespace curator
