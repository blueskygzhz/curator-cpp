// Ports of the pure string logic of utils/file_utils.py.

#include "curator/utils/file_utils.h"

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <vector>

namespace curator {
namespace {


bool is_protocol_char(char c) {
    const unsigned char u = static_cast<unsigned char>(c);
    return (u >= 'a' && u <= 'z') || (u >= 'A' && u <= 'Z') || (u >= '0' && u <= '9') || c == '+' ||
           c == '.' || c == '-';
}

// pathlib.Path(path).stem for POSIX paths: final component minus its last suffix dot part.
std::string path_stem(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    const std::string name = slash == std::string::npos ? path : path.substr(slash + 1);
    const std::size_t dot = name.find_last_of('.');
    if (dot == std::string::npos || dot == 0) {
        return name;
    }
    return name.substr(0, dot);
}

std::string path_parent_name(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    if (slash == std::string::npos) {
        return "";
    }
    const std::string parent = path.substr(0, slash);
    if (parent.empty() || parent == "/") {
        return "";
    }
    const std::size_t inner = parent.find_last_of('/');
    return inner == std::string::npos ? parent : parent.substr(inner + 1);
}

std::string to_lower(std::string text) {
    for (char& c : text) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c + ('a' - 'A'));
        }
    }
    return text;
}

std::string posix_basename(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

}  // namespace

std::vector<std::string> get_default_file_extensions(const std::string& input_filetype) {
    if (input_filetype == "parquet") {
        return {".parquet"};
    }
    if (input_filetype == "jsonl") {
        return {".jsonl", ".json"};
    }
    if (input_filetype == "megatron") {
        return {".bin", ".idx"};
    }
    throw std::invalid_argument("Unsupported filetype: " + input_filetype);
}

std::vector<std::string> filter_files_by_extension(const std::vector<std::string>& files,
                                                   std::vector<std::string> keep_extensions) {
    std::vector<std::string> filtered;
    for (std::string& extension : keep_extensions) {
        if (extension.empty() || extension[0] != '.') {
            extension = "." + extension;
        }
    }
    for (const std::string& file : files) {
        for (const std::string& extension : keep_extensions) {
            if (file.size() >= extension.size() &&
                file.compare(file.size() - extension.size(), extension.size(), extension) == 0) {
                filtered.push_back(file);
                break;
            }
        }
    }
    return filtered;
}

std::pair<std::string, std::string> split_protocol(const std::string& path) {
    const std::size_t scheme = path.find("://");
    if (scheme == std::string::npos || scheme == 0) {
        return {"", path};
    }
    for (std::size_t i = 0; i < scheme; ++i) {
        if (!is_protocol_char(path[i])) {
            return {"", path};
        }
    }
    return {path.substr(0, scheme), path.substr(scheme + 3)};
}

std::string infer_dataset_name_from_path(const std::string& path, bool directory) {
    const auto protocol = split_protocol(path);
    const std::string pure_path = protocol.second;
    if (directory) {
        std::string trimmed = pure_path;
        while (!trimmed.empty() && trimmed.back() == '/') {
            trimmed.pop_back();
        }
        return to_lower(posix_basename(trimmed));
    }
    if (protocol.first.empty()) {
        const std::string parent = path_parent_name(path);
        if (!parent.empty() && parent != ".") {
            return to_lower(parent);
        }
        return to_lower(path_stem(path));
    }
    std::vector<std::string> parts;
    std::string trimmed = pure_path;
    while (!trimmed.empty() && trimmed.back() == '/') {
        trimmed.pop_back();
    }
    std::size_t start = 0;
    while (start <= trimmed.size()) {
        const std::size_t slash = trimmed.find('/', start);
        if (slash == std::string::npos) {
            parts.push_back(trimmed.substr(start));
            break;
        }
        parts.push_back(trimmed.substr(start, slash - start));
        start = slash + 1;
    }
    if (parts.size() <= 1) {
        return parts.empty() ? "" : parts[0];
    }
    return to_lower(parts.back());
}

long long parse_bytes_string_to_int(const std::string& raw) {
    std::string size = raw;
    size.erase(std::remove(size.begin(), size.end(), ' '), size.end());
    const bool has_digit = std::any_of(size.begin(), size.end(),
                                       [](char c) { return c >= '0' && c <= '9'; });
    if (!has_digit) {
        size = "1" + size;
    }
    std::size_t index = 0;
    for (std::size_t i = size.size(); i > 0; --i) {
        const char c = size[i - 1];
        const bool alpha = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
        if (!alpha) {
            index = i;
            break;
        }
        index = i - 1;
    }
    const std::string prefix = size.substr(0, index);
    const std::string suffix = size.substr(index);

    // Python float() accepts PEP 515 underscores between digits ("1_000"); strip the
    // legal ones and let strtod reject anything that remains.
    std::string numeric = prefix;
    {
        std::string stripped;
        stripped.reserve(numeric.size());
        for (std::size_t i = 0; i < numeric.size(); ++i) {
            const char c = numeric[i];
            if (c == '_' && i > 0 && i + 1 < numeric.size() &&
                numeric[i - 1] >= '0' && numeric[i - 1] <= '9' && numeric[i + 1] >= '0' &&
                numeric[i + 1] <= '9') {
                continue;
            }
            stripped.push_back(c);
        }
        numeric = stripped;
    }

    char* end = nullptr;
    const double n = std::strtod(numeric.c_str(), &end);
    if (end == nullptr || *end != '\0' || end == numeric.c_str()) {
        throw std::invalid_argument("Could not interpret '" + prefix + "' as a number");
    }
    static const std::pair<const char*, long long> units[] = {
        {"", 1},     {"b", 1},     {"kb", 1000LL},        {"mb", 1000000LL},
        {"gb", 1000000000LL},     {"tb", 1000000000000LL}, {"pb", 1000000000000000LL},
        {"kib", 1024LL},          {"mib", 1048576LL},      {"gib", 1073741824LL},
        {"tib", 1099511627776LL}, {"pib", 1125899906842624LL},
        {"k", 1000LL},            {"m", 1000000LL},        {"g", 1000000000LL},
        {"t", 1000000000000LL},   {"p", 1000000000000000LL},
        {"ki", 1024LL},           {"mi", 1048576LL},       {"gi", 1073741824LL},
        {"ti", 1099511627776LL},  {"pi", 1125899906842624LL},
    };
    const std::string lowered = to_lower(suffix);
    for (const auto& unit : units) {
        if (lowered == unit.first) {
            return static_cast<long long>(n * static_cast<double>(unit.second));
        }
    }
    throw std::invalid_argument("Could not interpret '" + suffix + "' as a byte unit");
}

long long parse_bytes_string_to_int(double size) { return static_cast<long long>(size); }


}  // namespace curator
