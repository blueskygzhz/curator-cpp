// Port of the pure pieces of upstream cosmos_xenna/pipelines/private/resources.py
// (cosmos-xenna v0.2.0).

#include "curator/third_party/cosmos_xenna/pipelines/private/resources.h"

#include <algorithm>
#include <cctype>
#include <stdexcept>

#include "curator/python_semantics.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace private_ {

namespace {

// Python repr() for a single-line string: single quotes unless the string contains a single
// quote and no double quote.
std::string py_repr_string(const std::string& text) {
    const bool has_single = text.find('\'') != std::string::npos;
    const bool has_double = text.find('"') != std::string::npos;
    const char quote = (has_single && !has_double) ? '"' : '\'';
    std::string out;
    out.push_back(quote);
    for (const char c : text) {
        if (c == quote || c == '\\') {
            out.push_back('\\');
            out.push_back(c);
        } else if (c == '\n') {
            out += "\\n";
        } else if (c == '\r') {
            out += "\\r";
        } else if (c == '\t') {
            out += "\\t";
        } else if (static_cast<unsigned char>(c) < 0x20 || static_cast<unsigned char>(c) == 0x7f) {
            const char* hex = "0123456789abcdef";
            out += "\\x";
            out.push_back(hex[(c >> 4) & 0xf]);
            out.push_back(hex[c & 0xf]);
        } else {
            out.push_back(c);
        }
    }
    out.push_back(quote);
    return out;
}

std::string strip_python_whitespace(const std::string& text) {
    std::size_t begin = 0;
    std::size_t end = text.size();
    while (begin < end) {
        std::size_t i = begin;
        const unsigned cp = next_utf8_code_point(text, i);
        if (!is_python_whitespace(cp)) {
            break;
        }
        begin = i;
    }
    while (end > begin) {
        // Re-decode the last code point.
        std::size_t last = end - 1;
        while (last > begin && (static_cast<unsigned char>(text[last]) & 0xc0) == 0x80) {
            --last;
        }
        std::size_t i = last;
        const unsigned cp = next_utf8_code_point(text, i);
        if (i != end || !is_python_whitespace(cp)) {
            break;
        }
        end = last;
    }
    return text.substr(begin, end - begin);
}

bool is_hex_digit(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

// Parses `text` with Python int(text, 16) semantics (whitespace, sign, "0x" prefix, PEP 515
// underscores). On success returns the significant (zero-stripped) lowercase hex digits.
bool parse_python_hex(const std::string& text, std::string* digits_out) {
    std::size_t i = 0;
    while (i < text.size()) {
        std::size_t j = i;
        const unsigned cp = next_utf8_code_point(text, j);
        if (!is_python_whitespace(cp)) {
            break;
        }
        i = j;
    }
    bool negative = false;
    if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
        negative = text[i] == '-';
        ++i;
    }
    if (i + 1 < text.size() && text[i] == '0' && (text[i + 1] == 'x' || text[i + 1] == 'X')) {
        i += 2;
    }
    std::string digits;
    bool prev_digit = false;
    bool any_digit = false;
    for (; i < text.size(); ++i) {
        const char c = text[i];
        if (is_hex_digit(c)) {
            digits.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
            prev_digit = true;
            any_digit = true;
        } else if (c == '_') {
            if (!prev_digit) {
                return false;
            }
            prev_digit = false;
        } else {
            break;
        }
    }
    if (!any_digit || !prev_digit) {
        return false;
    }
    while (i < text.size()) {
        std::size_t j = i;
        const unsigned cp = next_utf8_code_point(text, j);
        if (!is_python_whitespace(cp)) {
            break;
        }
        i = j;
    }
    if (i != text.size() || negative) {
        // Negative values always fail the UUID range check 0 <= int < 1 << 128.
        return false;
    }
    const std::size_t first_significant = digits.find_first_not_of('0');
    if (first_significant == std::string::npos) {
        digits_out->clear();
    } else {
        *digits_out = digits.substr(first_significant);
    }
    return true;
}

}  // namespace

Uuid parse_python_uuid(const std::string& text) {
    Uuid out;
    // uuid.UUID(): remove "urn:"/"uuid:" anywhere, strip braces, drop hyphens when the length
    // is not already 32, then parse with int(hex, 16) and range-check to 128 bits.
    std::string hex = text;
    for (const std::string prefix : {std::string("urn:"), std::string("uuid:")}) {
        std::string replaced;
        for (std::size_t i = 0; i < hex.size();) {
            if (hex.compare(i, prefix.size(), prefix) == 0) {
                i += prefix.size();
            } else {
                replaced.push_back(hex[i++]);
            }
        }
        hex = replaced;
    }
    std::size_t begin = 0;
    std::size_t end = hex.size();
    while (begin < end && (hex[begin] == '{' || hex[begin] == '}')) {
        ++begin;
    }
    while (end > begin && (hex[end - 1] == '{' || hex[end - 1] == '}')) {
        --end;
    }
    hex = hex.substr(begin, end - begin);
    if (hex.size() != 32) {
        std::string without_dashes;
        for (const char c : hex) {
            if (c != '-') {
                without_dashes.push_back(c);
            }
        }
        hex = without_dashes;
    }
    if (hex.size() != 32) {
        return out;
    }
    std::string digits;
    if (!parse_python_hex(hex, &digits) || digits.size() > 32) {
        return out;
    }
    digits.insert(digits.begin(), 32 - digits.size(), '0');
    out.valid = true;
    out.canonical = digits.substr(0, 8) + "-" + digits.substr(8, 4) + "-" + digits.substr(12, 4) +
                    "-" + digits.substr(16, 4) + "-" + digits.substr(20, 12);
    return out;
}

bool parse_visible_cuda_devices(const std::string* cuda_visible_devices,
                                std::vector<VisibleDevice>* out) {
    out->clear();
    if (cuda_visible_devices == nullptr) {
        return false;
    }
    std::vector<std::string> tokens;
    std::string current;
    for (const char c : *cuda_visible_devices) {
        if (c == ',') {
            const std::string stripped = strip_python_whitespace(current);
            if (!stripped.empty()) {
                tokens.push_back(stripped);
            }
            current.clear();
        } else {
            current.push_back(c);
        }
    }
    const std::string stripped = strip_python_whitespace(current);
    if (!stripped.empty()) {
        tokens.push_back(stripped);
    }
    for (const std::string& tok : tokens) {
        long long index = 0;
        if (parse_python_int(tok.c_str(), &index)) {
            VisibleDevice device;
            device.kind = VisibleDevice::kIndex;
            device.index = index;
            out->push_back(device);
            continue;
        }
        std::string tok_norm = tok;
        const std::string lowered = python_lower(tok_norm);
        if (lowered.size() >= 4 && lowered.compare(0, 4, "gpu-") == 0) {
            tok_norm = tok_norm.substr(4);
        }
        const Uuid uuid = parse_python_uuid(tok_norm);
        if (uuid.valid) {
            VisibleDevice device;
            device.kind = VisibleDevice::kUuid;
            device.uuid = uuid;
            out->push_back(device);
            continue;
        }
        if (tok_norm.empty()) {
            throw std::invalid_argument("Invalid CUDA_VISIBLE_DEVICES token: " + tok);
        }
        VisibleDevice device;
        device.kind = VisibleDevice::kPrefix;
        device.prefix = tok_norm;
        out->push_back(device);
    }
    return true;
}

std::vector<GpuInfo> filter_gpus_by_cuda_visible_devices(std::vector<GpuInfo> gpus,
                                                         const std::string* cuda_visible_devices) {
    std::vector<VisibleDevice> parsed;
    if (!parse_visible_cuda_devices(cuda_visible_devices, &parsed)) {
        return gpus;
    }
    std::vector<long long> allowed_indices;
    std::vector<std::string> allowed_full_uuids;
    std::vector<std::string> allowed_prefixes;
    for (const VisibleDevice& device : parsed) {
        if (device.kind == VisibleDevice::kIndex) {
            allowed_indices.push_back(device.index);
        } else if (device.kind == VisibleDevice::kUuid) {
            allowed_full_uuids.push_back(device.uuid.canonical);
        } else {
            allowed_prefixes.push_back(device.prefix);
        }
    }
    std::vector<GpuInfo> filtered;
    for (const GpuInfo& gpu : gpus) {
        const auto index_it =
            std::find(allowed_indices.begin(), allowed_indices.end(), gpu.index);
        if (index_it != allowed_indices.end()) {
            filtered.push_back(gpu);
            continue;
        }
        if (gpu.uuid.valid) {
            const auto uuid_it =
                std::find(allowed_full_uuids.begin(), allowed_full_uuids.end(), gpu.uuid.canonical);
            if (uuid_it != allowed_full_uuids.end()) {
                filtered.push_back(gpu);
                continue;
            }
            bool prefixed = false;
            for (const std::string& prefix : allowed_prefixes) {
                if (gpu.uuid.canonical.compare(0, prefix.size(), prefix) == 0) {
                    prefixed = true;
                    break;
                }
            }
            if (prefixed) {
                filtered.push_back(gpu);
            }
        }
    }
    return filtered;
}

std::vector<GpuInfo> get_gpus(const ResourceInfoFromRay& from_ray,
                              const ResourceInfoFromNode& from_node) {
    std::vector<GpuInfo> detected = from_node.gpus;
    std::stable_sort(detected.begin(), detected.end(),
                     [](const GpuInfo& a, const GpuInfo& b) { return a.index < b.index; });
    if (from_ray.has_gpus && from_ray.gpus >= 0) {
        const long long ray_gpu_count = static_cast<long long>(from_ray.gpus);
        if (static_cast<long long>(detected.size()) > ray_gpu_count) {
            detected.resize(static_cast<std::size_t>(ray_gpu_count));
        }
    }
    return detected;
}

long long get_cpu_count(const ResourceInfoFromRay& from_ray, const ResourceInfoFromNode& from_node) {
    if (from_ray.has_cpus && from_ray.cpus_is_float && from_ray.cpus > 0) {
        return static_cast<long long>(from_ray.cpus);
    }
    return from_node.cpus;
}

PoolOfResources pool_add(const PoolOfResources& a, const PoolOfResources& b) {
    PoolOfResources out;
    out.cpus = a.cpus + b.cpus;
    out.gpus = a.gpus + b.gpus;
    return out;
}

PoolOfResources pool_multiply_by(const PoolOfResources& pool, long long factor) {
    PoolOfResources out;
    out.cpus = pool.cpus * static_cast<double>(factor);
    out.gpus = pool.gpus * static_cast<double>(factor);
    return out;
}

std::vector<std::pair<std::string, double>> resources_to_dict(const Resources& resources) {
    return {{"cpu", resources.cpus}, {"gpu", resources.gpus}};
}

PoolOfResources resources_to_pool(const Resources& resources) {
    PoolOfResources pool;
    pool.cpus = resources.cpus;
    pool.gpus = resources.gpus;
    return pool;
}

PoolOfResources cluster_total_pool(const ClusterResources& cluster) {
    PoolOfResources pool;
    for (const auto& entry : cluster.nodes) {
        pool.cpus += entry.second.total_cpus;
        pool.gpus += static_cast<double>(entry.second.gpus.size());
    }
    return pool;
}

std::size_t cluster_num_nodes(const ClusterResources& cluster) {
    return cluster.nodes.size();
}

namespace {

long long env_int(const std::vector<std::pair<std::string, std::string>>& env_vars,
                  const std::string& key) {
    const auto it = std::find_if(env_vars.begin(), env_vars.end(),
                                 [&](const std::pair<std::string, std::string>& entry) {
                                     return entry.first == key;
                                 });
    if (it == env_vars.end()) {
        throw std::out_of_range(py_repr_string(key));
    }
    long long value = 0;
    if (!parse_python_int(it->second.c_str(), &value)) {
        throw std::invalid_argument("invalid literal for int() with base 10: " +
                                    py_repr_string(it->second));
    }
    return value;
}

}  // namespace

DistributedExecutionParams distributed_execution_params_from_env(
    const std::vector<std::pair<std::string, std::string>>& env_vars) {
    DistributedExecutionParams params;
    params.rank = env_int(env_vars, "RANK");
    params.world_size = env_int(env_vars, "WORLD_SIZE");
    params.local_rank = env_int(env_vars, "LOCAL_RANK");
    const auto addr = std::find_if(env_vars.begin(), env_vars.end(),
                                   [](const std::pair<std::string, std::string>& entry) {
                                       return entry.first == "MASTER_ADDR";
                                   });
    if (addr == env_vars.end()) {
        throw std::out_of_range(py_repr_string("MASTER_ADDR"));
    }
    params.master_addr = addr->second;
    params.master_port = env_int(env_vars, "MASTER_PORT");
    return params;
}

std::vector<std::pair<std::string, std::string>> distributed_execution_params_to_env(
    const DistributedExecutionParams& params) {
    return {{"RANK", std::to_string(params.rank)},
            {"WORLD_SIZE", std::to_string(params.world_size)},
            {"LOCAL_RANK", std::to_string(params.local_rank)},
            {"MASTER_ADDR", params.master_addr},
            {"MASTER_PORT", std::to_string(params.master_port)}};
}

WorkerMetadata worker_metadata_make_dummy() {
    WorkerMetadata metadata;
    metadata.worker_id = "debug_worker";
    metadata.worker_group_id = "debug_worker_group";
    metadata.allocation.node = "debug_node";
    metadata.allocation.cpus = 1.0;
    metadata.should_set_cuda_visible_devices = false;
    return metadata;
}

bool worker_metadata_distributed_execution_params(const WorkerMetadata& metadata,
                                                  DistributedExecutionParams* out) {
    if (!metadata.has_rank || !metadata.has_world_size || !metadata.has_local_rank ||
        !metadata.has_rendevous_params) {
        return false;
    }
    out->rank = metadata.rank;
    out->world_size = metadata.world_size;
    out->local_rank = metadata.local_rank;
    out->master_addr = metadata.rendevous_params.master_addr;
    out->master_port = metadata.rendevous_params.master_port;
    return true;
}

}  // namespace private_
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
