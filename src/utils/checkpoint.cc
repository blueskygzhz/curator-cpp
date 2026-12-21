#include "curator/utils/checkpoint.h"

#include "curator/utils/atomic_io.h"
#include "curator/utils/json_value.h"
#include "detail/sha256.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

std::string json_quote(const std::string& text) {
    return dump_json_value(JsonValue::string(text), false);
}

std::string join_path(const std::string& base, const std::string& name) {
    if (base.empty()) {
        return name;
    }
    if (base[base.size() - 1] == '/') {
        return base + name;
    }
    return base + "/" + name;
}

bool is_file(const std::string& path) {
    struct stat info;
    return stat(path.c_str(), &info) == 0 && S_ISREG(info.st_mode);
}

bool is_directory(const std::string& path) {
    struct stat info;
    return stat(path.c_str(), &info) == 0 && S_ISDIR(info.st_mode);
}

std::string read_text(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    if (!in) {
        throw std::invalid_argument("cannot read file: " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

std::string directory_of(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? std::string(".") : path.substr(0, slash == 0 ? 1 : slash);
}

// Python Path(...).absolute(): relative to the current working directory.
std::string absolute_path(const std::string& path) {
    if (!path.empty() && path[0] == '/') {
        return path;
    }
    char buffer[4096];
    if (getcwd(buffer, sizeof buffer) == nullptr) {
        throw std::runtime_error("cannot resolve absolute path: " + std::string(std::strerror(errno)));
    }
    if (path.empty()) {
        return buffer;
    }
    return join_path(buffer, path);
}

// Temporary-file randomness for attempt-scoped failed-task directories (uuid4().hex).
std::string random_hex_32() {
    unsigned char bytes[16];
    bool ok = false;
    std::ifstream urandom("/dev/urandom", std::ios::binary);
    if (urandom.read(reinterpret_cast<char*>(bytes), sizeof bytes)) {
        ok = true;
    }
    if (!ok) {
        for (std::size_t i = 0; i < sizeof bytes; ++i) {
            bytes[i] = static_cast<unsigned char>(std::rand() & 0xff);
        }
    }
    static const char* digits = "0123456789abcdef";
    std::string out;
    for (std::size_t i = 0; i < sizeof bytes; ++i) {
        out.push_back(digits[bytes[i] >> 4]);
        out.push_back(digits[bytes[i] & 0xf]);
    }
    return out;
}

std::string env_or_empty(const char* name) {
    const char* value = std::getenv(name);
    return value == nullptr ? std::string() : std::string(value);
}

std::string configure_failed_task_dir(const std::string& default_dir) {
    const std::string existing = env_or_empty(kFailedTasksDirEnvVar);
    if (!existing.empty()) {
        return existing;
    }
    const std::string manifest_dir = absolute_path(default_dir);
    setenv(kFailedTasksDirEnvVar, manifest_dir.c_str(), 1);
    return manifest_dir;
}

// Python json.dumps(mapping, sort_keys=True, separators=(",", ":")) for the sorted-key digest.
std::string compact_sorted_json(const JsonValue& value) {
    return dump_json_value(value, false);
}

std::string mapping_digest(const JsonValue& identity) {
    const std::string encoded = compact_sorted_json(identity);
    const std::string digest = detail::sha256_hex(encoded);
    return digest.substr(0, 16);
}

JsonValue parse_object_argument(const std::string& json, const std::string& what) {
    if (json.empty()) {
        return JsonValue::object(std::map<std::string, JsonValue>());
    }
    JsonValue value = parse_json_value(json);
    if (value.type() != JsonValue::kObject) {
        throw std::invalid_argument(what + " must be a JSON object");
    }
    return value;
}

// The manifest payload as an ordered map -> JsonValue object (sorted keys on dump).
std::string manifest_payload(const JsonValue& identity, const JsonValue& metadata, bool flatten_identity,
                             bool flatten_metadata, const JsonValue& extra) {
    std::map<std::string, JsonValue> payload;
    if (flatten_identity) {
        for (const auto& entry : identity.as_object()) {
            payload[entry.first] = entry.second;
        }
    } else if (!identity.as_object().empty()) {
        payload["identity"] = identity;
    }
    if (!metadata.as_object().empty()) {
        if (flatten_metadata) {
            for (const auto& entry : metadata.as_object()) {
                payload[entry.first] = entry.second;
            }
        } else {
            payload["metadata"] = metadata;
        }
    }
    if (!extra.is_null()) {
        for (const auto& entry : extra.as_object()) {
            payload[entry.first] = entry.second;
        }
    }
    payload["status"] = JsonValue::string("completed");
    return dump_json_value(JsonValue::object(payload), false);
}

// Read and validate one manifest file; returns its payload text.
std::string read_manifest_payload(const std::string& path) {
    std::string text;
    try {
        text = read_text(path);
    } catch (const std::exception& error) {
        throw std::invalid_argument("Failed to read completion manifest " + path + ": " + error.what());
    }
    JsonValue payload;
    try {
        payload = parse_json_value(text);
    } catch (const std::exception& error) {
        throw std::invalid_argument("Failed to read completion manifest " + path + ": " + error.what());
    }
    if (payload.type() != JsonValue::kObject) {
        throw std::invalid_argument("Completion manifest must contain a JSON object: " + path);
    }
    const auto& object = payload.as_object();
    const auto status_it = object.find("status");
    if (status_it == object.end() || !status_it->second.is_string()) {
        throw std::invalid_argument("Completion manifest must contain a string status: " + path);
    }
    if (status_it->second.as_string() != "completed") {
        throw std::invalid_argument("Completion manifest must have status 'completed': " + path);
    }
    return text;
}

long long manifest_int_field(const JsonValue& payload, const std::string& path, const std::string& field) {
    const auto& object = payload.as_object();
    const auto it = object.find(field);
    if (it == object.end() || !it->second.is_int()) {
        throw std::invalid_argument("Slurm array manifest " + path + " must contain an integer " + field);
    }
    return it->second.as_int();
}

std::string slurm_completion_dir(const std::string& checkpoint_path) {
    return absolute_path(join_path(join_path(checkpoint_path, kMetadataDirname),
                                   kSlurmArrayCompletionDirname));
}

// Returns true when run.json exists and stores its payload.
bool read_slurm_run_config(const std::string& checkpoint_path, JsonValue* payload, std::string* path) {
    const std::string config_file = join_path(slurm_completion_dir(checkpoint_path), kSlurmArrayRunConfigFilename);
    if (!is_file(config_file)) {
        return false;
    }
    JsonValue parsed;
    try {
        parsed = parse_json_value(read_text(config_file));
    } catch (const std::exception& error) {
        throw std::invalid_argument("Failed to read Slurm array run configuration " + config_file + ": " +
                                    error.what());
    }
    if (parsed.type() != JsonValue::kObject) {
        throw std::invalid_argument("Slurm array run configuration must contain a JSON object: " + config_file);
    }
    *payload = parsed;
    if (path != nullptr) {
        *path = config_file;
    }
    return true;
}

void ensure_slurm_run_config(const std::string& checkpoint_path, long long total_shards,
                             long long minimum_shard_index, JsonValue* existing_config) {
    JsonValue existing;
    std::string config_file;
    if (read_slurm_run_config(checkpoint_path, &existing, &config_file)) {
        const auto& object = existing.as_object();
        const auto total_it = object.find("total_shards");
        const auto min_it = object.find("minimum_shard_index");
        if (total_it == object.end() || min_it == object.end() || !total_it->second.is_int() ||
            !min_it->second.is_int() || total_it->second.as_int() != total_shards ||
            min_it->second.as_int() != minimum_shard_index) {
            throw std::invalid_argument(
                "Slurm array run configuration at " + config_file + " is " + dump_json_value(existing, false) +
                ", expected {\"minimum_shard_index\":" + std::to_string(minimum_shard_index) +
                ",\"total_shards\":" + std::to_string(total_shards) +
                "}; use a separate checkpoint path for each logical run");
        }
        if (existing_config != nullptr) {
            *existing_config = existing;
        }
        return;
    }
    std::map<std::string, JsonValue> expected;
    expected["minimum_shard_index"] = JsonValue::integer(minimum_shard_index);
    expected["total_shards"] = JsonValue::integer(total_shards);
    const JsonValue expected_value = JsonValue::object(expected);
    const std::string file_path = join_path(join_path(join_path(checkpoint_path, kMetadataDirname),
                                                      kSlurmArrayCompletionDirname),
                                            kSlurmArrayRunConfigFilename);
    if (write_json_atomically_if_absent(file_path, dump_json_value(expected_value, false))) {
        if (existing_config != nullptr) {
            *existing_config = expected_value;
        }
        return;
    }
    // Another writer created it concurrently: validate what is there now.
    if (!read_slurm_run_config(checkpoint_path, &existing, &config_file)) {
        throw std::runtime_error("Slurm array run configuration disappeared while initializing " + file_path);
    }
    const auto& object = existing.as_object();
    const auto total_it = object.find("total_shards");
    const auto min_it = object.find("minimum_shard_index");
    if (total_it == object.end() || min_it == object.end() || !total_it->second.is_int() ||
        !min_it->second.is_int() || total_it->second.as_int() != total_shards ||
        min_it->second.as_int() != minimum_shard_index) {
        throw std::invalid_argument(
            "Slurm array run configuration at " + config_file + " is " + dump_json_value(existing, false) +
            ", expected {\"minimum_shard_index\":" + std::to_string(minimum_shard_index) +
            ",\"total_shards\":" + std::to_string(total_shards) +
            "}; use a separate checkpoint path for each logical run");
    }
    if (existing_config != nullptr) {
        *existing_config = existing;
    }
}

}  // namespace

void make_directories(const std::string& path) {
    if (path.empty()) {
        return;
    }
    std::string partial;
    for (std::size_t i = 0; i < path.size(); ++i) {
        partial.push_back(path[i]);
        if (path[i] == '/' && partial.size() > 1) {
            if (mkdir(partial.c_str(), 0755) != 0 && errno != EEXIST) {
                throw std::runtime_error("cannot create directory " + partial + ": " + std::strerror(errno));
            }
        }
    }
    if (mkdir(path.c_str(), 0755) != 0 && errno != EEXIST) {
        throw std::runtime_error("cannot create directory " + path + ": " + std::strerror(errno));
    }
}

// --- failed_task_markers ------------------------------------------------------------------

std::string configure_failed_task_manifest_dir(const std::string& checkpoint_path) {
    std::string default_dir = join_path(checkpoint_path, kMetadataDirname);
    default_dir = join_path(default_dir, ".failed_tasks");
    default_dir = join_path(default_dir, "local_attempt_" + random_hex_32());
    return configure_failed_task_dir(default_dir);
}

std::string configure_slurm_array_failed_task_manifest_dir(const std::string& checkpoint_path,
                                                           long long shard_index) {
    const std::string job_id = getenv("SLURM_JOB_ID") != nullptr
                                   ? env_or_empty("SLURM_JOB_ID")
                                   : "local_" + std::to_string(static_cast<long long>(getpid()));
    const std::string array_task_id = getenv("SLURM_ARRAY_TASK_ID") != nullptr
                                          ? env_or_empty("SLURM_ARRAY_TASK_ID")
                                          : "local";
    const std::string restart_count = getenv("SLURM_RESTART_COUNT") != nullptr
                                          ? env_or_empty("SLURM_RESTART_COUNT")
                                          : "0";
    std::string dir = join_path(checkpoint_path, kMetadataDirname);
    dir = join_path(dir, ".failed_tasks");
    dir = join_path(dir, "slurm_job_" + job_id);
    dir = join_path(dir, "array_task_" + array_task_id);
    dir = join_path(dir, "restart_" + restart_count);
    dir = join_path(dir, "shard_" + std::to_string(shard_index));
    return configure_failed_task_dir(dir);
}

void record_failed_tasks() {
    const std::string manifest_dir = env_or_empty(kFailedTasksDirEnvVar);
    if (manifest_dir.empty()) {
        return;
    }
    const std::string manifest_path = join_path(manifest_dir, kFailedTaskManifestFilename);
    if (is_file(manifest_path)) {
        return;
    }
    make_directories(manifest_dir);
    std::ofstream out(manifest_path.c_str(), std::ios::binary);
    if (!out) {
        throw std::runtime_error("cannot create failed task manifest: " + manifest_path);
    }
    out.flush();
    if (!out) {
        throw std::runtime_error("cannot write failed task manifest: " + manifest_path);
    }
}

bool failed_task_manifest_exists(const std::string& manifest_dir) {
    if (manifest_dir.empty()) {
        return false;
    }
    return is_file(join_path(manifest_dir, kFailedTaskManifestFilename));
}

bool failed_task_manifest_exists() {
    return failed_task_manifest_exists(env_or_empty(kFailedTasksDirEnvVar));
}

// --- completion manifests -----------------------------------------------------------------

std::string safe_token(const std::string& value) {
    std::string out;
    for (const char c : value) {
        const bool alnum = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9');
        out.push_back((alnum || c == '.' || c == '_' || c == '-') ? c : '_');
    }
    return out;
}

std::vector<CompletionManifestRecord> read_completion_manifests(const std::string& checkpoint_path,
                                                                const std::string& namespace_name,
                                                                const std::string& completion_dirname) {
    const std::string resolved_dirname =
        completion_dirname.empty() ? "." + safe_token(namespace_name) + "_completion" : completion_dirname;
    const std::string manifest_dir =
        absolute_path(join_path(join_path(checkpoint_path, kMetadataDirname), resolved_dirname));
    std::vector<CompletionManifestRecord> records;
    if (!is_directory(manifest_dir)) {
        return records;
    }
    const std::string prefix = "completed_" + safe_token(namespace_name) + "_";
    DIR* handle = opendir(manifest_dir.c_str());
    if (handle == nullptr) {
        return records;
    }
    std::vector<std::string> names;
    while (dirent* entry = readdir(handle)) {
        const std::string name = entry->d_name;
        if (name.size() < prefix.size() + 5 || name.compare(0, prefix.size(), prefix) != 0 ||
            name.compare(name.size() - 5, 5, ".json") != 0) {
            continue;
        }
        names.push_back(name);
    }
    closedir(handle);
    std::sort(names.begin(), names.end());
    for (const std::string& name : names) {
        const std::string path = join_path(manifest_dir, name);
        if (!is_file(path)) {
            continue;
        }
        CompletionManifestRecord record;
        record.path = path;
        record.payload_json = read_manifest_payload(path);
        records.push_back(record);
    }
    return records;
}

CompletionManifest::CompletionManifest(std::string checkpoint_path, std::string namespace_name,
                                       std::string identity_json, std::string metadata_json,
                                       std::string completion_dirname, bool enabled, bool flatten_identity,
                                       bool flatten_metadata)
    : checkpoint_path_(std::move(checkpoint_path)),
      namespace_name_(std::move(namespace_name)),
      identity_json_(std::move(identity_json)),
      metadata_json_(std::move(metadata_json)),
      completion_dirname_(std::move(completion_dirname)),
      enabled_(enabled),
      flatten_identity_(flatten_identity),
      flatten_metadata_(flatten_metadata) {}

std::string CompletionManifest::manifest_dir() const {
    const std::string resolved =
        completion_dirname_.empty() ? "." + safe_token(namespace_name_) + "_completion" : completion_dirname_;
    return absolute_path(join_path(join_path(checkpoint_path_, kMetadataDirname), resolved));
}

std::string CompletionManifest::filename_prefix() const {
    const JsonValue identity = parse_object_argument(identity_json_, "manifest identity");
    return "completed_" + safe_token(namespace_name_) + "_" + mapping_digest(identity);
}

std::string CompletionManifest::mark_completed(const std::string& extra_json) {
    if (!enabled_) {
        return std::string();
    }
    if (manifest_file_.empty()) {
        manifest_file_ = join_path(manifest_dir(), filename_prefix() + ".json");
    }
    const JsonValue identity = parse_object_argument(identity_json_, "manifest identity");
    const JsonValue metadata = parse_object_argument(metadata_json_, "manifest metadata");
    const JsonValue extra = parse_object_argument(extra_json, "manifest extra");
    write_json_atomically(manifest_file_, manifest_payload(identity, metadata, flatten_identity_,
                                                           flatten_metadata_, extra));
    return manifest_file_;
}

// --- slurm array checkpoint helpers -------------------------------------------------------

CompletionManifest* build_slurm_array_completion_manifest(const std::string& checkpoint_path,
                                                          long long shard_index, long long total_shards,
                                                          long long minimum_shard_index) {
    if (checkpoint_path.empty()) {
        return nullptr;
    }
    if (total_shards <= 0) {
        throw std::invalid_argument("total_shards must be greater than 0, got " +
                                    std::to_string(total_shards));
    }
    if (minimum_shard_index < 0) {
        throw std::invalid_argument("minimum_shard_index must be non-negative, got " +
                                    std::to_string(minimum_shard_index));
    }
    if (shard_index < 0) {
        throw std::invalid_argument("shard_index must be non-negative, got " + std::to_string(shard_index));
    }
    const long long maximum_shard_index = minimum_shard_index + total_shards - 1;
    if (shard_index < minimum_shard_index || shard_index > maximum_shard_index) {
        throw std::invalid_argument("shard_index " + std::to_string(shard_index) +
                                    " is outside the shard range [" + std::to_string(minimum_shard_index) + ", " +
                                    std::to_string(maximum_shard_index) + "]");
    }
    make_directories(join_path(join_path(checkpoint_path, kMetadataDirname), kSlurmArrayCompletionDirname));
    ensure_slurm_run_config(checkpoint_path, total_shards, minimum_shard_index, nullptr);
    std::string identity = "{";
    identity += "\"minimum_shard_index\":" + std::to_string(minimum_shard_index);
    identity += ",\"shard_index\":" + std::to_string(shard_index);
    identity += ",\"total_shards\":" + std::to_string(total_shards);
    identity += "}";
    return new CompletionManifest(checkpoint_path, kSlurmArrayCompletionManifestNamespace, identity, "",
                                  kSlurmArrayCompletionDirname, true, true, false);
}

bool find_slurm_array_retries(const std::string& checkpoint_path, std::vector<long long>* shard_indices,
                              long long* total_shards_out, long long* minimum_shard_index_out) {
    const std::vector<CompletionManifestRecord> records = read_completion_manifests(
        checkpoint_path, kSlurmArrayCompletionManifestNamespace, kSlurmArrayCompletionDirname);
    JsonValue run_config;
    std::string config_file;
    if (!read_slurm_run_config(checkpoint_path, &run_config, &config_file)) {
        if (!records.empty()) {
            throw std::invalid_argument("Slurm array completion manifests exist without run.json");
        }
        return false;
    }
    const long long total_shards = manifest_int_field(run_config, config_file, "total_shards");
    const long long minimum_shard_index = manifest_int_field(run_config, config_file, "minimum_shard_index");
    if (total_shards <= 0) {
        throw std::invalid_argument("Slurm array run configuration must have total_shards greater than 0, got " +
                                    std::to_string(total_shards));
    }
    if (minimum_shard_index < 0) {
        throw std::invalid_argument(
            "Slurm array run configuration must have a non-negative minimum_shard_index, got " +
            std::to_string(minimum_shard_index));
    }
    std::vector<long long> completed;
    for (const CompletionManifestRecord& record : records) {
        const JsonValue payload = parse_json_value(record.payload_json);
        const long long record_total = manifest_int_field(payload, record.path, "total_shards");
        const long long record_min = manifest_int_field(payload, record.path, "minimum_shard_index");
        if (record_total != total_shards || record_min != minimum_shard_index) {
            throw std::invalid_argument("Slurm array completion manifest " + record.path +
                                        " does not match the run configuration");
        }
        completed.push_back(manifest_int_field(payload, record.path, "shard_index"));
    }
    const long long maximum_shard_index = minimum_shard_index + total_shards - 1;
    std::vector<long long> invalid;
    for (const long long index : completed) {
        if (index < minimum_shard_index || index > maximum_shard_index) {
            invalid.push_back(index);
        }
    }
    if (!invalid.empty()) {
        std::sort(invalid.begin(), invalid.end());
        invalid.erase(std::unique(invalid.begin(), invalid.end()), invalid.end());
        std::string text = "Completed Slurm array shard indices [";
        for (std::size_t i = 0; i < invalid.size(); ++i) {
            if (i) {
                text += ", ";
            }
            text += std::to_string(invalid[i]);
        }
        text += "] are outside the original shard range [" + std::to_string(minimum_shard_index) + ", " +
                std::to_string(maximum_shard_index) + "]";
        throw std::invalid_argument(text);
    }
    std::vector<long long> missing;
    for (long long index = minimum_shard_index; index <= maximum_shard_index; ++index) {
        if (std::find(completed.begin(), completed.end(), index) == completed.end()) {
            missing.push_back(index);
        }
    }
    if (shard_indices != nullptr) {
        *shard_indices = missing;
    }
    if (total_shards_out != nullptr) {
        *total_shards_out = total_shards;
    }
    if (minimum_shard_index_out != nullptr) {
        *minimum_shard_index_out = minimum_shard_index;
    }
    return true;
}

// --- resumability state -------------------------------------------------------------------

std::string default_resumability_writer_id() {
    char host[256];
    if (gethostname(host, sizeof host) != 0) {
        std::snprintf(host, sizeof host, "unknown");
    }
    host[sizeof host - 1] = '\0';
    return std::string(host) + "-" + std::to_string(static_cast<long long>(getpid()));
}

ResumabilityState::ResumabilityState(const std::string& checkpoint_path, const std::string& writer_id)
    : dir_(join_path(absolute_path(checkpoint_path), kMetadataDirname)),
      path_(join_path(dir_, (writer_id.empty() ? default_resumability_writer_id() : writer_id) + ".json")),
      closed_(false) {
    make_directories(dir_);
    load_completed();
}

ResumabilityState::~ResumabilityState() { close(); }

void ResumabilityState::load_completed() {
    // Own file first (possibly reused by a pid-recycled rerun).
    std::vector<std::string> files;
    if (is_file(path_)) {
        files.push_back(path_);
    }
    if (DIR* handle = opendir(dir_.c_str())) {
        std::vector<std::string> others;
        while (dirent* entry = readdir(handle)) {
            const std::string name = entry->d_name;
            if (name.size() <= 5 || name.compare(name.size() - 5, 5, ".json") != 0) {
                continue;
            }
            const std::string candidate = join_path(dir_, name);
            if (candidate != path_ && is_file(candidate)) {
                others.push_back(candidate);
            }
        }
        closedir(handle);
        std::sort(others.begin(), others.end());
        files.insert(files.end(), others.begin(), others.end());
    }
    for (const std::string& file : files) {
        JsonValue payload;
        try {
            payload = parse_json_value(read_text(file));
        } catch (const std::exception& error) {
            std::cerr << "resumability: skipping unreadable checkpoint " << file << ": " << error.what() << "\n";
            continue;
        }
        if (!payload.is_object()) {
            std::cerr << "resumability: skipping unreadable checkpoint " << file << ": not a JSON object\n";
            continue;
        }
        const auto it = payload.as_object().find("completed_sources");
        if (it == payload.as_object().end() || !it->second.is_array()) {
            continue;
        }
        for (const JsonValue& item : it->second.as_array()) {
            if (item.is_string()) {
                completed_.insert(item.as_string());
            }
        }
    }
}

std::vector<bool> ResumabilityState::are_completed(const std::vector<std::string>& source_ids) const {
    std::vector<bool> flags;
    flags.reserve(source_ids.size());
    for (const std::string& sid : source_ids) {
        flags.push_back(completed_.count(sid) != 0);
    }
    return flags;
}

void ResumabilityState::persist_completed(const std::vector<std::string>& source_ids) {
    for (const std::string& sid : source_ids) {
        completed_.insert(sid);
    }
    std::vector<JsonValue> items;
    items.reserve(completed_.size());
    for (const std::string& sid : completed_) {
        items.push_back(JsonValue::string(sid));
    }
    std::map<std::string, JsonValue> document;
    document["completed_sources"] = JsonValue::array(items);
    write_json_atomically(path_, dump_json_value(JsonValue::object(document), false));
}

void ResumabilityState::remove_from_completed(const std::string& source_id) {
    completed_.erase(source_id);
    std::vector<JsonValue> items;
    items.reserve(completed_.size());
    for (const std::string& sid : completed_) {
        items.push_back(JsonValue::string(sid));
    }
    std::map<std::string, JsonValue> document;
    document["completed_sources"] = JsonValue::array(items);
    write_json_atomically(path_, dump_json_value(JsonValue::object(document), false));
}

void ResumabilityState::apply_deltas(const std::vector<ResumabilityDelta>& per_task) {
    if (closed_) {
        return;
    }
    std::vector<std::string> newly_done;
    for (const ResumabilityDelta& entry : per_task) {
        const std::string& task_id = entry.task_id;
        const std::string& sid = entry.source_id;
        const int d = entry.delta;
        int* existing = nullptr;
        for (std::size_t i = 0; i < applied_.size(); ++i) {
            if (applied_[i].first == task_id) {
                existing = &applied_[i].second;
                break;
            }
        }
        if (existing != nullptr) {
            const int old = *existing;
            if (old == d) {
                continue;  // idempotent re-fire
            }
            if (completed_.count(sid) != 0) {
                std::cerr << "resumability: task " << task_id << " delta changed from " << old << " to " << d
                          << " but source '" << sid
                          << "' is already completed. Removing '" << sid
                          << "' from the completed set so it will be reprocessed on the next run.\n";
                remove_from_completed(sid);
                continue;
            }
            *existing = d;
            pending_[sid] += (-old) + d;
        } else {
            if (completed_.count(sid) != 0) {
                std::cerr << "resumability: source '" << sid << "' got update for new task " << task_id
                          << " (delta=" << d << ") after being completed. Removing '" << sid
                          << "' from the completed set so it will be reprocessed on the next run.\n";
                remove_from_completed(sid);
                continue;
            }
            applied_.push_back(std::make_pair(task_id, d));
            pending_[sid] += d;
        }
        if (pending_[sid] == 0) {
            newly_done.push_back(sid);
        }
    }
    if (!newly_done.empty()) {
        persist_completed(newly_done);
        for (const std::string& sid : newly_done) {
            pending_.erase(sid);
        }
    }
}

void ResumabilityState::close() {
    if (!closed_) {
        closed_ = true;
    }
}

}  // namespace curator
