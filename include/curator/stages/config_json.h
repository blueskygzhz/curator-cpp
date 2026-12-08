#ifndef CURATOR_STAGES_CONFIG_JSON_H
#define CURATOR_STAGES_CONFIG_JSON_H

// Field access over a stage config object (see stages/registry.h). The config arrives as one raw
// JSON object fragment; decode_json_object keeps key order and raw value fragments, so this wrapper
// only adds the typed reads and the "unknown key" check that a Python stage __init__ would get for
// free from its keyword arguments.

#include <cstdlib>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

#include "curator/ordered_map.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

namespace curator {
namespace stage_detail {

class StageConfig {
public:
    explicit StageConfig(std::string class_name, const std::string& json)
        : class_name_(std::move(class_name)), object_(decode_json_object_or_throw(json)) {}

    const std::string& class_name() const { return class_name_; }

    bool has(const std::string& key) const { return object_.find(key) != object_.end(); }

    // Raw fragment of `key`; empty when absent. null renders as an empty string, matching the
    // upstream default of None flowing into the constructor.
    std::string raw(const std::string& key) const {
        const auto it = object_.find(key);
        if (it == object_.end() || detail::fragment_is_null(it->second)) {
            return "";
        }
        return it->second;
    }

    // Scalar as text: JSON strings are decoded, numbers keep their spelling, booleans become
    // "true"/"false". This is what the CLI hands to the shared filter factory.
    std::string text(const std::string& key) const {
        const std::string& value = raw(key);
        if (detail::fragment_is_string(value)) {
            return decode_json_string(value);
        }
        return value;
    }

    bool boolean(const std::string& key, bool fallback = false) const {
        const std::string& value = raw(key);
        if (value.empty()) {
            return fallback;
        }
        if (value == "true") {
            return true;
        }
        if (value == "false") {
            return false;
        }
        throw std::invalid_argument(class_name_ + " config key '" + key + "' must be a boolean");
    }

    long long integer(const std::string& key, long long fallback) const {
        const std::string& value = raw(key);
        if (value.empty()) {
            return fallback;
        }
        if (!detail::fragment_is_int(value)) {
            throw std::invalid_argument(class_name_ + " config key '" + key + "' must be an integer");
        }
        return detail::fragment_to_int(value);
    }

    double number(const std::string& key, double fallback) const {
        const std::string& value = raw(key);
        if (value.empty()) {
            return fallback;
        }
        if (!detail::fragment_is_number(value)) {
            throw std::invalid_argument(class_name_ + " config key '" + key + "' must be a number");
        }
        return detail::fragment_to_double(value);
    }

    // Raw fragments of an array value; throws when the key holds anything but an array.
    std::vector<std::string> array(const std::string& key) const {
        const std::string& value = raw(key);
        if (value.empty()) {
            return {};
        }
        if (!detail::fragment_is_array(value)) {
            throw std::invalid_argument(class_name_ + " config key '" + key + "' must be an array");
        }
        return decode_json_array(value);
    }

    // Strings of an array value (string elements only, like a list[str] annotation).
    std::vector<std::string> string_array(const std::string& key) const {
        std::vector<std::string> values;
        for (const std::string& element : array(key)) {
            if (!detail::fragment_is_string(element)) {
                throw std::invalid_argument(class_name_ + " config key '" + key +
                                            "' must be an array of strings");
            }
            values.push_back(decode_json_string(element));
        }
        return values;
    }

    // Booleans of an array value, or the fallback broadcast by ScoreFilter's constructor.
    std::vector<bool> boolean_array(const std::string& key) const {
        std::vector<bool> values;
        for (const std::string& element : array(key)) {
            if (element == "true") {
                values.push_back(true);
            } else if (element == "false") {
                values.push_back(false);
            } else {
                throw std::invalid_argument(class_name_ + " config key '" + key +
                                            "' must be an array of booleans");
            }
        }
        return values;
    }

    // The scalar subset of ProcessingStage.with_() keys, so the base-class validation (name,
    // cpus/gpus/gpu_memory_gb, batch_size) can run on the driver-supplied config.
    std::map<std::string, std::string> with_kwargs() const {
        static const char* const keys[] = {"name", "cpus", "gpus", "gpu_memory_gb", "batch_size"};
        std::map<std::string, std::string> kwargs;
        for (const char* key : keys) {
            const std::string value = text(key);
            if (!value.empty()) {
                kwargs[key] = value;
            }
        }
        return kwargs;
    }

    // Rejects keys this stage does not understand, mirroring a Python __init__ TypeError.
    void reject_unknown(const std::vector<std::string>& known) const {
        for (const auto& entry : object_) {
            bool found = false;
            for (const std::string& key : known) {
                if (entry.first == key) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                throw std::invalid_argument(class_name_ + " config has an unexpected key '" +
                                            entry.first + "'");
            }
        }
    }

private:
    static OrderedMap decode_json_object_or_throw(const std::string& json) {
        if (!detail::fragment_is_object(json)) {
            throw std::invalid_argument("stage config must be a JSON object");
        }
        return decode_json_object(json);
    }

    std::string class_name_;
    OrderedMap object_;
};

}  // namespace stage_detail
}  // namespace curator

#endif  // CURATOR_STAGES_CONFIG_JSON_H
