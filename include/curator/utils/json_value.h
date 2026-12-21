#ifndef CURATOR_UTILS_JSON_VALUE_H
#define CURATOR_UTILS_JSON_VALUE_H

#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace curator {

// Minimal JSON value used by the checkpoint metadata (completion manifests, resumability
// state). Mirrors what Python's json module can serialise for these records, with sorted keys
// and compact separators ("json.dumps(..., sort_keys=True, separators=(',', ':'), ensure_ascii=True)").
class JsonValue {
public:
    enum Type { kNull, kBool, kInt, kDouble, kString, kArray, kObject };

    JsonValue() : type_(kNull), bool_(false), int_(0), double_(0.0) {}
    static JsonValue null() { return JsonValue(); }
    static JsonValue boolean(bool value);
    static JsonValue integer(long long value);
    static JsonValue number(double value);
    static JsonValue string(std::string value);
    static JsonValue array(std::vector<JsonValue> value);
    static JsonValue object(std::map<std::string, JsonValue> value);

    Type type() const { return type_; }
    bool is_null() const { return type_ == kNull; }
    bool is_string() const { return type_ == kString; }
    bool is_int() const { return type_ == kInt; }
    bool is_object() const { return type_ == kObject; }
    bool is_array() const { return type_ == kArray; }

    bool as_bool() const;
    long long as_int() const;
    double as_double() const;
    const std::string& as_string() const;
    const std::vector<JsonValue>& as_array() const;
    const std::map<std::string, JsonValue>& as_object() const;

    bool operator==(const JsonValue& other) const;
    bool operator!=(const JsonValue& other) const { return !(*this == other); }

private:
    Type type_;
    bool bool_;
    long long int_;
    double double_;
    std::string string_;
    std::vector<JsonValue> array_;
    std::map<std::string, JsonValue> object_;
};

// Parses a JSON document; throws std::invalid_argument on malformed input.
JsonValue parse_json_value(const std::string& text);

// Python json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=True), plus the
// trailing newline that atomic_io writes. Used for every checkpoint document.
std::string dump_json_value(const JsonValue& value, bool trailing_newline = false);

}  // namespace curator

#endif
