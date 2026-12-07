// Port of the pure decision logic in nemo_curator/eval/llm_judge/workflow.py (_keep_judge_score).
// The workflow assembly around it needs data_designer, a Dynamo/vLLM inference server and the
// Ray Data executor, which are not portable; see README.md.

#include "curator/eval/llm_judge.h"

#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

namespace curator {
namespace {

// Minimal typed JSON value with Python comparison semantics.
struct Value {
    enum Kind { Null, Bool, Int, Double, String, Array, Object } kind = Null;
    bool boolean = false;
    long long integer = 0;
    double real = 0;
    std::string text;
    std::vector<Value> items;
    std::map<std::string, Value> fields;
};

Value parse_value(const std::string& fragment) {
    Value value;
    if (fragment.empty()) {
        throw std::invalid_argument("invalid JSON value");
    }
    const char first = fragment[0];
    if (fragment == "null") {
        return value;
    }
    if (fragment == "true" || fragment == "false") {
        value.kind = Value::Bool;
        value.boolean = fragment == "true";
        return value;
    }
    if (first == '"') {
        value.kind = Value::String;
        value.text = decode_json_string(fragment);
        return value;
    }
    if (first == '[') {
        value.kind = Value::Array;
        for (const std::string& item : decode_json_array(fragment)) {
            value.items.push_back(parse_value(item));
        }
        return value;
    }
    if (first == '{') {
        value.kind = Value::Object;
        for (const auto& entry : decode_json_object(fragment)) {
            value.fields.emplace(entry.first, parse_value(entry.second));
        }
        return value;
    }
    // Integer syntax (optional '-', digits only) parses as a Python int; everything else
    // numeric is a float.
    bool integer_syntax = !fragment.empty();
    std::size_t start = fragment[0] == '-' ? 1 : 0;
    if (start == fragment.size()) {
        integer_syntax = false;
    }
    for (std::size_t i = start; integer_syntax && i < fragment.size(); ++i) {
        integer_syntax = fragment[i] >= '0' && fragment[i] <= '9';
    }
    if (integer_syntax) {
        errno = 0;
        const long long parsed = std::strtoll(fragment.c_str(), nullptr, 10);
        if (errno == ERANGE) {
            // Python ints are arbitrary precision; the port cannot represent values
            // beyond long long (silently clamping would equate distinct scores).
            throw std::invalid_argument("integer score exceeds 64 bits: " + fragment);
        }
        value.kind = Value::Int;
        value.integer = parsed;
        return value;
    }
    char* end = nullptr;
    const double real = std::strtod(fragment.c_str(), &end);
    if (end == nullptr || *end != '\0') {
        throw std::invalid_argument("invalid JSON value: " + fragment);
    }
    value.kind = Value::Double;
    value.real = real;
    return value;
}

// Numeric view for Int/Double/Bool, matching Python where bool is an int subclass and
// int/float compare by value.
bool as_number(const Value& value, long double& out) {
    switch (value.kind) {
        case Value::Int:
            out = static_cast<long double>(value.integer);
            return true;
        case Value::Double:
            out = static_cast<long double>(value.real);
            return true;
        case Value::Bool:
            out = value.boolean ? 1 : 0;
            return true;
        default:
            return false;
    }
}

// Python == on JSON values: numbers (and bools) compare across int/float, other kinds only
// compare within the same kind; lists elementwise, dicts by entries.
bool python_equals(const Value& a, const Value& b) {
    long double left = 0, right = 0;
    if (as_number(a, left) && as_number(b, right)) {
        return left == right;
    }
    if (a.kind != b.kind) {
        return false;
    }
    switch (a.kind) {
        case Value::Null:
            return true;
        case Value::String:
            return a.text == b.text;
        case Value::Array:
            return a.items.size() == b.items.size() &&
                   std::equal(a.items.begin(), a.items.end(), b.items.begin(), python_equals);
        case Value::Object:
            return a.fields.size() == b.fields.size() &&
                   std::equal(a.fields.begin(), a.fields.end(), b.fields.begin(),
                              [](const std::pair<const std::string, Value>& x,
                                 const std::pair<const std::string, Value>& y) {
                                  return x.first == y.first && python_equals(x.second, y.second);
                              });
        default:
            return false;  // numeric kinds handled above
    }
}

// Ordering comparison: numbers cross-compare, strings use code point order (UTF-8 byte order
// matches), arrays compare lexicographically. Anything else is a Python TypeError.
bool python_less(const Value& a, const Value& b, bool& comparable) {
    long double left = 0, right = 0;
    if (as_number(a, left) && as_number(b, right)) {
        comparable = true;
        return left < right;
    }
    if (a.kind == Value::String && b.kind == Value::String) {
        comparable = true;
        return a.text < b.text;
    }
    if (a.kind == Value::Array && b.kind == Value::Array) {
        comparable = true;
        const std::size_t common = a.items.size() < b.items.size() ? a.items.size() : b.items.size();
        for (std::size_t i = 0; i < common; ++i) {
            bool elements_comparable = false;
            const bool less = python_less(a.items[i], b.items[i], elements_comparable);
            if (!elements_comparable) {
                comparable = false;
                return false;
            }
            const bool greater = python_less(b.items[i], a.items[i], elements_comparable);
            if (less) {
                return true;
            }
            if (greater) {
                return false;
            }
        }
        return a.items.size() < b.items.size();
    }
    comparable = false;
    return false;
}

// Python membership: arrays scan by ==, strings need a string actual (substring test), objects
// need a string actual (key test). Other expected kinds are a TypeError.
bool python_contains(const Value& actual, const Value& expected, bool& valid) {
    if (expected.kind == Value::Array) {
        valid = true;
        for (const Value& item : expected.items) {
            if (python_equals(actual, item)) {
                return true;
            }
        }
        return false;
    }
    if (expected.kind == Value::String) {
        valid = actual.kind == Value::String;
        return valid && expected.text.find(actual.text) != std::string::npos;
    }
    if (expected.kind == Value::Object) {
        // Python dict membership accepts any hashable actual; only list/dict actuals raise
        // TypeError. JSON object keys are strings, so non-string actuals never match.
        if (actual.kind == Value::Array || actual.kind == Value::Object) {
            valid = false;
            return false;
        }
        valid = true;
        return actual.kind == Value::String && expected.fields.find(actual.text) != expected.fields.end();
    }
    valid = false;
    return false;
}

}  // namespace

FilterOperator parse_filter_operator(const std::string& name) {
    if (name == "eq") return FilterOperator::Eq;
    if (name == "ne") return FilterOperator::Ne;
    if (name == "gt") return FilterOperator::Gt;
    if (name == "gte") return FilterOperator::Gte;
    if (name == "lt") return FilterOperator::Lt;
    if (name == "lte") return FilterOperator::Lte;
    if (name == "in") return FilterOperator::In;
    if (name == "not_in") return FilterOperator::NotIn;
    throw std::invalid_argument("Unsupported filter operator '" + name + "'.");
}

bool keep_judge_score(const std::string& judge_result_json, const std::string& score_name,
                      FilterOperator op, const std::string& expected_json) {
    const Value judge_result = parse_value(judge_result_json);
    const Value expected = parse_value(expected_json);
    if (judge_result.kind != Value::Object) {
        return false;
    }
    const auto score_entry = judge_result.fields.find(score_name);
    if (score_entry == judge_result.fields.end() || score_entry->second.kind != Value::Object) {
        return false;
    }
    const auto actual_entry = score_entry->second.fields.find("score");
    if (actual_entry == score_entry->second.fields.end()) {
        return false;
    }
    const Value& actual = actual_entry->second;

    switch (op) {
        case FilterOperator::Eq:
            return python_equals(actual, expected);
        case FilterOperator::Ne:
            return !python_equals(actual, expected);
        case FilterOperator::Gt:
        case FilterOperator::Gte:
        case FilterOperator::Lt:
        case FilterOperator::Lte: {
            bool comparable = false;
            const bool less_ab = python_less(actual, expected, comparable);
            if (!comparable) {
                return false;
            }
            const bool less_ba = python_less(expected, actual, comparable);
            if (!comparable) {
                return false;
            }
            switch (op) {
                case FilterOperator::Gt:
                    return less_ba;
                case FilterOperator::Gte:
                    return less_ba || python_equals(actual, expected);
                case FilterOperator::Lt:
                    return less_ab;
                default:
                    return less_ab || python_equals(actual, expected);
            }
        }
        case FilterOperator::In:
        case FilterOperator::NotIn: {
            bool valid = false;
            const bool contains = python_contains(actual, expected, valid);
            if (!valid) {
                return false;
            }
            return op == FilterOperator::In ? contains : !contains;
        }
    }
    return false;
}

}  // namespace curator
