#include "curator/utils/json_value.h"

#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <sstream>

namespace curator {

JsonValue JsonValue::boolean(bool value) {
    JsonValue out;
    out.type_ = kBool;
    out.bool_ = value;
    return out;
}

JsonValue JsonValue::integer(long long value) {
    JsonValue out;
    out.type_ = kInt;
    out.int_ = value;
    return out;
}

JsonValue JsonValue::number(double value) {
    JsonValue out;
    out.type_ = kDouble;
    out.double_ = value;
    return out;
}

JsonValue JsonValue::string(std::string value) {
    JsonValue out;
    out.type_ = kString;
    out.string_ = std::move(value);
    return out;
}

JsonValue JsonValue::array(std::vector<JsonValue> value) {
    JsonValue out;
    out.type_ = kArray;
    out.array_ = std::move(value);
    return out;
}

JsonValue JsonValue::object(std::map<std::string, JsonValue> value) {
    JsonValue out;
    out.type_ = kObject;
    out.object_ = std::move(value);
    return out;
}

namespace {
void require_type(JsonValue::Type actual, JsonValue::Type expected, const char* name) {
    if (actual != expected) {
        throw std::invalid_argument(std::string("JsonValue is not a ") + name);
    }
}
}  // namespace

bool JsonValue::as_bool() const {
    require_type(type_, kBool, "boolean");
    return bool_;
}
long long JsonValue::as_int() const {
    require_type(type_, kInt, "integer");
    return int_;
}
double JsonValue::as_double() const {
    require_type(type_, kDouble, "number");
    return double_;
}
const std::string& JsonValue::as_string() const {
    require_type(type_, kString, "string");
    return string_;
}
const std::vector<JsonValue>& JsonValue::as_array() const {
    require_type(type_, kArray, "array");
    return array_;
}
const std::map<std::string, JsonValue>& JsonValue::as_object() const {
    require_type(type_, kObject, "object");
    return object_;
}

bool JsonValue::operator==(const JsonValue& other) const {
    if (type_ != other.type_) {
        return false;
    }
    switch (type_) {
        case kNull:
            return true;
        case kBool:
            return bool_ == other.bool_;
        case kInt:
            return int_ == other.int_;
        case kDouble:
            return double_ == other.double_;
        case kString:
            return string_ == other.string_;
        case kArray:
            return array_ == other.array_;
        case kObject:
            return object_ == other.object_;
    }
    return false;
}

namespace {

void append_u_escape(std::string& out, unsigned code) {
    static const char* hex = "0123456789abcdef";
    out += "\\u";
    for (int shift = 12; shift >= 0; shift -= 4) {
        out.push_back(hex[(code >> shift) & 0xf]);
    }
}

// Decodes one UTF-8 code point at `i`, advancing it.
unsigned next_code_point(const std::string& text, std::size_t& i) {
    const unsigned char first = static_cast<unsigned char>(text[i]);
    unsigned code = 0;
    std::size_t count = 0;
    if (first < 0x80) {
        code = first;
        count = 0;
    } else if ((first & 0xe0) == 0xc0) {
        code = first & 0x1f;
        count = 1;
    } else if ((first & 0xf0) == 0xe0) {
        code = first & 0x0f;
        count = 2;
    } else if ((first & 0xf8) == 0xf0) {
        code = first & 0x07;
        count = 3;
    } else {
        throw std::invalid_argument("invalid UTF-8 in JSON string");
    }
    ++i;
    for (std::size_t k = 0; k < count; ++k) {
        if (i >= text.size()) {
            throw std::invalid_argument("truncated UTF-8 in JSON string");
        }
        const unsigned char next = static_cast<unsigned char>(text[i]);
        if ((next & 0xc0) != 0x80) {
            throw std::invalid_argument("invalid UTF-8 continuation in JSON string");
        }
        code = (code << 6) | (next & 0x3f);
        ++i;
    }
    return code;
}

void dump_string(const std::string& text, std::string& out) {
    out.push_back('"');
    std::size_t i = 0;
    while (i < text.size()) {
        const unsigned char c = static_cast<unsigned char>(text[i]);
        switch (c) {
            case '"': out += "\\\""; ++i; break;
            case '\\': out += "\\\\"; ++i; break;
            case '\b': out += "\\b"; ++i; break;
            case '\f': out += "\\f"; ++i; break;
            case '\n': out += "\\n"; ++i; break;
            case '\r': out += "\\r"; ++i; break;
            case '\t': out += "\\t"; ++i; break;
            default:
                if (c < 0x20) {
                    append_u_escape(out, c);
                    ++i;
                } else if (c < 0x80) {
                    out.push_back(static_cast<char>(c));
                    ++i;
                } else {
                    const unsigned code = next_code_point(text, i);
                    if (code >= 0x10000) {
                        append_u_escape(out, 0xd800 + ((code - 0x10000) >> 10));
                        append_u_escape(out, 0xdc00 + ((code - 0x10000) & 0x3ff));
                    } else {
                        append_u_escape(out, code);
                    }
                }
                break;
        }
    }
    out.push_back('"');
}

void dump(const JsonValue& value, std::string& out) {
    switch (value.type()) {
        case JsonValue::kNull:
            out += "null";
            break;
        case JsonValue::kBool:
            out += value.as_bool() ? "true" : "false";
            break;
        case JsonValue::kInt:
            out += std::to_string(value.as_int());
            break;
        case JsonValue::kDouble: {
            char buffer[64];
            std::snprintf(buffer, sizeof buffer, "%.17g", value.as_double());
            out += buffer;
            break;
        }
        case JsonValue::kString:
            dump_string(value.as_string(), out);
            break;
        case JsonValue::kArray: {
            out.push_back('[');
            const auto& items = value.as_array();
            for (std::size_t i = 0; i < items.size(); ++i) {
                if (i) {
                    out.push_back(',');
                }
                dump(items[i], out);
            }
            out.push_back(']');
            break;
        }
        case JsonValue::kObject: {
            out.push_back('{');
            const auto& items = value.as_object();
            bool first = true;
            for (const auto& item : items) {
                if (!first) {
                    out.push_back(',');
                }
                first = false;
                dump_string(item.first, out);
                out.push_back(':');
                dump(item.second, out);
            }
            out.push_back('}');
            break;
        }
    }
}

class Parser {
public:
    explicit Parser(const std::string& text) : text_(text), pos_(0) {}

    JsonValue parse() {
        JsonValue value = parse_value();
        skip_space();
        if (pos_ != text_.size()) {
            fail("extra data");
        }
        return value;
    }

private:
    const std::string& text_;
    std::size_t pos_;

    void fail(const std::string& message) {
        throw std::invalid_argument("invalid JSON: " + message + " at byte " + std::to_string(pos_));
    }

    void skip_space() {
        while (pos_ < text_.size()) {
            const char c = text_[pos_];
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                ++pos_;
            } else {
                break;
            }
        }
    }

    bool take(char c) {
        if (pos_ < text_.size() && text_[pos_] == c) {
            ++pos_;
            return true;
        }
        return false;
    }

    void expect(char c) {
        if (!take(c)) {
            fail(std::string("expected '") + c + "'");
        }
    }

    JsonValue parse_value() {
        skip_space();
        if (pos_ >= text_.size()) {
            fail("unexpected end of input");
        }
        const char c = text_[pos_];
        if (c == '{') return parse_object();
        if (c == '[') return parse_array();
        if (c == '"') return JsonValue::string(parse_string());
        if (c == 't') return parse_literal("true", JsonValue::boolean(true));
        if (c == 'f') return parse_literal("false", JsonValue::boolean(false));
        if (c == 'n') return parse_literal("null", JsonValue::null());
        if (c == '-' || (c >= '0' && c <= '9')) return parse_number();
        fail("unexpected character");
        return JsonValue();
    }

    JsonValue parse_literal(const char* literal, JsonValue value) {
        const std::string text(literal);
        if (text_.compare(pos_, text.size(), text) != 0) {
            fail("invalid literal");
        }
        pos_ += text.size();
        return value;
    }

    JsonValue parse_object() {
        expect('{');
        std::map<std::string, JsonValue> object;
        skip_space();
        if (take('}')) {
            return JsonValue::object(std::move(object));
        }
        for (;;) {
            skip_space();
            if (pos_ >= text_.size() || text_[pos_] != '"') {
                fail("object keys must be strings");
            }
            const std::string key = parse_string();
            skip_space();
            expect(':');
            JsonValue value = parse_value();
            object[key] = std::move(value);
            skip_space();
            if (take(',')) {
                continue;
            }
            expect('}');
            break;
        }
        return JsonValue::object(std::move(object));
    }

    JsonValue parse_array() {
        expect('[');
        std::vector<JsonValue> array;
        skip_space();
        if (take(']')) {
            return JsonValue::array(std::move(array));
        }
        for (;;) {
            array.push_back(parse_value());
            skip_space();
            if (take(',')) {
                continue;
            }
            expect(']');
            break;
        }
        return JsonValue::array(std::move(array));
    }

    unsigned parse_hex4() {
        if (pos_ + 4 > text_.size()) {
            fail("truncated unicode escape");
        }
        unsigned code = 0;
        for (int i = 0; i < 4; ++i) {
            const char c = text_[pos_++];
            code <<= 4;
            if (c >= '0' && c <= '9') code |= static_cast<unsigned>(c - '0');
            else if (c >= 'a' && c <= 'f') code |= static_cast<unsigned>(c - 'a' + 10);
            else if (c >= 'A' && c <= 'F') code |= static_cast<unsigned>(c - 'A' + 10);
            else fail("invalid unicode escape");
        }
        return code;
    }

    static void append_utf8(std::string& out, unsigned code) {
        if (code < 0x80) {
            out.push_back(static_cast<char>(code));
        } else if (code < 0x800) {
            out.push_back(static_cast<char>(0xc0 | (code >> 6)));
            out.push_back(static_cast<char>(0x80 | (code & 0x3f)));
        } else if (code < 0x10000) {
            out.push_back(static_cast<char>(0xe0 | (code >> 12)));
            out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3f)));
            out.push_back(static_cast<char>(0x80 | (code & 0x3f)));
        } else {
            out.push_back(static_cast<char>(0xf0 | (code >> 18)));
            out.push_back(static_cast<char>(0x80 | ((code >> 12) & 0x3f)));
            out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3f)));
            out.push_back(static_cast<char>(0x80 | (code & 0x3f)));
        }
    }

    std::string parse_string() {
        expect('"');
        std::string out;
        while (pos_ < text_.size()) {
            const unsigned char c = static_cast<unsigned char>(text_[pos_++]);
            if (c == '"') {
                return out;
            }
            if (c == '\\') {
                if (pos_ >= text_.size()) {
                    fail("unterminated escape");
                }
                const char esc = text_[pos_++];
                switch (esc) {
                    case '"': out.push_back('"'); break;
                    case '\\': out.push_back('\\'); break;
                    case '/': out.push_back('/'); break;
                    case 'b': out.push_back('\b'); break;
                    case 'f': out.push_back('\f'); break;
                    case 'n': out.push_back('\n'); break;
                    case 'r': out.push_back('\r'); break;
                    case 't': out.push_back('\t'); break;
                    case 'u': {
                        unsigned code = parse_hex4();
                        if (code >= 0xd800 && code <= 0xdbff) {
                            if (!take('\\') || !take('u')) {
                                fail("unpaired high surrogate");
                            }
                            const unsigned low = parse_hex4();
                            if (low < 0xdc00 || low > 0xdfff) {
                                fail("invalid low surrogate");
                            }
                            code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
                        } else if (code >= 0xdc00 && code <= 0xdfff) {
                            fail("unpaired low surrogate");
                        }
                        append_utf8(out, code);
                        break;
                    }
                    default:
                        fail("invalid escape");
                }
            } else if (c < 0x20) {
                fail("unescaped control character");
            } else {
                out.push_back(static_cast<char>(c));
            }
        }
        fail("unterminated string");
        return out;
    }

    JsonValue parse_number() {
        const std::size_t start = pos_;
        bool is_float = false;
        if (text_[pos_] == '-') {
            ++pos_;
        }
        if (pos_ >= text_.size() || text_[pos_] < '0' || text_[pos_] > '9') {
            fail("invalid number");
        }
        if (text_[pos_] == '0') {
            ++pos_;
        } else {
            while (pos_ < text_.size() && text_[pos_] >= '0' && text_[pos_] <= '9') {
                ++pos_;
            }
        }
        if (pos_ < text_.size() && text_[pos_] == '.') {
            is_float = true;
            ++pos_;
            if (pos_ >= text_.size() || text_[pos_] < '0' || text_[pos_] > '9') {
                fail("invalid number");
            }
            while (pos_ < text_.size() && text_[pos_] >= '0' && text_[pos_] <= '9') {
                ++pos_;
            }
        }
        if (pos_ < text_.size() && (text_[pos_] == 'e' || text_[pos_] == 'E')) {
            is_float = true;
            ++pos_;
            if (pos_ < text_.size() && (text_[pos_] == '+' || text_[pos_] == '-')) {
                ++pos_;
            }
            if (pos_ >= text_.size() || text_[pos_] < '0' || text_[pos_] > '9') {
                fail("invalid number");
            }
            while (pos_ < text_.size() && text_[pos_] >= '0' && text_[pos_] <= '9') {
                ++pos_;
            }
        }
        const std::string token = text_.substr(start, pos_ - start);
        if (is_float) {
            return JsonValue::number(std::strtod(token.c_str(), nullptr));
        }
        const long long value = std::strtoll(token.c_str(), nullptr, 10);
        return JsonValue::integer(value);
    }
};

}  // namespace

std::string dump_json_value(const JsonValue& value, bool trailing_newline) {
    std::string out;
    dump(value, out);
    if (trailing_newline) {
        out.push_back('\n');
    }
    return out;
}

JsonValue parse_json_value(const std::string& text) {
    return Parser(text).parse();
}

}  // namespace curator
