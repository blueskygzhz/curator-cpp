#include "curator/stages/text/io/jsonl.h"

#include "curator/stages/detail/fragments.h"
#include "curator/tasks/document.h"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <istream>
#include <map>
#include <ostream>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace curator {
namespace {

bool is_digit(char c) {
    return c >= '0' && c <= '9';
}

class Parser {
public:
    Parser(const std::string& line, const std::string& text_field, bool force_ascii = false)
        : line_(line), text_field_(text_field), pos_(0), force_ascii_(force_ascii) {}

    void parse(Document& document) {
        skip_space();
        if (peek() != '{') {
            fail("expected a JSON object");
        }
        object(0, &document);
        finish();
    }

    void parse_record(DocumentBatch::Record& record, std::vector<std::string>& columns) {
        skip_space();
        object(0, nullptr, &record, &columns);
        finish();
    }

    std::vector<std::string> parse_array() {
        std::vector<std::string> elements;
        skip_space();
        require('[');
        skip_space();
        if (!take(']')) {
            do {
                skip_space();
                const auto start = pos_;
                value(1);
                elements.push_back(line_.substr(start, pos_ - start));
                skip_space();
            } while (take(','));
            require(']');
        }
        finish();
        return elements;
    }

    std::string parse_string() {
        skip_space();
        std::string result;
        string_value(&result);
        finish();
        return result;
    }

    std::string render_value() {
        std::string rendered;
        value(0, &rendered);
        finish();
        return rendered;
    }

    static void quote(const std::string& text, std::string& out, bool force_ascii) {
        Parser reader(text, text);
        out.push_back('"');
        while (reader.pos_ < text.size()) {
            const unsigned char c = reader.read_byte();
            switch (c) {
                case '"': out += "\\\""; break;
                case '\\': out += "\\\\"; break;
                case '/': out += "\\/"; break;
                case '\b': out += "\\b"; break;
                case '\f': out += "\\f"; break;
                case '\n': out += "\\n"; break;
                case '\r': out += "\\r"; break;
                case '\t': out += "\\t"; break;
                default:
                    if (c >= 0x80) {
                        const auto code = reader.raw_utf8(c, force_ascii ? nullptr : &out);
                        if (force_ascii) {
                            if (code >= 0x10000) {
                                append_hex(out, 0xd800 + ((code - 0x10000) >> 10));
                                append_hex(out, 0xdc00 + ((code - 0x10000) & 0x3ff));
                            } else {
                                append_hex(out, code);
                            }
                        }
                    } else if (c < 0x20) {
                        append_hex(out, c);
                    } else {
                        out.push_back(static_cast<char>(c));
                    }
                    break;
            }
        }
        out.push_back('"');
    }

private:
    const std::string& line_;
    const std::string& text_field_;
    std::size_t pos_;
    bool force_ascii_;

    static void append_hex(std::string& out, unsigned code) {
        const char* hex = "0123456789abcdef";
        out += "\\u";
        for (int shift = 12; shift >= 0; shift -= 4) {
            out.push_back(hex[(code >> shift) & 0xf]);
        }
    }

    char peek() const {
        return pos_ < line_.size() ? line_[pos_] : '\0';
    }

    void skip_space() {
        while (peek() == ' ' || peek() == '\t' || peek() == '\r' || peek() == '\n') {
            ++pos_;
        }
    }

    bool take(char c) {
        if (pos_ == line_.size() || peek() != c) {
            return false;
        }
        ++pos_;
        return true;
    }

    void require(char c) {
        if (!take(c)) {
            fail(std::string("expected '") + c + "'");
        }
    }

    unsigned char read_byte() {
        if (pos_ == line_.size()) {
            fail("unexpected end of input");
        }
        return static_cast<unsigned char>(line_[pos_++]);
    }

    void fail(const std::string& message) const {
        throw std::invalid_argument("byte " + std::to_string(pos_ + 1) + ": " + message);
    }

    void finish() {
        skip_space();
        if (pos_ != line_.size()) {
            fail("unexpected data after JSON value");
        }
    }

    void object(std::size_t depth, Document* document, DocumentBatch::Record* record = nullptr,
                std::vector<std::string>* columns = nullptr, std::string* out = nullptr) {
        require('{');
        if (out) {
            out->push_back('{');
        }
        skip_space();
        bool found_text = false;
        if (!take('}')) {
            bool first = true;
            do {
                skip_space();
                std::string key;
                string_value(document || record || out ? &key : nullptr);
                skip_space();
                require(':');
                skip_space();
                if (out) {
                    if (!first) {
                        out->push_back(',');
                    }
                    quote(key, *out, force_ascii_);
                    out->push_back(':');
                }
                first = false;
                if (document && key == text_field_) {
                    if (found_text) {
                        fail("duplicate text field");
                    }
                    if (peek() != '"') {
                        fail("text field must be a JSON string");
                    }
                    document->text.clear();
                    document->text_length = string_value(&document->text);
                    found_text = true;
                } else if (record) {
                    const auto start = pos_;
                    value(depth + 1);
                    // pandas/pyarrow keep the last duplicate field; the column list
                    // records each name once.
                    const bool is_new = record->find(key) == record->end();
                    (*record)[key] = line_.substr(start, pos_ - start);
                    if (is_new) {
                        columns->push_back(std::move(key));
                    }
                } else {
                    value(depth + 1, out);
                }
                skip_space();
            } while (take(','));
            require('}');
        }
        if (out) {
            out->push_back('}');
        }
        if (document && !found_text) {
            fail("missing text field: " + text_field_);
        }
    }

    void array(std::size_t depth, std::string* out) {
        require('[');
        if (out) {
            out->push_back('[');
        }
        skip_space();
        if (!take(']')) {
            bool first = true;
            do {
                skip_space();
                if (out && !first) {
                    out->push_back(',');
                }
                first = false;
                value(depth + 1, out);
                skip_space();
            } while (take(','));
            require(']');
        }
        if (out) {
            out->push_back(']');
        }
    }

    void value(std::size_t depth, std::string* out = nullptr) {
        if (depth > 128) {
            fail("JSON nesting exceeds 128 levels");
        }
        const auto start = pos_;
        switch (peek()) {
            case '{': object(depth, nullptr, nullptr, nullptr, out); return;
            case '[': array(depth, out); return;
            case '"': {
                std::string text;
                string_value(out ? &text : nullptr);
                if (out) {
                    quote(text, *out, force_ascii_);
                }
                return;
            }
            case 't': literal("true"); break;
            case 'f': literal("false"); break;
            case 'n': literal("null"); break;
            default: number(); break;
        }
        if (out) {
            out->append(line_, start, pos_ - start);
        }
    }

    void literal(const char* word) {
        for (; *word; ++word) {
            if (!take(*word)) {
                fail("invalid JSON literal");
            }
        }
    }

    void digits() {
        if (!is_digit(peek())) {
            fail("expected a digit");
        }
        while (is_digit(peek())) {
            ++pos_;
        }
    }

    void number() {
        if (!take('-') && !is_digit(peek())) {
            fail("expected a JSON value");
        }
        if (!take('0')) {
            digits();
        }
        if (take('.')) {
            digits();
        }
        if (take('e') || take('E')) {
            if (!take('+')) {
                take('-');
            }
            digits();
        }
    }

    unsigned hex_quad() {
        unsigned code = 0;
        for (unsigned i = 0; i < 4; ++i) {
            const unsigned char c = read_byte();
            code <<= 4;
            if (c >= '0' && c <= '9') {
                code |= c - '0';
            } else if (c >= 'a' && c <= 'f') {
                code |= c - 'a' + 10;
            } else if (c >= 'A' && c <= 'F') {
                code |= c - 'A' + 10;
            } else {
                fail("invalid Unicode escape");
            }
        }
        return code;
    }

    unsigned escape() {
        switch (read_byte()) {
            case '"': return '"';
            case '\\': return '\\';
            case '/': return '/';
            case 'b': return '\b';
            case 'f': return '\f';
            case 'n': return '\n';
            case 'r': return '\r';
            case 't': return '\t';
            case 'u': {
                const unsigned first = hex_quad();
                if (first < 0xd800 || first > 0xdfff) {
                    return first;
                }
                if (first >= 0xdc00 || !take('\\') || !take('u')) {
                    fail("unpaired Unicode surrogate");
                }
                const unsigned second = hex_quad();
                if (second < 0xdc00 || second > 0xdfff) {
                    fail("unpaired Unicode surrogate");
                }
                return 0x10000 + ((first - 0xd800) << 10) + (second - 0xdc00);
            }
            default:
                fail("invalid JSON escape");
                return 0;
        }
    }

    static void append_utf8(std::string& out, unsigned code) {
        if (code < 0x80) {
            out.push_back(static_cast<char>(code));
            return;
        }
        if (code < 0x800) {
            out.push_back(static_cast<char>(0xc0 | (code >> 6)));
        } else if (code < 0x10000) {
            out.push_back(static_cast<char>(0xe0 | (code >> 12)));
        } else {
            out.push_back(static_cast<char>(0xf0 | (code >> 18)));
            out.push_back(static_cast<char>(0x80 | ((code >> 12) & 0x3f)));
        }
        if (code >= 0x800) {
            out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3f)));
        }
        out.push_back(static_cast<char>(0x80 | (code & 0x3f)));
    }

    unsigned raw_utf8(unsigned char first, std::string* out) {
        unsigned code = 0;
        unsigned count = 0;
        unsigned minimum = 0;
        if (first >= 0xc2 && first <= 0xdf) {
            code = first & 0x1f;
            count = 1;
            minimum = 0x80;
        } else if (first >= 0xe0 && first <= 0xef) {
            code = first & 0x0f;
            count = 2;
            minimum = 0x800;
        } else if (first >= 0xf0 && first <= 0xf4) {
            code = first & 0x07;
            count = 3;
            minimum = 0x10000;
        } else {
            fail("invalid UTF-8 leading byte");
        }
        const std::size_t start = pos_ - 1;
        for (unsigned i = 0; i < count; ++i) {
            const unsigned char next = read_byte();
            if ((next & 0xc0) != 0x80) {
                fail("invalid UTF-8 continuation byte");
            }
            code = (code << 6) | (next & 0x3f);
        }
        if (code < minimum || code > 0x10ffff || (code >= 0xd800 && code <= 0xdfff)) {
            fail("invalid UTF-8 code point");
        }
        if (out) {
            out->append(line_, start, pos_ - start);
        }
        return code;
    }

    std::size_t string_value(std::string* out) {
        require('"');
        std::size_t length = 0;
        while (!take('"')) {
            const unsigned char c = read_byte();
            if (c == '\\') {
                const unsigned code = escape();
                if (out) {
                    append_utf8(*out, code);
                }
            } else if (c >= 0x80) {
                raw_utf8(c, out);
            } else if (c < 0x20) {
                fail("unescaped control character in JSON string");
            } else if (out) {
                out->push_back(static_cast<char>(c));
            }
            ++length;
        }
        return length;
    }
};

}  // namespace

JsonlReader::JsonlReader(std::istream& input, const std::string& text_field)
    : input_(input), text_field_(text_field), line_number_(0) {}

bool JsonlReader::read(Document& document) {
    std::string line;
    while (std::getline(input_, line)) {
        ++line_number_;
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        if (line.find_first_not_of(" \t\r") == std::string::npos) {
            continue;
        }
        try {
            Parser(line, text_field_).parse(document);
        } catch (const std::invalid_argument& error) {
            throw std::runtime_error("JSONL line " + std::to_string(line_number_) + ": " + error.what());
        }
        document.json = std::move(line);
        return true;
    }
    if (input_.bad() || !input_.eof()) {
        throw std::runtime_error("failed to read JSONL input after line " + std::to_string(line_number_));
    }
    return false;
}

std::string decode_json_string(const std::string& json) {
    return Parser(json, json).parse_string();
}

std::string encode_json_string(const std::string& text) {
    std::string result;
    Parser::quote(text, result, false);
    return result;
}

DocumentBatch::Record decode_json_object(const std::string& json) {
    DocumentBatch::Record record;
    std::vector<std::string> columns;
    Parser(json, json).parse_record(record, columns);
    return record;
}

std::vector<std::string> decode_json_array(const std::string& json) {
    return Parser(json, json).parse_array();
}

void unify_batch_column_types(DocumentBatch& batch);

namespace {

DocumentBatch parse_batch(std::istream& input) {
    DocumentBatch batch;
    std::unordered_set<std::string> seen_columns;
    std::string line;
    std::size_t line_number = 0;
    while (std::getline(input, line)) {
        ++line_number;
        if (line.find_first_not_of(" \t\r") == std::string::npos) {
            continue;
        }
        DocumentBatch::Record record;
        std::vector<std::string> columns;
        try {
            Parser(line, line).parse_record(record, columns);
        } catch (const std::invalid_argument& error) {
            throw std::runtime_error("JSONL line " + std::to_string(line_number) + ": " + error.what());
        }
        for (auto& column : columns) {
            if (seen_columns.insert(column).second) {
                batch.columns.push_back(std::move(column));
            }
        }
        batch.records.push_back(std::move(record));
    }
    if (input.bad() || !input.eof()) {
        throw std::runtime_error("failed to read JSONL input after line " + std::to_string(line_number));
    }
    unify_batch_column_types(batch);
    return batch;
}

bool select_fields(DocumentBatch& batch, const std::vector<std::string>& fields,
                   const std::string& source, std::ostream* diagnostics) {
    const std::unordered_set<std::string> available(batch.columns.begin(), batch.columns.end());
    std::vector<std::string> selected;
    for (const auto& field : fields) {
        if (available.count(field)) {
            selected.push_back(field);
        } else if (diagnostics) {
            *diagnostics << "curator-cpp: input column '" << field << "' not found in " << source << '\n';
        }
    }
    if (selected.empty()) {
        if (diagnostics) {
            *diagnostics << "curator-cpp: none of the requested columns found in " << source << '\n';
        }
        return false;
    }
    const std::unordered_set<std::string> keep(selected.begin(), selected.end());
    for (auto& record : batch.records) {
        for (auto it = record.begin(); it != record.end();) {
            if (!keep.count(it->first)) {
                it = record.erase(it);
            } else {
                ++it;
            }
        }
    }
    batch.columns = std::move(selected);
    return true;
}

DocumentBatch require_records(DocumentBatch batch) {
    if (batch.records.empty()) {
        throw std::invalid_argument("JSONL input contains no records");
    }
    return batch;
}

DocumentBatch read_files(const std::vector<std::string>& paths, const std::vector<std::string>* fields,
                         std::ostream* diagnostics) {
    DocumentBatch merged;
    std::unordered_set<std::string> known;
    bool matched = false;
    for (const auto& path : paths) {
        std::ifstream input(path, std::ios::binary);
        if (!input) {
            throw std::runtime_error("cannot open JSONL input: " + path);
        }
        DocumentBatch batch;
        try {
            batch = parse_batch(input);
        } catch (const std::runtime_error& error) {
            throw std::runtime_error(path + ": " + error.what());
        }
        if (fields && !select_fields(batch, *fields, path, diagnostics)) {
            continue;
        }
        if (!matched) {
            merged.columns = std::move(batch.columns);
            known.insert(merged.columns.begin(), merged.columns.end());
            matched = true;
        } else {
            for (auto& column : batch.columns) {
                if (known.insert(column).second) {
                    merged.columns.push_back(std::move(column));
                }
            }
        }
        for (auto& record : batch.records) {
            merged.records.push_back(std::move(record));
        }
    }
    if (!matched && fields) {
        throw std::invalid_argument("none of the requested columns found in any JSONL input");
    }
    return require_records(std::move(merged));
}

}  // namespace

DocumentBatch read_jsonl_allow_empty(std::istream& input) {
    return parse_batch(input);
}

DocumentBatch read_jsonl(std::istream& input) {
    return require_records(parse_batch(input));
}

DocumentBatch read_jsonl(std::istream& input, const std::vector<std::string>& fields,
                         std::ostream* diagnostics) {
    auto batch = parse_batch(input);
    if (!select_fields(batch, fields, "stdin", diagnostics)) {
        throw std::invalid_argument("none of the requested columns found in stdin");
    }
    return require_records(std::move(batch));
}

DocumentBatch read_jsonl_files(const std::vector<std::string>& paths) {
    return read_files(paths, nullptr, nullptr);
}

DocumentBatch read_jsonl_files(const std::vector<std::string>& paths, const std::vector<std::string>& fields,
                              std::ostream* diagnostics) {
    return read_files(paths, &fields, diagnostics);
}

void write_jsonl(const DocumentBatch& batch, std::ostream& output) {
    write_jsonl(batch, output, batch.columns);
}

namespace {

// Columns that pandas/pyarrow retype to float64 before to_json: an all-int column
// with any null (missing key or null value) promotes, as does any column mixing int
// and float spellings (or an int64-overflowing value); bools, strings, objects and
// arrays make the column "object" and are never promoted.
std::unordered_set<std::string> promoted_numeric_columns(const DocumentBatch& batch) {
    std::map<std::string, int> column_state;  // 0 unknown, 1 clean int, 2 float, 3 other
    for (const auto& record : batch.records) {
        for (const auto& column : batch.columns) {
            int& state = column_state[column];
            if (state == 3) {
                continue;
            }
            const auto it = record.find(column);
            const std::string fragment = it == record.end() ? "null" : it->second;
            if (fragment == "null") {
                if (state == 0) {
                    state = 1;
                }
                continue;  // nulls only force promotion at render time
            }
            if (detail::fragment_is_number(fragment)) {
                bool overflow = false;
                if (detail::fragment_is_int(fragment)) {
                    errno = 0;
                    std::strtoll(fragment.c_str(), nullptr, 10);
                    overflow = errno == ERANGE;
                }
                if (overflow || !detail::fragment_is_int(fragment) || state == 2) {
                    state = 2;
                } else if (state == 0) {
                    state = 1;
                }
            } else {
                state = 3;
            }
        }
    }
    const auto column_has_null = [&](const std::string& column) {
        for (const auto& record : batch.records) {
            const auto it = record.find(column);
            if (it == record.end() || it->second == "null") {
                return true;
            }
        }
        return false;
    };
    std::unordered_set<std::string> promoted;
    for (const auto& entry : column_state) {
        if (entry.second == 2) {
            promoted.insert(entry.first);
        } else if (entry.second == 1 && column_has_null(entry.first)) {
            promoted.insert(entry.first);
        }
    }
    return promoted;
}

}  // namespace

// pandas DataFrame dtype inference applied to a decoded batch: numeric columns that
// would be float64 in pandas (any null or float present) rewrite their int fragments
// to float spellings (exact double values, pandas rendering), like pd.read_json /
// pd.DataFrame(records) do before any stage sees the data. Columns pandas keeps as
// int64, object or bool are untouched.
void unify_batch_column_types(DocumentBatch& batch) {
    const std::unordered_set<std::string> promoted = promoted_numeric_columns(batch);
    for (auto& record : batch.records) {
        for (const auto& column : promoted) {
            const auto it = record.find(column);
            if (it != record.end() && detail::fragment_is_int(it->second)) {
                it->second =
                    detail::pandas_json_double(detail::fragment_to_double(it->second));
            }
        }
    }
}

void write_jsonl(const DocumentBatch& batch, std::ostream& output,
                 const std::vector<std::string>& fields, bool force_ascii) {
    const std::unordered_set<std::string> columns(batch.columns.begin(), batch.columns.end());
    std::unordered_set<std::string> selected;
    for (const auto& field : fields) {
        if (!columns.count(field)) {
            throw std::invalid_argument("missing JSONL output column: " + field);
        }
        if (!selected.insert(field).second ||
            (columns.size() != batch.columns.size() && std::count(batch.columns.begin(), batch.columns.end(), field) > 1)) {
            throw std::invalid_argument("duplicate JSONL output column: " + field);
        }
    }
    if (batch.records.empty() || fields.empty()) {
        if (!output.put('\n')) {
            throw std::runtime_error("failed to write JSONL output");
        }
        return;
    }
    // Columns retyped to float64 render every number through pandas_json_double;
    // nested numbers inside objects/arrays pass through unnormalized (documented).
    const std::unordered_set<std::string> promoted = promoted_numeric_columns(batch);
    std::string line;
    for (const auto& record : batch.records) {
        line.clear();
        line.push_back('{');
        bool first = true;
        for (const auto& column : fields) {
            if (!first) {
                line.push_back(',');
            }
            first = false;
            Parser::quote(column, line, force_ascii);
            line.push_back(':');
            const auto field = record.find(column);
            if (field == record.end()) {
                line += "null";
            } else if (promoted.count(column) && detail::fragment_is_number(field->second)) {
                line += detail::pandas_json_double(detail::fragment_to_double(field->second));
            } else {
                line += Parser(field->second, column, force_ascii).render_value();
            }
        }
        line.push_back('}');
        output << line << '\n';
        if (!output) {
            throw std::runtime_error("failed to write JSONL output");
        }
    }
    if (!output) {
        throw std::runtime_error("failed to write JSONL output");
    }
}

}  // namespace curator
