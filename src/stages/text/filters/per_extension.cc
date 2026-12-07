// Port of upstream PerExtensionFilter (nemo_curator/stages/text/filters/heuristic/code/code.py).
//
// It reproduces the Python building blocks the filter depends on: csv.reader over open(path),
// csv.DictReader, int(), float(), str.lower(), repr() and str.isalpha().
//
// Deliberate deviations from upstream:
//   * The KeyError diagnostic is written to stderr instead of stdout, because stdout carries the
//     JSONL data channel. The message text itself is identical.
//   * The metadata file is decoded as UTF-8; Python uses locale.getpreferredencoding().
//   * Unicode tables come from CPython 3.10.16 (Unicode 13.0.0). CPython 3.10 rejects NUL bytes in
//     CSV input, so this port does too; CPython 3.11+ accepts them.
//   * `lang=None` is not exposed. Upstream annotates it as str and score_document would raise
//     AttributeError for None anyway.
//   * Construction failures exit with status 2 and scoring failures with status 1.

#include "curator/python_semantics.h"
#include "curator/stages/text/filters/per_extension.h"

#include "detail/python_semantics.h"

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace curator {
namespace {

using detail::decode_utf8;
using detail::is_number_space;
using detail::python_decimal_value;
using detail::python_isalpha;
using detail::python_isprintable;

// csv.field_size_limit() default in CPython.
const std::size_t csv_field_limit = 131072;

std::string hex_escape(char prefix, unsigned value, int width) {
    static const char digits[] = "0123456789abcdef";
    std::string out(1, '\\');
    out.push_back(prefix);
    for (int shift = (width - 1) * 4; shift >= 0; shift -= 4) {
        out.push_back(digits[(value >> shift) & 0xfu]);
    }
    return out;
}

// repr() of a str.
std::string python_repr(const std::string& text) {
    const std::vector<unsigned> codes = decode_utf8(text);
    bool has_single = false;
    bool has_double = false;
    for (unsigned code : codes) {
        if (code == '\'') {
            has_single = true;
        } else if (code == '"') {
            has_double = true;
        }
    }
    const char quote = (has_single && !has_double) ? '"' : '\'';
    std::string out;
    out.push_back(quote);
    for (unsigned code : codes) {
        if (code == static_cast<unsigned>(quote) || code == '\\') {
            out.push_back('\\');
            append_utf8_code_point(out, code);
        } else if (code == '\t') {
            out += "\\t";
        } else if (code == '\n') {
            out += "\\n";
        } else if (code == '\r') {
            out += "\\r";
        } else if (code < 0x20u || code == 0x7fu) {
            out += hex_escape('x', code, 2);
        } else if (code < 0x7fu || python_isprintable(code)) {
            append_utf8_code_point(out, code);
        } else if (code < 0x100u) {
            out += hex_escape('x', code, 2);
        } else if (code < 0x10000u) {
            out += hex_escape('u', code, 4);
        } else {
            out += hex_escape('U', code, 8);
        }
    }
    out.push_back(quote);
    return out;
}

std::string python_repr_pair(const std::string& first, const std::string& second) {
    return "(" + python_repr(first) + ", " + python_repr(second) + ")";
}

// ---- int() / float() ---------------------------------------------------------------------

struct PythonInt {
    PythonInt() : negative(false) {}
    bool negative;
    std::string digits;  // Magnitude without leading zeros; "0" for zero.
};

// Returns false when int() would raise ValueError.
bool parse_python_int(const std::string& text, PythonInt& out) {
    const std::vector<unsigned> codes = decode_utf8(text);
    std::size_t begin = 0;
    std::size_t end = codes.size();
    while (begin < end && is_number_space(codes[begin])) {
        ++begin;
    }
    while (begin < end && is_number_space(codes[end - 1])) {
        --end;
    }
    if (begin == end) {
        return false;
    }
    bool negative = false;
    if (codes[begin] == '+' || codes[begin] == '-') {
        negative = codes[begin] == '-';
        ++begin;
    }
    std::string digits;
    for (std::size_t i = begin; i < end; ++i) {
        if (codes[i] == '_') {
            // PEP 515: an underscore must sit between two digits.
            if (i == begin || i + 1 == end || python_decimal_value(codes[i - 1]) < 0 ||
                python_decimal_value(codes[i + 1]) < 0) {
                return false;
            }
            continue;
        }
        const int digit = python_decimal_value(codes[i]);
        if (digit < 0) {
            return false;
        }
        digits.push_back(static_cast<char>('0' + digit));
    }
    if (digits.empty()) {
        return false;
    }
    const std::size_t first = digits.find_first_not_of('0');
    out.digits = first == std::string::npos ? std::string("0") : digits.substr(first);
    out.negative = negative && out.digits != "0";
    return true;
}

bool ascii_digit(char c) { return c >= '0' && c <= '9'; }

// Returns false when float() would raise ValueError.
bool parse_python_float(const std::string& text, double& out) {
    const std::vector<unsigned> codes = decode_utf8(text);
    std::size_t begin = 0;
    std::size_t end = codes.size();
    while (begin < end && is_number_space(codes[begin])) {
        ++begin;
    }
    while (begin < end && is_number_space(codes[end - 1])) {
        --end;
    }
    if (begin == end) {
        return false;
    }
    std::string cleaned;
    cleaned.reserve(end - begin);
    for (std::size_t i = begin; i < end; ++i) {
        if (codes[i] == '_') {
            if (i == begin || i + 1 == end || python_decimal_value(codes[i - 1]) < 0 ||
                python_decimal_value(codes[i + 1]) < 0) {
                return false;
            }
            continue;
        }
        const int digit = python_decimal_value(codes[i]);
        if (digit >= 0) {
            cleaned.push_back(static_cast<char>('0' + digit));
        } else if (codes[i] < 0x80u) {
            cleaned.push_back(static_cast<char>(codes[i]));
        } else {
            return false;
        }
    }
    std::size_t start = 0;
    if (start < cleaned.size() && (cleaned[start] == '+' || cleaned[start] == '-')) {
        ++start;
    }
    const std::string rest = cleaned.substr(start);
    std::string lowered = rest;
    for (char& c : lowered) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c - 'A' + 'a');
        }
    }
    if (lowered != "inf" && lowered != "infinity" && lowered != "nan") {
        std::size_t i = 0;
        std::size_t integer_digits = 0;
        while (i < rest.size() && ascii_digit(rest[i])) {
            ++i;
            ++integer_digits;
        }
        std::size_t fraction_digits = 0;
        if (i < rest.size() && rest[i] == '.') {
            ++i;
            while (i < rest.size() && ascii_digit(rest[i])) {
                ++i;
                ++fraction_digits;
            }
        }
        if (integer_digits + fraction_digits == 0) {
            return false;
        }
        if (i < rest.size() && (rest[i] == 'e' || rest[i] == 'E')) {
            ++i;
            if (i < rest.size() && (rest[i] == '+' || rest[i] == '-')) {
                ++i;
            }
            std::size_t exponent_digits = 0;
            while (i < rest.size() && ascii_digit(rest[i])) {
                ++i;
                ++exponent_digits;
            }
            if (exponent_digits == 0) {
                return false;
            }
        }
        if (i != rest.size()) {
            return false;
        }
    }
    char* stop = nullptr;
    const double value = std::strtod(cleaned.c_str(), &stop);
    if (stop != cleaned.c_str() + cleaned.size()) {
        return false;
    }
    out = value;
    return true;
}

// ---- csv.reader over open(path) ----------------------------------------------------------

std::string read_file_bytes(const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        throw std::runtime_error("FileNotFoundError: [Errno 2] No such file or directory: " + python_repr(path));
    }
    std::ostringstream buffer;
    buffer << input.rdbuf();
    if (input.bad()) {
        throw std::runtime_error("OSError: [Errno 5] Input/output error: " + python_repr(path));
    }
    return buffer.str();
}

// open() in text mode translates "\r\n" and lone "\r" into "\n".
std::string translate_newlines(const std::string& raw) {
    std::string out;
    out.reserve(raw.size());
    for (std::size_t i = 0; i < raw.size(); ++i) {
        if (raw[i] != '\r') {
            out.push_back(raw[i]);
            continue;
        }
        out.push_back('\n');
        if (i + 1 < raw.size() && raw[i + 1] == '\n') {
            ++i;
        }
    }
    return out;
}

// File iteration yields lines that keep their trailing "\n"; a final line may lack it.
std::vector<std::string> split_lines(const std::string& text) {
    std::vector<std::string> lines;
    std::size_t start = 0;
    while (start < text.size()) {
        const std::size_t newline = text.find('\n', start);
        if (newline == std::string::npos) {
            lines.push_back(text.substr(start));
            break;
        }
        lines.push_back(text.substr(start, newline - start + 1));
        start = newline + 1;
    }
    return lines;
}

class CsvReader {
public:
    explicit CsvReader(std::vector<std::string> lines) : lines_(std::move(lines)) {}

    // Returns false where CPython's reader raises StopIteration.
    bool next(std::vector<std::string>& record) {
        fields_.clear();
        field_.clear();
        field_len_ = 0;
        state_ = State::StartRecord;
        while (true) {
            if (next_line_ >= lines_.size()) {
                if (field_len_ != 0 || state_ == State::InQuotedField) {
                    save_field();
                    record = fields_;
                    return true;
                }
                return false;
            }
            const std::string& line = lines_[next_line_++];
            std::vector<unsigned> codes;
            try {
                for (std::size_t i = 0; i < line.size();) {
                    codes.push_back(next_utf8_code_point(line, i));
                }
            } catch (const std::invalid_argument&) {
                throw std::runtime_error("UnicodeDecodeError: 'utf-8' codec can't decode metadata file");
            }
            for (unsigned code : codes) {
                if (code == 0) {
                    throw std::runtime_error("_csv.Error: line contains NUL");
                }
                process(code, false);
            }
            process(0, true);
            if (state_ == State::StartRecord) {
                record = fields_;
                return true;
            }
        }
    }

private:
    enum class State { StartRecord, StartField, InField, InQuotedField, QuoteInQuotedField, EatCrNl };

    void add_char(unsigned code) {
        if (field_len_ >= csv_field_limit) {
            throw std::runtime_error("_csv.Error: field larger than field limit (131072)");
        }
        append_utf8_code_point(field_, code);
        ++field_len_;
    }

    void save_field() {
        fields_.push_back(field_);
        field_.clear();
        field_len_ = 0;
    }

    void end_line(bool eol) {
        if (state_ == State::InQuotedField) {
            return;  // The record continues on the next line.
        }
        if (state_ == State::EatCrNl || state_ == State::StartRecord) {
            state_ = eol ? State::StartRecord : State::EatCrNl;
            return;
        }
        save_field();
        state_ = eol ? State::StartRecord : State::EatCrNl;
    }

    void process(unsigned code, bool eol) {
        if (eol || code == '\n' || code == '\r') {
            if (!eol && state_ == State::InQuotedField) {
                add_char(code);
                return;
            }
            end_line(eol);
            return;
        }
        if (state_ == State::EatCrNl) {
            throw std::runtime_error("_csv.Error: new-line character seen in unquoted field - do you need to open the "
                                     "file in universal-newline mode?");
        }
        if (code == ',') {
            if (state_ == State::InQuotedField) {
                add_char(code);
                return;
            }
            save_field();
            state_ = State::StartField;
            return;
        }
        if (code == '"') {
            switch (state_) {
                case State::StartRecord:
                case State::StartField:
                    state_ = State::InQuotedField;
                    return;
                case State::InQuotedField:
                    state_ = State::QuoteInQuotedField;
                    return;
                case State::QuoteInQuotedField:
                    add_char(code);
                    state_ = State::InQuotedField;
                    return;
                default:
                    add_char(code);
                    state_ = State::InField;
                    return;
            }
        }
        switch (state_) {
            case State::StartRecord:
            case State::StartField:
            case State::QuoteInQuotedField:
                add_char(code);
                state_ = State::InField;
                return;
            default:
                add_char(code);
                return;
        }
    }

    std::vector<std::string> lines_;
    std::size_t next_line_ = 0;
    State state_ = State::StartRecord;
    std::string field_;
    std::size_t field_len_ = 0;
    std::vector<std::string> fields_;
};

// ---- csv.DictReader ----------------------------------------------------------------------

struct CsvValue {
    CsvValue() : is_none(true) {}
    explicit CsvValue(std::string value) : is_none(false), text(std::move(value)) {}
    bool is_none;
    std::string text;
};

struct CsvDictRow {
    std::map<std::string, CsvValue> values;
    bool has_rest = false;
    std::vector<std::string> rest;  // csv.DictReader restkey (None) payload.
};

CsvDictRow make_dict_row(const std::vector<std::string>& fieldnames, const std::vector<std::string>& row) {
    CsvDictRow out;
    const std::size_t names = fieldnames.size();
    const std::size_t values = row.size();
    const std::size_t common = std::min(names, values);
    for (std::size_t i = 0; i < common; ++i) {
        out.values[fieldnames[i]] = CsvValue(row[i]);
    }
    if (names < values) {
        out.has_rest = true;
        out.rest.assign(row.begin() + static_cast<std::ptrdiff_t>(common), row.end());
    } else if (names > values) {
        for (std::size_t i = values; i < names; ++i) {
            out.values[fieldnames[i]] = CsvValue();  // restval
        }
    }
    return out;
}

class CsvDictReader {
public:
    explicit CsvDictReader(std::vector<std::string> lines) : reader_(std::move(lines)) {}

    bool next(CsvDictRow& out) {
        if (!fieldnames_read_) {
            fieldnames_read_ = true;
            if (reader_.next(fieldnames_)) {
                has_fieldnames_ = true;
            }
        }
        if (!has_fieldnames_) {
            return false;  // fieldnames is None, so next(reader) raises StopIteration.
        }
        std::vector<std::string> row;
        while (reader_.next(row)) {
            if (!row.empty()) {
                out = make_dict_row(fieldnames_, row);
                return true;
            }
        }
        return false;
    }

private:
    CsvReader reader_;
    bool fieldnames_read_ = false;
    bool has_fieldnames_ = false;
    std::vector<std::string> fieldnames_;
};

const CsvValue& require_column(const CsvDictRow& row, const std::string& name) {
    const auto it = row.values.find(name);
    if (it == row.values.end()) {
        throw std::runtime_error("KeyError: " + python_repr(name));
    }
    return it->second;
}

std::string require_text(const CsvDictRow& row, const std::string& name, const char* function) {
    const CsvValue& value = require_column(row, name);
    if (value.is_none) {
        throw std::runtime_error(std::string("TypeError: ") + function +
                                 "() argument must be a string, a bytes-like object or a real number, not "
                                 "'NoneType'");
    }
    return value.text;
}

// ---- document statistics -----------------------------------------------------------------

struct DocumentStats {
    std::size_t length = 0;      // len(source)
    std::size_t alphanum = 0;    // len(regex_alphanum.findall(source))
    std::size_t alphabetic = 0;  // sum(map(str.isalpha, source))
    std::size_t max_line = 0;    // max(len(x) for x in source.split("\n"))
    std::size_t lines = 0;       // len(source.split("\n"))
};

DocumentStats document_stats(const std::string& text) {
    DocumentStats stats;
    std::size_t current = 0;
    stats.lines = 1;
    for (std::size_t i = 0; i < text.size();) {
        const unsigned code = next_utf8_code_point(text, i);
        ++stats.length;
        if (code == '\n') {
            stats.max_line = std::max(stats.max_line, current);
            current = 0;
            ++stats.lines;
            ++stats.alphanum;
            continue;
        }
        ++current;
        const bool alphanum = (code >= 'a' && code <= 'z') || (code >= 'A' && code <= 'Z') ||
                              (code >= '0' && code <= '9') || code == '?' || code == '!' || code == ',' ||
                              code == '.';
        stats.alphanum += alphanum ? 1u : 0u;
        stats.alphabetic += python_isalpha(code) ? 1u : 0u;
    }
    stats.max_line = std::max(stats.max_line, current);
    return stats;
}

double alphanum_fraction(const DocumentStats& stats) {
    if (stats.length == 0) {
        // Upstream divides by len(source) and raises ZeroDivisionError for empty documents.
        throw std::runtime_error("ZeroDivisionError: division by zero");
    }
    return static_cast<double>(stats.alphanum) / static_cast<double>(stats.length);
}

}  // namespace

bool PerExtensionFilter::Key::operator<(const Key& other) const {
    if (lang_none != other.lang_none) {
        return lang_none < other.lang_none;
    }
    if (lang != other.lang) {
        return lang < other.lang;
    }
    if (ext_none != other.ext_none) {
        return ext_none < other.ext_none;
    }
    return ext < other.ext;
}

std::string PerExtensionFilter::format_language(const std::string& lang) {
    if (lang == "C#") {
        return "c-sharp";
    }
    if (lang == "F#") {
        return "f-sharp";
    }
    std::string formatted = python_lower(lang);
    for (char& c : formatted) {
        if (c == ' ') {
            c = '-';
        }
    }
    return formatted;
}

PerExtensionFilter::PerExtensionFilter(const std::string& lang, const std::string& extension,
                                       const std::string& metadata_file)
    : PerExtensionFilter(lang, extension, false, metadata_file) {}

PerExtensionFilter::PerExtensionFilter(const std::string& lang, const std::string& extension, bool extension_is_none,
                                       const std::string& metadata_file)
    : lang_(lang), extension_(extension), extension_none_(extension_is_none) {
    CsvDictReader reader(split_lines(translate_newlines(read_file_bytes(metadata_file))));
    CsvDictRow row;
    while (reader.next(row)) {
        const CsvValue& language = require_column(row, "language");
        if (language.is_none || language.text != lang) {
            continue;
        }
        // The assignment evaluates its value before its key, so parameter errors come first.
        Params params;
        params.include = require_column(row, "Include").text == "1";
        PythonInt line_max;
        if (parse_python_int(require_text(row, "Long_line_threshold", "int"), line_max)) {
            params.has_line_max = true;
            params.line_max_negative = line_max.negative;
            params.line_max_digits = line_max.digits;
            params.has_line_mean = line_max.digits != "0";
        }
        if (parse_python_float(require_text(row, "Alphanum_threshold", "float"), params.alphanum_frac)) {
            params.has_alphanum = true;
        }
        if (parse_python_float(require_text(row, "Alpha filter", "float"), params.alphabetic_frac)) {
            params.has_alphabetic = true;
        }
        Key key;
        key.lang_none = language.is_none;
        key.lang = language.text;
        const CsvValue& extension_value = require_column(row, "extension");
        key.ext_none = extension_value.is_none;
        key.ext = extension_value.text;
        entries_[key] = params;
    }
    if (entries_.empty()) {
        throw std::runtime_error("ValueError: Did not find filtering params corresponding to language: `" + lang +
                                 "` in: " + metadata_file);
    }
}

const PerExtensionFilter::Params* PerExtensionFilter::find(const Key& key) const {
    const auto it = entries_.find(key);
    return it == entries_.end() ? nullptr : &it->second;
}

Score PerExtensionFilter::score_document(const std::string& text) const {
    Key key;
    key.lang = format_language(lang_);
    key.ext = extension_none_ ? std::string() : extension_;
    const Params* params = find(key);
    if (params == nullptr) {
        // Upstream prints this to stdout; stdout carries JSONL here, so it goes to stderr.
        std::cerr << python_repr_pair(key.lang, key.ext) << ':' << (extension_none_ ? "None" : extension_)
                  << " not in ext_to_filter\n";
        return Score(static_cast<std::int64_t>(0));
    }
    if (!params->include) {
        return Score(static_cast<std::int64_t>(0));
    }
    const DocumentStats stats = document_stats(text);
    const double mean_length = (static_cast<double>(stats.length) + 1.0) / static_cast<double>(stats.lines) - 1.0;

    bool rejected = false;
    if (params->has_line_max && params->line_max_digits != "0") {
        // max_length > line_max with arbitrary-precision line_max.
        const std::string maximum = std::to_string(stats.max_line);
        rejected = params->line_max_negative ||
                   (maximum.size() > params->line_max_digits.size() ||
                    (maximum.size() == params->line_max_digits.size() && maximum > params->line_max_digits));
    }
    if (!rejected && params->has_line_mean && mean_length > 100.0) {
        rejected = true;
    }
    if (!rejected && params->has_alphanum && params->alphanum_frac != 0 &&
        alphanum_fraction(stats) < params->alphanum_frac) {
        rejected = true;
    }
    if (!rejected && params->has_alphabetic && params->alphabetic_frac != 0 &&
        static_cast<double>(stats.alphabetic) < params->alphabetic_frac * static_cast<double>(stats.length)) {
        rejected = true;
    }
    return Score(static_cast<std::int64_t>(rejected ? 0 : 1));
}

bool PerExtensionFilter::keep_document(const Score& score) const { return score.value() != 0; }

}  // namespace curator
