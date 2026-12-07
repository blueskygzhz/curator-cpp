// Ports of upstream modifiers/string/*.py (line_remover, quotation_remover, slicer,
// url_remover, markdown_remover, newline_normalizer) plus doc_modifier.py batch plumbing.

#include "curator/stages/text/modifiers/string.h"

#include "curator/python_semantics.h"
#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <stdexcept>
#include <utility>
#include <vector>

namespace curator {
namespace {

using CodePoints = std::vector<unsigned>;

CodePoints to_code_points(const std::string& text) {
    CodePoints points;
    points.reserve(text.size());
    for (std::size_t i = 0; i < text.size();) {
        points.push_back(next_utf8_code_point(text, i));
    }
    return points;
}

std::string from_code_points(const CodePoints& points, std::size_t begin, std::size_t end) {
    std::string out;
    for (std::size_t i = begin; i < end; ++i) {
        append_utf8_code_point(out, points[i]);
    }
    return out;
}

std::size_t find_sequence(const CodePoints& haystack, const CodePoints& needle, std::size_t from, bool reverse) {
    // Python str.find("") returns `from` and str.rfind("") returns len(text).
    if (needle.empty()) {
        return reverse ? haystack.size() : from;
    }
    if (needle.size() > haystack.size()) {
        return std::string::npos;
    }
    if (!reverse) {
        for (std::size_t i = from; i + needle.size() <= haystack.size(); ++i) {
            if (std::equal(needle.begin(), needle.end(), haystack.begin() + i)) {
                return i;
            }
        }
        return std::string::npos;
    }
    for (std::size_t i = haystack.size() - needle.size() + 1; i-- > from;) {
        if (std::equal(needle.begin(), needle.end(), haystack.begin() + i)) {
            return i;
        }
    }
    return std::string::npos;
}

std::string python_strip(const std::string& text) {
    const auto points = to_code_points(text);
    std::size_t begin = 0;
    std::size_t end = points.size();
    while (begin < end && is_python_whitespace(points[begin])) {
        ++begin;
    }
    while (end > begin && is_python_whitespace(points[end - 1])) {
        --end;
    }
    return from_code_points(points, begin, end);
}

std::string python_slice(const CodePoints& points, long long start, long long stop) {
    const auto length = static_cast<long long>(points.size());
    const auto clamp = [length](long long index) {
        if (index < 0) {
            index += length;
        }
        if (index < 0) {
            index = 0;
        }
        if (index > length) {
            index = length;
        }
        return index;
    };
    const auto begin = clamp(start);
    const auto end = clamp(stop);
    if (begin >= end) {
        return std::string();
    }
    return from_code_points(points, static_cast<std::size_t>(begin), static_cast<std::size_t>(end));
}

bool case_insensitive_equal(unsigned code_point, char ascii_lower) {
    const auto lower = static_cast<unsigned>(ascii_lower);
    const auto upper = static_cast<unsigned>(ascii_lower - ('a' - 'A'));
    if (code_point == lower || code_point == upper) {
        return true;
    }
    // Python re.IGNORECASE also matches characters whose upper/lower form matches.
    if (ascii_lower == 's' && code_point == 0x17f) {
        return true;
    }
    return ascii_lower == 'k' && code_point == 0x212a;
}

bool match_ascii(const CodePoints& points, std::size_t at, const char* letters) {
    for (std::size_t i = 0; letters[i]; ++i) {
        if (at + i >= points.size() || !case_insensitive_equal(points[at + i], letters[i])) {
            return false;
        }
    }
    return true;
}

bool match_literal(const CodePoints& points, std::size_t at, const char* literal) {
    for (std::size_t i = 0; literal[i]; ++i) {
        if (at + i >= points.size() || points[at + i] != static_cast<unsigned char>(literal[i])) {
            return false;
        }
    }
    return true;
}

// Length of the URL match starting at position i, or 0 when no alternative matches.
std::size_t match_url(const CodePoints& points, std::size_t i) {
    std::size_t prefix = 0;
    if (match_ascii(points, i, "http")) {
        prefix = 4;
        if (i + prefix < points.size() && case_insensitive_equal(points[i + prefix], 's')) {
            ++prefix;
        }
        if (match_literal(points, i + prefix, "://")) {
            prefix += 3;
        } else {
            prefix = 0;
        }
    }
    if (prefix == 0 && match_ascii(points, i, "www") && match_literal(points, i + 3, ".")) {
        prefix = 4;
    }
    if (prefix == 0) {
        return 0;
    }
    std::size_t end = i + prefix;
    while (end < points.size() && !is_python_whitespace(points[end])) {
        ++end;
    }
    return end == i + prefix ? 0 : end - i;
}

// Replaces open ... close pairs with the text between them, leftmost match first.
std::string sub_pair(const std::string& line, const std::string& open, const std::string& close) {
    std::string out;
    std::size_t i = 0;
    while (i < line.size()) {
        if (line.compare(i, open.size(), open) == 0) {
            const auto group_start = i + open.size();
            std::size_t found = std::string::npos;
            for (std::size_t k = group_start; k + close.size() <= line.size(); ++k) {
                if (line.compare(k, close.size(), close) == 0) {
                    found = k;
                    break;
                }
            }
            if (found != std::string::npos) {
                out.append(line, group_start, found - group_start);
                i = found + close.size();
                continue;
            }
        }
        out.push_back(line[i++]);
    }
    return out;
}

// Replaces [text](target) links with their target, matching the upstream non-greedy pattern.
std::string sub_link(const std::string& line) {
    std::string out;
    std::size_t i = 0;
    while (i < line.size()) {
        if (line[i] == '[') {
            bool matched = false;
            for (std::size_t j = i + 1; j < line.size(); ++j) {
                const auto bracket = line.find("](", j);
                if (bracket == std::string::npos) {
                    break;
                }
                const auto close = line.find(')', bracket + 2);
                if (close != std::string::npos) {
                    out.append(line, bracket + 2, close - (bracket + 2));
                    i = close + 1;
                    matched = true;
                    break;
                }
                j = bracket;
            }
            if (matched) {
                continue;
            }
        }
        out.push_back(line[i++]);
    }
    return out;
}

std::vector<std::string> split_lines(const std::string& text) {
    std::vector<std::string> lines;
    std::size_t start = 0;
    while (true) {
        const auto end = text.find('\n', start);
        lines.push_back(text.substr(start, end == std::string::npos ? end : end - start));
        if (end == std::string::npos) {
            break;
        }
        start = end + 1;
    }
    return lines;
}

std::string join_lines(const std::vector<std::string>& lines) {
    std::string out;
    for (std::size_t i = 0; i < lines.size(); ++i) {
        if (i) {
            out.push_back('\n');
        }
        out += lines[i];
    }
    return out;
}

bool has_column(const DocumentBatch& batch, const std::string& field) {
    return std::find(batch.columns.begin(), batch.columns.end(), field) != batch.columns.end();
}

}  // namespace

DocumentBatch DocumentModifier::modify_batch(DocumentBatch batch, const std::string& input_field,
                                             const std::string& output_field) const {
    if (batch.records.empty()) {
        return batch;
    }
    const std::string& target = output_field.empty() ? input_field : output_field;
    if (input_field.empty() || target.empty()) {
        throw std::invalid_argument("modifier fields must not be empty");
    }
    if (!has_column(batch, input_field)) {
        throw std::invalid_argument("missing input column: " + input_field);
    }
    if (!has_column(batch, target)) {
        batch.columns.push_back(target);
    }
    for (std::size_t i = 0; i < batch.records.size(); ++i) {
        auto& record = batch.records[i];
        const auto field = record.find(input_field);
        const auto start = field == record.end() ? std::string::npos
                                                 : field->second.find_first_not_of(" \t\r\n");
        if (start == std::string::npos || field->second[start] != '"') {
            throw std::invalid_argument("input column must contain strings: " + input_field);
        }
        record[target] = encode_json_string(modify_document(decode_json_string(field->second)));
    }
    return batch;
}

LineRemover::LineRemover(std::vector<std::string> patterns) : patterns_(std::move(patterns)) {}

std::string LineRemover::modify_document(const std::string& text) const {
    std::vector<std::string> kept;
    for (auto& line : split_lines(text)) {
        if (std::find(patterns_.begin(), patterns_.end(), line) == patterns_.end()) {
            kept.push_back(std::move(line));
        }
    }
    return join_lines(kept);
}

std::string QuotationRemover::modify_document(const std::string& text) const {
    const auto points = to_code_points(text);
    if (points.size() < 2 || points.front() != '"' || points.back() != '"') {
        return text;
    }
    const auto stripped = python_strip(text);
    if (to_code_points(stripped).size() <= 2) {
        return text;
    }
    const auto stripped_has_newline = stripped.find('\n') != std::string::npos;
    if (!stripped_has_newline) {
        return from_code_points(points, 1, points.size() - 1);
    }
    const auto first_newline = std::find(points.begin(), points.end(), static_cast<unsigned>('\n'));
    const auto first_line_end = static_cast<std::size_t>(first_newline - points.begin());
    if (first_line_end > 0 && points[first_line_end - 1] == '"') {
        return text;
    }
    return from_code_points(points, 1, points.size() - 1);
}

Slicer::Slicer(SlicerBound left, SlicerBound right, bool include_left, bool include_right, bool strip)
    : left_(std::move(left)), right_(std::move(right)), include_left_(include_left),
      include_right_(include_right), strip_(strip) {}

std::string Slicer::modify_document(const std::string& text) const {
    const auto points = to_code_points(text);
    long long left_index = 0;
    if (left_.kind == SlicerBound::Kind::Index) {
        left_index = left_.index;
    } else if (left_.kind == SlicerBound::Kind::Text) {
        const auto needle = to_code_points(left_.text);
        const auto found = find_sequence(points, needle, 0, false);
        if (found == std::string::npos) {
            return std::string();
        }
        left_index = static_cast<long long>(include_left_ ? found : found + needle.size());
    }

    long long right_index = static_cast<long long>(points.size());
    if (right_.kind == SlicerBound::Kind::Index) {
        right_index = right_.index;
    } else if (right_.kind == SlicerBound::Kind::Text) {
        const auto needle = to_code_points(right_.text);
        const auto found = find_sequence(points, needle, 0, true);
        if (found == std::string::npos) {
            return std::string();
        }
        right_index = static_cast<long long>(include_right_ ? found + needle.size() : found);
    }

    const auto result = python_slice(points, left_index, right_index);
    return strip_ ? python_strip(result) : result;
}

std::string UrlRemover::modify_document(const std::string& text) const {
    const auto points = to_code_points(text);
    std::string out;
    for (std::size_t i = 0; i < points.size();) {
        const auto length = match_url(points, i);
        if (length) {
            i += length;
            continue;
        }
        append_utf8_code_point(out, points[i++]);
    }
    return out;
}

std::string MarkdownRemover::modify_document(const std::string& text) const {
    std::vector<std::string> lines = split_lines(text);
    for (auto& line : lines) {
        line = sub_pair(line, "**", "**");
        line = sub_pair(line, "*", "*");
        line = sub_pair(line, "_", "_");
        line = sub_link(line);
    }
    return join_lines(lines);
}

std::string NewlineNormalizer::modify_document(const std::string& text) const {
    auto collapse = [](const std::string& value, const std::string& token) {
        std::string result;
        unsigned repeats = 0;
        for (std::size_t i = 0; i < value.size();) {
            if (value.compare(i, token.size(), token) == 0) {
                if (repeats < 2) {
                    result += token;
                    ++repeats;
                }
                i += token.size();
            } else {
                result.push_back(value[i++]);
                repeats = 0;
            }
        }
        return result;
    };
    return collapse(collapse(text, "\n"), "\r\n");
}

DocumentBatch NewlineNormalizer::process(DocumentBatch batch, const std::string& text_field) const {
    if (batch.records.empty()) {
        return batch;
    }
    if (!has_column(batch, text_field)) {
        throw std::invalid_argument("missing text column: " + text_field);
    }
    for (auto& record : batch.records) {
        const auto field = record.find(text_field);
        if (field == record.end()) {
            throw std::invalid_argument("text column must contain strings: " + text_field);
        }
        field->second = encode_json_string(modify_document(decode_json_string(field->second)));
    }
    return batch;
}

std::string NewlineNormalizerModifier::modify_document(const std::string& text) const {
    return normalizer_.modify_document(text);
}

}  // namespace curator
