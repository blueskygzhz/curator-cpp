// Port of the pure text helpers of upstream nemo_curator/stages/text/utils/text_utils.py.

#include "curator/stages/text/text_utils.h"

#include "curator/python_semantics.h"

namespace curator {

namespace {

// string.punctuation
const char kPunctuation[] = "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~";

bool is_punctuation(unsigned code) {
    if (code > 0x7f) {
        return false;
    }
    for (const char* p = kPunctuation; *p; ++p) {
        if (code == static_cast<unsigned char>(*p)) {
            return true;
        }
    }
    return false;
}

// Decodes text into code points (throwing on invalid UTF-8, like Python would on surrogates).
std::vector<unsigned> decode(const std::string& text) {
    std::vector<unsigned> out;
    for (std::size_t i = 0; i < text.size();) {
        out.push_back(next_utf8_code_point(text, i));
    }
    return out;
}

// Python str.strip() of the Unicode 13 whitespace set.
std::string strip_python_whitespace(const std::vector<unsigned>& code, std::size_t begin,
                                    std::size_t end) {
    while (begin < end && is_python_whitespace(code[begin])) {
        ++begin;
    }
    while (end > begin && is_python_whitespace(code[end - 1])) {
        --end;
    }
    std::string out;
    for (std::size_t i = begin; i < end; ++i) {
        append_utf8_code_point(out, code[i]);
    }
    return out;
}

std::vector<std::string> split_literal(const std::string& text, const std::string& separator) {
    std::vector<std::string> parts;
    if (separator.empty()) {
        // Python raises ValueError for an empty separator; upstream callers never do this,
        // but a single-element split is the least surprising stand-in. Documented deviation.
        parts.push_back(text);
        return parts;
    }
    std::size_t begin = 0;
    while (true) {
        const std::size_t pos = text.find(separator, begin);
        if (pos == std::string::npos) {
            parts.push_back(text.substr(begin));
            break;
        }
        parts.push_back(text.substr(begin, pos - begin));
        begin = pos + separator.size();
    }
    return parts;
}

}  // namespace

std::vector<std::string> get_paragraphs(const std::string& document) {
    return split_literal(document, "\n\n");
}

std::vector<std::string> get_sentences(const std::string& document) {
    std::vector<std::string> sentences;
    for (const std::string& line : split_literal(document, "\n")) {
        const auto code = decode(line);
        if (!strip_python_whitespace(code, 0, code.size()).empty()) {
            sentences.push_back(line);
        }
    }
    return sentences;
}

std::vector<std::vector<std::string>> get_ngrams(const std::vector<std::string>& input_list,
                                                 std::size_t n) {
    std::vector<std::vector<std::string>> out;
    if (n == 0 || n > input_list.size()) {
        return out;
    }
    for (std::size_t start = 0; start + n <= input_list.size(); ++start) {
        out.emplace_back(input_list.begin() + static_cast<std::ptrdiff_t>(start),
                         input_list.begin() + static_cast<std::ptrdiff_t>(start + n));
    }
    return out;
}

bool is_paragraph_indices_in_top_or_bottom_only(
    const std::vector<long long>& boilerplate_paragraph_indices, long long num_paragraphs) {
    if (static_cast<long long>(boilerplate_paragraph_indices.size()) == num_paragraphs) {
        return false;
    }
    long long num_top = 0;
    while (num_top < static_cast<long long>(boilerplate_paragraph_indices.size()) &&
           boilerplate_paragraph_indices[static_cast<std::size_t>(num_top)] == num_top) {
        ++num_top;
    }
    const std::size_t bottom_size =
        boilerplate_paragraph_indices.size() - static_cast<std::size_t>(num_top);
    for (std::size_t i = 0; i < bottom_size; ++i) {
        if (boilerplate_paragraph_indices[static_cast<std::size_t>(num_top) + i] !=
            num_paragraphs - static_cast<long long>(bottom_size) +
                static_cast<long long>(i)) {
            return false;
        }
    }
    return true;
}

std::string remove_punctuation(const std::string& str_in) {
    std::string out;
    for (std::size_t i = 0; i < str_in.size();) {
        const unsigned cp = next_utf8_code_point(str_in, i);
        if (!is_punctuation(cp)) {
            append_utf8_code_point(out, cp);
        }
    }
    return out;
}

std::pair<std::vector<std::string>, std::vector<long long>> get_words(const std::string& text) {
    // Upstream order: text = text.lower(); text = remove_punctuation(text).
    const std::string lowered = remove_punctuation(python_lower(text));
    const auto code = decode(lowered);
    std::vector<std::string> words;
    std::vector<long long> word_start_char_positions;
    if (!code.empty()) {
        std::size_t prev = 0;
        for (std::size_t i = 0; i < code.size(); ++i) {
            if (code[i] != ' ' && (i == 0 || code[i - 1] == ' ')) {
                word_start_char_positions.push_back(static_cast<long long>(i));
                if (i != 0) {
                    words.push_back(strip_python_whitespace(code, prev, i));
                }
                prev = i;
            }
        }
        words.push_back(strip_python_whitespace(code, prev, code.size()));
        if (!words.empty() && words[0].empty()) {
            words.erase(words.begin());
        }
    }
    return {words, word_start_char_positions};
}

}  // namespace curator
