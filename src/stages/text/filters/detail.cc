#include "detail.h"

namespace curator {
namespace filter_detail {

void require_whitespace_splitter(std::string lang) {
    for (char& c : lang) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c - 'A' + 'a');
        }
    }
    if (lang == "zh" || lang == "ja") {
        throw std::invalid_argument("lang=" + lang + " requires the upstream Jieba or MeCab tokenizer");
    }
}

bool is_python_space(unsigned code) { return is_python_whitespace(code); }

unsigned next_code_point(const std::string& text, std::size_t& i) { return next_utf8_code_point(text, i); }

WordLengths word_lengths(const std::string& text) {
    WordLengths result;
    std::int64_t current = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (is_python_space(next_code_point(text, i))) {
            current = 0;
        } else {
            result.count += (current == 0);
            ++result.total;
            result.longest = std::max(result.longest, ++current);
        }
    }
    return result;
}

bool ascii_digit(unsigned c) { return c >= '0' && c <= '9'; }
bool ascii_alpha(unsigned c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'); }
bool ascii_hex(unsigned c) { return ascii_digit(c) || (c >= 'A' && c <= 'F') || (c >= 'a' && c <= 'f'); }

bool one_of(unsigned code, const char* chars) {
    for (; *chars; ++chars) {
        if (code == static_cast<unsigned char>(*chars)) {
            return true;
        }
    }
    return false;
}

Score fraction(std::size_t part, std::size_t total, double empty_value) {
    return Score(total ? static_cast<double>(part) / total : empty_value);
}

std::size_t url_token_size(const std::string& text, std::size_t i) {
    if (i >= text.size()) {
        return 0;
    }
    const auto c = static_cast<unsigned char>(text[i]);
    if (ascii_alpha(c) || ascii_digit(c) || one_of(c, "$-_@.&+/:=?#~!*(),")) {
        return 1;
    }
    if (c == '%' && text.size() - i >= 3 && ascii_hex(text[i + 1]) && ascii_hex(text[i + 2])) {
        return 3;
    }
    return 0;
}

std::vector<std::string> find_urls(const std::string& text) {
    std::vector<std::string> urls;
    std::size_t search = 0;
    while (true) {
        const auto http = text.find("http://", search);
        const auto https = text.find("https://", search);
        const auto start = https == std::string::npos ? http
                         : http == std::string::npos ? https
                                                     : std::min(http, https);
        if (start == std::string::npos) {
            break;
        }
        std::size_t i = start + (text.compare(start, 8, "https://") == 0 ? 8 : 7);
        while (i < text.size()) {
            const auto size = url_token_size(text, i);
            if (size == 0) {
                break;
            }
            i += size;
        }
        // The upstream pattern requires at least one token after the scheme.
        if (i > start + (text.compare(start, 8, "https://") == 0 ? 8 : 7)) {
            urls.push_back(text.substr(start, i - start));
            search = i;
        } else {
            search = start + 1;
        }
    }
    return urls;
}

std::vector<Segment> segments(const std::string& text, bool paragraphs, bool keep_blank) {
    std::vector<Segment> result;
    const std::string separator = paragraphs ? "\n\n" : "\n";
    bool any_non_space = false;
    std::size_t start = 0;
    while (true) {
        const auto end = text.find(separator, start);
        Segment part{text.substr(start, end == std::string::npos ? end : end - start), 0, 0, 0, 0};
        bool non_space = false;
        for (std::size_t i = 0; i < part.data.size(); ++part.length) {
            const auto code = next_code_point(part.data, i);
            if (!is_python_space(code)) {
                if (!non_space) {
                    part.first_non_space = code;
                }
                non_space = true;
                part.last_non_space = code;
                part.end = i;
            }
        }
        any_non_space |= non_space;
        if (paragraphs || non_space) {
            result.push_back(std::move(part));
        }
        if (end == std::string::npos) {
            break;
        }
        start = end + separator.size();
    }
    if (!any_non_space && !keep_blank) {
        result.clear();
    }
    return result;
}

Score uniqueness(const std::string& text, bool paragraphs, bool by_char) {
    std::unordered_set<std::string> seen;
    std::size_t total = 0, unique = 0;
    auto parts = segments(text, paragraphs);
    for (auto& part : parts) {
        const auto weight = by_char ? part.length : 1;
        total += weight;
        if (seen.insert(std::move(part.data)).second) {
            unique += weight;
        }
    }
    return fraction(unique, total, 0.0);
}

bool is_alphabetic(unsigned c) {
    const auto* first = detail::regex_alpha_boundaries;
    const auto* last = first + sizeof(detail::regex_alpha_boundaries) / sizeof(*first);
    return (std::upper_bound(first, last, c) - first) % 2 != 0;
}

std::vector<Token> tokenize(const std::string& text, std::size_t& length, bool check_alpha) {
    std::vector<Token> words;
    Token word;
    std::size_t start = 0;
    length = 0;
    for (std::size_t i = 0; i < text.size(); ++length) {
        const auto offset = i;
        const auto code = next_code_point(text, i);
        if (is_python_space(code)) {
            if (word.length) {
                word.text = text.substr(start, offset - start);
                words.push_back(std::move(word));
                word = Token();
            }
        } else {
            if (!word.length++) {
                start = offset;
            }
            if (check_alpha && !word.alphabetic) {
                word.alphabetic = is_alphabetic(code);
            }
        }
    }
    if (word.length) {
        word.text = text.substr(start);
        words.push_back(std::move(word));
    }
    return words;
}

const char* const ellipsis_marks[] = {"...", "[...]", "…", "(...)", "[…]", "-»", "read more..", "read more"};

std::string python_prefix(const std::string& text, std::int64_t limit) {
    std::vector<std::size_t> offsets;
    for (std::size_t i = 0; i < text.size();) {
        offsets.push_back(i);
        next_code_point(text, i);
    }
    offsets.push_back(text.size());
    const auto length = static_cast<std::int64_t>(offsets.size()) - 1;
    std::int64_t end = limit;
    if (end < 0) {
        end += length;
    }
    end = std::max<std::int64_t>(0, std::min(end, length));
    return text.substr(0, offsets[static_cast<std::size_t>(end)]);
}

std::string lowercase_for_english_matching(const std::string& text) {
    std::string result;
    result.reserve(text.size());
    for (std::size_t i = 0; i < text.size();) {
        const auto start = i;
        const auto code = next_code_point(text, i);
        if (code >= 'A' && code <= 'Z') {
            result.push_back(static_cast<char>(code + ('a' - 'A')));
        } else if (code == 0x212a) {
            result.push_back('k');
        } else if (code == 0x130) {
            result += "i\xcc\x87";
        } else if (code == 0x17f) {
            // U+017F LATIN SMALL LETTER LONG S folds to s in str.lower().
            result.push_back('s');
        } else {
            result.append(text, start, i - start);
        }
    }
    return result;
}

std::string join_ngram(const std::vector<Token>& words, std::size_t start, std::size_t n) {
    std::string joined = words[start].text;
    for (std::size_t j = 1; j < n; ++j) {
        joined += ' ';
        joined += words[start + j].text;
    }
    return joined;
}

std::string collapse_newlines(const std::string& text, const std::string& token) {
    std::string result;
    unsigned repeats = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (text.compare(i, token.size(), token) == 0) {
            if (repeats < 2) {
                result += token;
                ++repeats;
            }
            i += token.size();
        } else {
            result.push_back(text[i++]);
            repeats = 0;
        }
    }
    return result;
}

}  // namespace filter_detail
}  // namespace curator
