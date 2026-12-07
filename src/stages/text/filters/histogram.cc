// Port of upstream filters/histogram/histogram.py HistogramFilter.

#include "curator/stages/text/filters/histogram.h"

#include "curator/python_semantics.h"
#include "detail.h"

#include <cstdlib>
#include <fstream>
#include <sstream>

namespace curator {
namespace fd = filter_detail;

HistogramFilter::HistogramFilter(const std::string& lang, double threshold, const std::string& cache_dir,
                                 const std::string& threshold_char)
    : threshold_(threshold) {
    // platformdirs.user_cache_dir() on Linux: $XDG_CACHE_HOME or ~/.cache.
    std::string root = cache_dir;
    if (root.empty()) {
        const char* xdg = std::getenv("XDG_CACHE_HOME");
        const char* home = std::getenv("HOME");
        root = xdg != nullptr && *xdg != '\0' ? xdg : home != nullptr ? std::string(home) + "/.cache" : ".";
    }
    // Upstream downloads the histograms when the cache is missing; this port requires them to
    // be present locally instead.
    const std::string path =
        root + "/histograms/checkpoint/edunov/cc60_multilingual/clean_hists/" + lang;
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        throw std::runtime_error("FileNotFoundError: [Errno 2] No such file or directory: '" + path + "'");
    }
    std::ostringstream bytes;
    bytes << input.rdbuf();
    const std::string raw = bytes.str();
    std::vector<unsigned> codes;
    try {
        for (std::size_t i = 0; i < raw.size();) {
            codes.push_back(fd::next_code_point(raw, i));
        }
    } catch (const std::invalid_argument&) {
        throw std::runtime_error("UnicodeDecodeError: 'utf-8' codec can't decode histogram file");
    }
    std::vector<unsigned> stop;
    try {
        for (std::size_t i = 0; i < threshold_char.size();) {
            stop.push_back(fd::next_code_point(threshold_char, i));
        }
    } catch (const std::invalid_argument&) {
        stop.clear();
    }
    const bool single_stop = stop.size() == 1;
    std::size_t line_start = 0;
    while (line_start < codes.size()) {
        const unsigned first = codes[line_start];
        if (single_stop && first == stop[0]) {
            break;
        }
        histogram_.push_back(first);
        const auto newline = std::find(codes.begin() + static_cast<std::ptrdiff_t>(line_start), codes.end(), '\n');
        line_start = static_cast<std::size_t>(newline - codes.begin()) + 1;
    }
    std::sort(histogram_.begin(), histogram_.end());
    histogram_.erase(std::unique(histogram_.begin(), histogram_.end()), histogram_.end());
}

Score HistogramFilter::score_document(const std::string& text) const {
    std::vector<unsigned> codes;
    for (std::size_t i = 0; i < text.size();) {
        codes.push_back(fd::next_code_point(text, i));
    }
    std::size_t begin = 0;
    std::size_t end = codes.size();
    while (begin < end && fd::is_python_space(codes[begin])) {
        ++begin;
    }
    while (end > begin && fd::is_python_space(codes[end - 1])) {
        --end;
    }
    std::size_t count = 0;
    for (std::size_t i = begin; i < end; ++i) {
        if (std::binary_search(histogram_.begin(), histogram_.end(), codes[i])) {
            ++count;
        }
    }
    if (codes.empty()) {
        // Upstream divides by len(text) and raises ZeroDivisionError for empty documents.
        throw std::runtime_error("ZeroDivisionError: division by zero");
    }
    return Score(static_cast<std::int64_t>(
        static_cast<double>(count) / static_cast<double>(codes.size()) > threshold_ ? 1 : 0));
}

bool HistogramFilter::keep_document(const Score& score) const { return score.value() == 1; }

}  // namespace curator
