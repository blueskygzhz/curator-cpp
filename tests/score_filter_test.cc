#include "curator/backends/base.h"
#include "curator/backends/internal/raft/ray_comms.h"
#include "curator/backends/ray_actor_pool/executor.h"
#include "curator/backends/ray_actor_pool/utils.h"
#include "curator/backends/ray_data/diagnostics.h"
#include "curator/backends/ray_data/utils.h"
#include "curator/backends/slurm_array.h"
#include "curator/backends/utils.h"
#include "curator/backends/xenna/adapter.h"
#include "curator/backends/xenna/executor.h"
#include "curator/stages/detail/fragments.h"
#include "curator/eval/llm_judge.h"
#include "curator/pipeline/pipeline.h"
#include "curator/pipeline/workflow.h"
#include "curator/stages/base.h"
#include "curator/stages/text/filters/code.h"
#include "curator/stages/text/filters/heuristic.h"
#include "curator/stages/text/filters/per_extension.h"
#include "curator/stages/text/filters/score_filter.h"
#include "curator/tasks/sentinels.h"
#include "curator/tasks/interleaved.h"
#include "curator/tasks/video.h"
#include "curator/stages/text/modifiers/c4.h"
#include "curator/stages/text/modifiers/modifier.h"
#include "curator/stages/text/modifiers/string.h"
#include "curator/stages/text/modules.h"
#include "curator/stages/text/constants.h"
#include "curator/stages/text/text_utils.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/resources.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/specs.h"
#include "curator/third_party/cosmos_xenna/utils/approx.h"
#include "curator/utils/file_utils.h"
#include "curator/utils/grouping.h"
#include "curator/utils/hash_utils.h"

#include "curator/stages/text/io/jsonl.h"
#include "curator/stages/text/io/writer/utils.h"
#include "curator/stages/interleaved/filter/image_to_text_ratio.h"
#include "curator/stages/interleaved/utils/constants.h"
#include "curator/stages/interleaved/utils/validation_utils.h"
#include "curator/stages/math/download/mime_types.h"
#include "curator/stages/math/modifiers/merge_chunks.h"
#include "curator/stages/synthetic/nemotron_cc/prompts.h"
#include "curator/stages/synthetic/omni/utils/conversation.h"
#include "curator/core/constants.h"
#include "curator/core/serve/constants.h"
#include "curator/metrics/constants.h"
#include "curator/stages/deduplication/fuzzy/utils.h"
#include "curator/stages/text/models/utils.h"
#include "curator/tasks/file_group.h"
#include "curator/tasks/lance.h"
#include "curator/tasks/ocr.h"
#include "curator/utils/column_utils.h"
#include "curator/utils/decoder_utils.h"
#include "curator/utils/prompts.h"
#include "curator/utils/writer_utils.h"

#include <algorithm>
#include <cstdio>
#include <functional>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

void check(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void check_filters() {
    const curator::WordCountFilter words(2, 2);
    const curator::LongWordFilter longest(2);
    const curator::MeanWordLengthFilter mean(1.5, 1.5);
    const std::string text = "e\xcc\x81\xe3\x80\x80\xf0\x9f\x99\x82";
    check(words.score_document(text).value() == 2, "word count did not split Unicode whitespace");
    check(longest.keep_document(longest.score_document(text)), "longest-word cutoff must be inclusive");
    check(mean.keep_document(mean.score_document(text)), "mean word length must use Unicode code points");
    check(longest.score_document("\xc2\xa0").value() == 3, "blank text must score one past the limit");
    check(mean.score_document("").to_json() == "0.0", "blank mean must retain its floating-point type");
}

void check_chain() {
    auto count = std::make_shared<curator::WordCountFilter>(1, 2);
    auto longest = std::make_shared<curator::LongWordFilter>(2);
    const curator::ScoreFilter stage({count, longest}, {"text", "body"}, {"score", "score"}, {false, true});
    check(stage.name() == "score_filter_chain_of_word_count_max_word_length", "incorrect stage name");
    std::istringstream input("{\"text\":\"z\",\"body\":\"long\",\"score\":-1}\n"
                             "{\"text\":\"zz\",\"body\":\"no\",\"id\":2}\n"
                             "{\"text\":\"\",\"body\":null,\"id\":3}\n");
    const auto batch = stage.process(curator::read_jsonl(input));
    check(batch.records.size() == 1 && batch.records.front().at("score") == "4", "wrong filter order or writeback");
    std::ostringstream output;
    curator::write_jsonl(batch, output);
    check(output.str() == "{\"text\":\"z\",\"body\":\"long\",\"score\":4,\"id\":null}\n", "wrong batch schema");

    const curator::ScoreFilter broadcast({count, longest}, {"text"}, {"words", "long"}, {false});
    std::istringstream same_field("{\"text\":\"a bb\"}\n");
    const auto kept = broadcast.process(curator::read_jsonl(same_field));
    check(kept.records.size() == 1 && kept.records.front().at("long") == "2", "scalar options were not broadcast");

    std::istringstream discarded("{\"text\":\"\",\"body\":null}\n");
    const auto empty = stage.process(curator::read_jsonl(discarded));
    check(empty.records.empty() && empty.columns.empty(), "empty pandas mask semantics were not retained");

    bool rejected = false;
    try {
        const curator::ScoreFilter invalid({count, longest}, {"text"}, {"one_score_field"}, {false});
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    check(rejected, "upstream does not broadcast a shared score_field");
}

void check_split_stages() {
    auto words = std::make_shared<curator::WordCountFilter>(2, 3);
    auto longest = std::make_shared<curator::LongWordFilter>(4);
    const curator::stages::Score score({words, longest}, {"words", "long"});
    const curator::stages::Filter filter({words, longest}, {"words", "long"}, {false, true});
    check(score.name() == "score_chain_of_word_count_max_word_length", "wrong score stage name");
    check(filter.name() == "filter_chain_of_word_count_max_word_length", "wrong filter stage name");

    std::istringstream input("{\"text\":\"large AND\",\"words\":-1}\n{\"text\":\"a b\",\"words\":99}\n");
    const auto scored = score.process(curator::read_jsonl(input));
    check(scored.records.size() == 2 && scored.records.front().at("words") == "2", "Score dropped a row or failed to overwrite");
    const auto filtered = filter.process(scored);
    check(filtered.records.size() == 1 && filtered.records.front().at("long") == "5", "Filter did not use stored scores");
    const auto empty = score.process(curator::DocumentBatch{{"text"}, {}});
    check(empty.columns.size() == 1 && empty.columns.front() == "text", "Score modified an empty batch");

    std::istringstream numeric("{\"metric\":2e0}\n{\"metric\":3.001}\n");
    check(curator::stages::Filter(words, "metric").process(curator::read_jsonl(numeric)).records.size() == 1,
          "Filter did not accept finite JSON numbers");
    std::istringstream non_numeric("{\"metric\":\"2\"}\n");
    bool rejected = false;
    try {
        curator::stages::Filter(words, "metric").process(curator::read_jsonl(non_numeric));
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    check(rejected, "Filter silently coerced a string score");
}

void check_per_extension() {
    const std::string path = "curator-per-extension-meta.csv";
    {
        std::ofstream meta(path, std::ios::binary);
        meta << "extension,language,Include,Alphanum_threshold,Long_line_threshold,Alpha filter\n"
             << "cpp,c++,1,0.25,100,0.5\n"
             << "h,c++,0,,,\n"
             << ",c++,1,,500,\n";
    }
    const curator::PerExtensionFilter source("c++", "cpp", path);
    check(source.name() == std::string("per_extension_filter"), "wrong filter name");
    check(source.score_document("short").to_json() == "1", "a short file must be kept");
    check(source.keep_document(source.score_document("short")), "score 1 must be kept");
    check(source.score_document(std::string(300, 'a')).to_json() == "0", "long lines must be rejected");
    check(!source.keep_document(source.score_document(std::string(300, 'a'))), "score 0 must be dropped");

    const curator::PerExtensionFilter excluded("c++", "h", path);
    check(excluded.score_document("short").to_json() == "0", "Include=0 must reject every document");

    const curator::PerExtensionFilter empty("c++", "", true, path);
    check(empty.score_document("short").to_json() == "1", "extension None must map to the empty CSV key");
    check(empty.score_document(std::string(300, 'a')).to_json() == "0", "the mean line length must still apply");

    bool rejected = false;
    try {
        const curator::PerExtensionFilter missing("c++", "cpp", "curator-per-extension-missing.csv");
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    check(rejected, "a missing metadata file must fail like upstream");

    bool zero_division = false;
    try {
        source.score_document("");
    } catch (const std::runtime_error& error) {
        zero_division = std::string(error.what()).find("ZeroDivisionError") != std::string::npos;
    }
    check(zero_division, "empty documents must raise ZeroDivisionError");

    std::remove(path.c_str());
}

}  // namespace

void check_boilerplate_modifier() {
    const curator::BoilerPlateStringModifier modifier;
    check(std::string(modifier.name()) == "BoilerPlateStringModifier", "wrong modifier name");
    check(modifier.modify_document("clean document") == "clean document", "clean text must be untouched");
    check(modifier.modify_document("") == "", "empty text must stay empty");
    check(modifier.modify_document("privacy policy\n\nbody\n\nterms of use") == "body",
          "top and bottom boilerplate must be removed");
    check(modifier.modify_document("head\n\nprivacy policy\n\nmiddle\n\ntail") ==
              "head\n\nprivacy policy\n\nmiddle\n\ntail",
          "middle boilerplate must keep the document");
    check(modifier.modify_document("privacy policy\n\nterms of use") == "privacy policy\n\nterms of use",
          "all-boilerplate documents must be kept unchanged");
    check(modifier.modify_document("lorem ipsum\n\nbody") == "", "lorem ipsum must empty the document");
    check(modifier.modify_document("  PRIVACY POLICY  \n\nbody") == "body",
          "matching must use stripped lowercase paragraphs");
    check(modifier.modify_document("a\n\nb\nc\n\nuse cookies") == "a\n\nb\nc",
          "a trailing boilerplate paragraph must be removed");

    const curator::BoilerPlateStringModifier anywhere(false);
    check(anywhere.modify_document("head\n\nprivacy policy\n\nmiddle\n\ntail") == "",
          "remove_if_at_top_or_bottom=false must empty on any policy hit");
    check(anywhere.modify_document("privacy policy\n\nterms of use") == "",
          "remove_if_at_top_or_bottom=false must empty all-boilerplate documents");
    check(anywhere.modify_document("clean document") == "clean document",
          "remove_if_at_top_or_bottom=false must keep clean text");
}

void check_video_tasks() {
    curator::Clip clip;
    clip.span_start = 1.5;
    clip.span_end = 4.0;
    check(clip.duration() == 2.5, "clip duration must be span difference");

    curator::ClipStats stats;
    stats.num_passed = 2;
    stats.total_clip_duration = 3.0;
    stats.max_clip_duration = 2.0;
    curator::ClipStats other;
    other.num_passed = 1;
    other.num_with_webp = 5;
    other.total_clip_duration = 4.0;
    other.max_clip_duration = 1.0;
    stats.combine(other);
    check(stats.num_passed == 3 && stats.num_with_webp == 5, "clip stats must sum counters");
    check(stats.total_clip_duration == 7.0 && stats.max_clip_duration == 2.0, "clip stats must keep the max");

    curator::Video video("/tmp/x y.mp4");
    check(video.fraction() == 1.0, "zero-total videos must have fraction 1.0");
    check(video.weight() == 0, "unset size must give weight 0");
    video.metadata.has_size = true;
    video.metadata.size = 100;
    bool rejected = false;
    try {
        video.weight();
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    check(rejected, "unset duration must raise like upstream");
    video.metadata.has_duration = true;
    video.metadata.duration = 600;
    video.num_total_clips = 4;
    video.clip_count = 1;
    video.filtered_clip_count = 1;
    check(video.fraction() == 0.5, "fraction must count kept and filtered clips");
    check(video.weight() == 600.0 / 300 * 0.5, "weight must normalize to 5 minutes");
    check(!video.has_metadata(), "metadata with zero fields must be falsy");
    video.metadata.height = 1080;
    video.metadata.width = 1920;
    video.metadata.framerate = 30;
    video.metadata.num_frames = 18000;
    video.metadata.video_codec = "h264";
    check(video.has_metadata(), "all-truthy metadata must be present");
    check(video.input_path() == "/tmp/x y.mp4", "input path must round-trip");
    video.metadata.has_pixel_format = true;
    video.metadata.pixel_format = "yuv420p10le";
    check(video.is_10_bit_color(), "10le pixel format must read as 10-bit");
    video.metadata.pixel_format = "yuv420p";
    check(!video.is_10_bit_color(), "8-bit pixel format must not read as 10-bit");
    rejected = false;
    try {
        video.populate_metadata();
    } catch (const std::runtime_error& error) {
        rejected = std::string(error.what()).find("extract_video_metadata") != std::string::npos;
    }
    check(rejected, "populate_metadata must be an explicit rejection");
}

int main(int argc, char** argv) {
    try {
        if (argc == 2 && std::string(argv[1]) == "run-chain") {
            auto words = std::make_shared<curator::WordCountFilter>(1, 2);
            auto longest = std::make_shared<curator::LongWordFilter>(2);
            auto mean = std::make_shared<curator::MeanWordLengthFilter>(0, 10);
            const curator::ScoreFilter chain({words, longest, mean}, {"text", "body", "body"},
                                            {"score", "score", "mean"}, {false, true, false});
            curator::write_jsonl(chain.process(curator::read_jsonl(std::cin)), std::cout);
            return 0;
        }
        if (argc == 2 && (std::string(argv[1]) == "score" || std::string(argv[1]) == "filter")) {
            auto words = std::make_shared<curator::WordCountFilter>(2, 3);
            auto mean = std::make_shared<curator::MeanWordLengthFilter>(1.5, 3);
            const auto input = curator::read_jsonl(std::cin);
            if (std::string(argv[1]) == "score") {
                const curator::stages::Score score({words, mean}, {"words", "mean"});
                curator::write_jsonl(score.process(input), std::cout);
            } else {
                const curator::stages::Filter filter({words, mean}, {"words", "mean"}, {false, true});
                curator::write_jsonl(filter.process(input), std::cout);
            }
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "source-ref-build") {
            curator::DocumentBatch output;
            output.columns = {"ref"};
            const auto input = curator::read_jsonl(std::cin);
            for (const auto& record : input.records) {
                curator::SourceRef ref;
                auto fill_string = [&](const char* key, bool& has, std::string& slot) {
                    const auto it = record.find(key);
                    if (it != record.end() && it->second != "null") {
                        has = true;
                        slot = curator::decode_json_string(it->second);
                    }
                };
                auto fill_int = [&](const char* key, bool& has, long long& slot) {
                    const auto it = record.find(key);
                    if (it != record.end() && it->second != "null") {
                        has = true;
                        slot = std::strtoll(it->second.c_str(), nullptr, 10);
                    }
                };
                fill_string("path", ref.has_path, ref.path);
                fill_string("member", ref.has_member, ref.member);
                fill_int("byte_offset", ref.has_byte_offset, ref.byte_offset);
                fill_int("byte_size", ref.has_byte_size, ref.byte_size);
                fill_int("frame_index", ref.has_frame_index, ref.frame_index);
                curator::DocumentBatch::Record out;
                out["ref"] = curator::encode_json_string(curator::build_source_ref(ref));
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "source-ref-parse") {
            curator::DocumentBatch output;
            output.columns = {"path", "member", "byte_offset", "byte_size", "frame_index"};
            const auto input = curator::read_jsonl(std::cin);
            for (const auto& record : input.records) {
                const curator::SourceRef ref =
                    curator::parse_source_ref(curator::decode_json_string(record.at("ref")));
                curator::DocumentBatch::Record out;
                out["path"] = ref.has_path ? curator::encode_json_string(ref.path) : "null";
                out["member"] = ref.has_member ? curator::encode_json_string(ref.member) : "null";
                char buffer[32];
                std::snprintf(buffer, sizeof(buffer), "%lld", ref.byte_offset);
                out["byte_offset"] = ref.has_byte_offset ? buffer : "null";
                std::snprintf(buffer, sizeof(buffer), "%lld", ref.byte_size);
                out["byte_size"] = ref.has_byte_size ? buffer : "null";
                std::snprintf(buffer, sizeof(buffer), "%lld", ref.frame_index);
                out["frame_index"] = ref.has_frame_index ? buffer : "null";
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "judge") {
            curator::DocumentBatch output;
            output.columns = {"keep"};
            const auto input = curator::read_jsonl(std::cin);
            for (const auto& record : input.records) {
                const bool keep = curator::keep_judge_score(
                    record.at("judge_result"), curator::decode_json_string(record.at("score_name")),
                    curator::parse_filter_operator(curator::decode_json_string(record.at("operator"))),
                    record.at("expected"));
                curator::DocumentBatch::Record out;
                out["keep"] = keep ? "true" : "false";
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "video") {
            curator::DocumentBatch output;
            output.columns = {"fraction", "weight", "weight_error", "has_metadata", "stats"};
            const auto input = curator::read_jsonl(std::cin);
            auto as_int = [](const std::string& fragment) {
                return std::strtoll(fragment.c_str(), nullptr, 10);
            };
            auto as_double = [](const std::string& fragment) {
                return std::strtod(fragment.c_str(), nullptr);
            };
            for (const auto& record : input.records) {
                curator::Video video("input.mp4");
                video.num_total_clips = as_int(record.at("num_total_clips"));
                video.clip_count = static_cast<std::size_t>(as_int(record.at("clip_count")));
                video.filtered_clip_count =
                    static_cast<std::size_t>(as_int(record.at("filtered_clip_count")));
                auto fill_int = [&](const char* key, bool& has, long long& slot) {
                    if (record.at(key) != "null") {
                        has = true;
                        slot = as_int(record.at(key));
                    }
                };
                fill_int("size", video.metadata.has_size, video.metadata.size);
                fill_int("height", video.metadata.has_height, video.metadata.height);
                fill_int("width", video.metadata.has_width, video.metadata.width);
                fill_int("num_frames", video.metadata.has_num_frames, video.metadata.num_frames);
                if (record.at("duration") != "null") {
                    video.metadata.has_duration = true;
                    video.metadata.duration = as_double(record.at("duration"));
                }
                if (record.at("framerate") != "null") {
                    video.metadata.has_framerate = true;
                    video.metadata.framerate = as_double(record.at("framerate"));
                }
                if (record.at("video_codec") != "null") {
                    video.metadata.video_codec = curator::decode_json_string(record.at("video_codec"));
                }
                curator::ClipStats stats;
                for (const auto& item : curator::decode_json_array(record.at("stats"))) {
                    const auto fields = curator::decode_json_object(item);
                    curator::ClipStats other;
                    other.num_filtered_by_motion =
                        as_int(fields.at("num_filtered_by_motion"));
                    other.num_filtered_by_aesthetic =
                        as_int(fields.at("num_filtered_by_aesthetic"));
                    other.num_passed = as_int(fields.at("num_passed"));
                    other.num_transcoded = as_int(fields.at("num_transcoded"));
                    other.num_with_embeddings =
                        as_int(fields.at("num_with_embeddings"));
                    other.num_with_caption = as_int(fields.at("num_with_caption"));
                    other.num_with_webp = as_int(fields.at("num_with_webp"));
                    other.total_clip_duration = as_double(fields.at("total_clip_duration"));
                    other.max_clip_duration = as_double(fields.at("max_clip_duration"));
                    stats.combine(other);
                }
                curator::DocumentBatch::Record out;
                out["fraction"] = curator::encode_json_string(curator::py_float_repr(video.fraction()));
                if (video.metadata.has_size) {
                    try {
                        out["weight"] = curator::py_float_repr(video.weight());
                        out["weight_error"] = "\"\"";
                    } catch (const std::invalid_argument& error) {
                        out["weight"] = "null";
                        out["weight_error"] = curator::encode_json_string(error.what());
                    }
                } else {
                    out["weight"] = "0";  // upstream returns the int 0
                    out["weight_error"] = "\"\"";
                }
                out["has_metadata"] = video.has_metadata() ? "true" : "false";
                std::string s = "{";
                s += "\"num_filtered_by_motion\":" +
                     std::to_string(stats.num_filtered_by_motion);
                s += ",\"num_filtered_by_aesthetic\":" +
                     std::to_string(stats.num_filtered_by_aesthetic);
                s += ",\"num_passed\":" + std::to_string(stats.num_passed);
                s += ",\"num_transcoded\":" + std::to_string(stats.num_transcoded);
                s += ",\"num_with_embeddings\":" + std::to_string(stats.num_with_embeddings);
                s += ",\"num_with_caption\":" + std::to_string(stats.num_with_caption);
                s += ",\"num_with_webp\":" + std::to_string(stats.num_with_webp);
                s += ",\"total_clip_duration\":" +
                     curator::py_float_repr(stats.total_clip_duration);
                s += ",\"max_clip_duration\":" + curator::py_float_repr(stats.max_clip_duration);
                s.push_back('}');
                out["stats"] = s;
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "hash") {
            curator::DocumentBatch output;
            output.columns = {"hash"};
            const auto input = curator::read_jsonl(std::cin);
            for (const auto& record : input.records) {
                std::vector<std::string> inputs;
                for (const std::string& item : curator::decode_json_array(record.at("inputs"))) {
                    inputs.push_back(curator::decode_json_string(item));
                }
                const std::string seed = curator::decode_json_string(record.at("seed"));
                curator::DocumentBatch::Record out;
                out["hash"] = curator::encode_json_string(curator::get_deterministic_hash(inputs, seed));
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "file-utils") {
            curator::DocumentBatch output;
            const auto input = curator::read_jsonl(std::cin);
            auto string_list = [&](const curator::DocumentBatch::Record& record, const char* key) {
                std::vector<std::string> values;
                const auto it = record.find(key);
                if (it != record.end()) {
                    for (const std::string& item : curator::decode_json_array(it->second)) {
                        values.push_back(curator::decode_json_string(item));
                    }
                }
                return values;
            };
            for (const auto& record : input.records) {
                const std::string op = curator::decode_json_string(record.at("op"));
                curator::DocumentBatch::Record out;
                if (op == "dataset-name") {
                    out["name"] = curator::encode_json_string(curator::infer_dataset_name_from_path(
                        curator::decode_json_string(record.at("path")),
                        record.at("directory") == "true"));
                    output.columns = {"name"};
                } else if (op == "parse-bytes") {
                    const std::string raw = curator::decode_json_string(record.at("size"));
                    out["bytes"] = std::to_string(curator::parse_bytes_string_to_int(raw));
                    output.columns = {"bytes"};
                } else if (op == "filter-ext") {
                    const auto filtered = curator::filter_files_by_extension(
                        string_list(record, "files"), string_list(record, "extensions"));
                    std::string rendered = "[";
                    for (std::size_t i = 0; i < filtered.size(); ++i) {
                        if (i != 0) {
                            rendered.push_back(',');
                        }
                        rendered += curator::encode_json_string(filtered[i]);
                    }
                    rendered.push_back(']');
                    out["files"] = rendered;
                    output.columns = {"files"};
                } else if (op == "default-ext") {
                    const auto extensions = curator::get_default_file_extensions(
                        curator::decode_json_string(record.at("filetype")));
                    std::string rendered = "[";
                    for (std::size_t i = 0; i < extensions.size(); ++i) {
                        if (i != 0) {
                            rendered.push_back(',');
                        }
                        rendered += curator::encode_json_string(extensions[i]);
                    }
                    rendered.push_back(']');
                    out["extensions"] = rendered;
                    output.columns = {"extensions"};
                } else if (op == "split-chunks" || op == "n-chunks" || op == "pairwise") {
                    const auto items = string_list(record, "items");
                    const long long n = std::strtoll(record.at("n").c_str(), nullptr, 10);
                    std::string rendered = "[";
                    auto render_group = [&](bool first_group, const std::vector<std::string>& group) {
                        if (!first_group) {
                            rendered.push_back(',');
                        }
                        rendered.push_back('[');
                        for (std::size_t i = 0; i < group.size(); ++i) {
                            if (i != 0) {
                                rendered.push_back(',');
                            }
                            rendered += curator::encode_json_string(group[i]);
                        }
                        rendered.push_back(']');
                    };
                    if (op == "split-chunks") {
                        bool first = true;
                        for (const auto& group :
                             curator::split_by_chunk_size(items, static_cast<std::size_t>(n))) {
                            render_group(first, group);
                            first = false;
                        }
                    } else if (op == "n-chunks") {
                        bool first = true;
                        for (const auto& group :
                             curator::split_into_n_chunks(items, static_cast<std::size_t>(n))) {
                            render_group(first, group);
                            first = false;
                        }
                    } else {
                        bool first = true;
                        for (const auto& pair : curator::pairwise(items)) {
                            if (!first) {
                                rendered.push_back(',');
                            }
                            first = false;
                            rendered.push_back('[');
                            rendered += curator::encode_json_string(pair.first);
                            rendered.push_back(',');
                            rendered += curator::encode_json_string(pair.second);
                            rendered.push_back(']');
                        }
                    }
                    rendered.push_back(']');
                    out["groups"] = rendered;
                    output.columns = {"groups"};
                } else {
                    throw std::invalid_argument("unknown op: " + op);
                }
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "pipeline") {
            class NamedStage : public curator::ProcessingStage {
            public:
                NamedStage(std::string name, std::string class_name, bool source, bool sink,
                           double cpus, double gpus, double gpu_gb, bool has_batch, long long batch,
                           curator::StageInputSpecs inputs,
                           std::pair<std::vector<std::string>, std::vector<std::string>> outputs,
                           std::string info_error)
                    : curator::ProcessingStage(std::move(name)), class_name_(std::move(class_name)),
                      cpus_(cpus), gpus_(gpus), gpu_gb_(gpu_gb), has_batch_(has_batch), batch_(batch),
                      inputs_(std::move(inputs)), outputs_(std::move(outputs)),
                      info_error_(std::move(info_error)) {
                    curator::Resources(cpus, gpu_gb, gpus);  // validate like Resources.__post_init__
                    is_source_stage = source;
                    is_sink_stage = sink;
                }
                std::string class_name() const override { return class_name_; }
                curator::Resources resources() const override {
                    return curator::Resources(cpus_, gpu_gb_, gpus_);
                }
                bool has_batch_size() const override { return has_batch_; }
                long long batch_size() const override { return batch_; }
                curator::StageInputSpecs inputs() const override {
                    if (!info_error_.empty()) {
                        throw std::runtime_error(info_error_);
                    }
                    return inputs_;
                }
                std::pair<std::vector<std::string>, std::vector<std::string>> outputs() const override {
                    if (!info_error_.empty()) {
                        throw std::runtime_error(info_error_);
                    }
                    return outputs_;
                }

            private:
                std::string class_name_;
                double cpus_, gpus_, gpu_gb_;
                bool has_batch_;
                long long batch_;
                curator::StageInputSpecs inputs_;
                std::pair<std::vector<std::string>, std::vector<std::string>> outputs_;
                std::string info_error_;
            };
            class CompositeTestStage : public curator::CompositeStage {
            public:
                explicit CompositeTestStage(std::string name, std::string class_name,
                                            std::vector<std::shared_ptr<curator::ProcessingStage>> stages)
                    : class_name_(std::move(class_name)), stages_(std::move(stages)) {
                    set_name(std::move(name));
                }

                std::string class_name() const override { return class_name_; }
                std::vector<std::shared_ptr<curator::ProcessingStage>> decompose() const override {
                    return stages_;
                }

            private:
                std::string class_name_;
                std::vector<std::shared_ptr<curator::ProcessingStage>> stages_;
            };
            class TestTask : public curator::TaskBase {
            public:
                TestTask(std::string deterministic, std::string kind)
                    : deterministic_(std::move(deterministic)), kind_(std::move(kind)) {}
                std::string get_deterministic_id() const override { return deterministic_; }
                bool is_sentinel() const override { return kind_ == "none" || kind_ == "failed"; }
                bool is_none_task() const override { return kind_ == "none"; }
                bool is_failed_task() const override { return kind_ == "failed"; }

            private:
                std::string deterministic_;
                std::string kind_;
            };
            auto json_string = [](const curator::DocumentBatch::Record& record, const char* key) {
                return curator::decode_json_string(record.at(key));
            };
            auto string_list = [](const std::string& json) {
                std::vector<std::string> values;
                for (const auto& item : curator::decode_json_array(json)) {
                    values.push_back(curator::decode_json_string(item));
                }
                return values;
            };
            auto number_fragment = [](const std::string& fragment) {
                if (!fragment.empty() && fragment[0] == '"') {
                    return std::strtod(curator::decode_json_string(fragment).c_str(), nullptr);
                }
                return std::strtod(fragment.c_str(), nullptr);
            };
            auto integer_fragment = [](const std::string& fragment) {
                if (!fragment.empty() && fragment[0] == '"') {
                    return std::strtoll(curator::decode_json_string(fragment).c_str(), nullptr, 10);
                }
                return std::strtoll(fragment.c_str(), nullptr, 10);
            };
            struct OptionalObject {
                bool has = false;
                curator::JsonMap value;
            };
            auto object_field = [](const curator::DocumentBatch::Record& record, const char* key) {
                OptionalObject result;
                if (record.count(key) && record.at(key) != "null") {
                    result.has = true;
                    result.value = curator::decode_json_object(record.at(key));
                }
                return result;
            };
            auto error_field = [](const std::string& message) {
                return curator::encode_json_string(std::string("\001ERR ") + message);
            };
            auto encode_map = [](const curator::JsonMap& map) {
                std::string out = "{";
                bool first = true;
                for (const auto& entry : map) {
                    if (!first) {
                        out.push_back(',');
                    }
                    first = false;
                    out += curator::encode_json_string(entry.first);
                    out.push_back(':');
                    out += entry.second;
                }
                out.push_back('}');
                return out;
            };
            auto encode_string_array = [](const std::vector<std::string>& values) {
                std::string out = "[";
                for (std::size_t i = 0; i < values.size(); ++i) {
                    if (i) {
                        out.push_back(',');
                    }
                    out += curator::encode_json_string(values[i]);
                }
                out.push_back(']');
                return out;
            };
            auto encode_index_batches = [](const std::vector<std::vector<long long>>& batches) {
                std::string out = "[";
                for (std::size_t i = 0; i < batches.size(); ++i) {
                    if (i) {
                        out.push_back(',');
                    }
                    out.push_back('[');
                    for (std::size_t j = 0; j < batches[i].size(); ++j) {
                        if (j) {
                            out.push_back(',');
                        }
                        out += std::to_string(batches[i][j]);
                    }
                    out.push_back(']');
                }
                out.push_back(']');
                return out;
            };
            auto longlong_array = [](const std::string& json) {
                std::vector<long long> values;
                for (const auto& item : curator::decode_json_array(json)) {
                    values.push_back(std::strtoll(item.c_str(), nullptr, 10));
                }
                return values;
            };
            std::function<std::shared_ptr<curator::ProcessingStage>(const std::string&)> build_stage =
                [&](const std::string& json) -> std::shared_ptr<curator::ProcessingStage> {
                const auto fields = curator::decode_json_object(json);
                const std::string name = json_string(fields, "name");
                const bool source = fields.count("source") && fields.at("source") == "true";
                const bool sink = fields.count("sink") && fields.at("sink") == "true";
                double cpus = 1.0, gpus = 0.0, gpu_gb = 0.0;
                long long batch = 0;
                bool has_batch = false;
                if (fields.count("cpus")) cpus = number_fragment(fields.at("cpus"));
                if (fields.count("gpus")) gpus = number_fragment(fields.at("gpus"));
                if (fields.count("gpu_gb")) gpu_gb = number_fragment(fields.at("gpu_gb"));
                if (fields.count("batch")) {
                    has_batch = true;
                    batch = integer_fragment(fields.at("batch"));
                }
                curator::StageInputSpecs inputs;
                if (fields.count("inputs") && fields.at("inputs") != "null") {
                    const auto spec = curator::decode_json_object(fields.at("inputs"));
                    if (spec.count("map")) {
                        inputs.is_map = true;
                        for (const auto& entry : curator::decode_json_object(spec.at("map"))) {
                            const auto inner = curator::decode_json_object(entry.second);
                            curator::StageInputSpec task_spec;
                            if (inner.count("attrs")) task_spec.attrs = string_list(inner.at("attrs"));
                            if (inner.count("cols")) task_spec.cols = string_list(inner.at("cols"));
                            inputs.per_task.emplace_back(entry.first, std::move(task_spec));
                        }
                    } else {
                        if (spec.count("attrs")) inputs.single.attrs = string_list(spec.at("attrs"));
                        if (spec.count("cols")) inputs.single.cols = string_list(spec.at("cols"));
                    }
                }
                std::pair<std::vector<std::string>, std::vector<std::string>> outputs;
                if (fields.count("outputs") && fields.at("outputs") != "null") {
                    const auto spec = curator::decode_json_object(fields.at("outputs"));
                    if (spec.count("attrs")) outputs.first = string_list(spec.at("attrs"));
                    if (spec.count("cols")) outputs.second = string_list(spec.at("cols"));
                }
                std::string info_error;
                if (fields.count("info_error")) info_error = json_string(fields, "info_error");
                std::string class_name = fields.count("cls") ? json_string(fields, "cls") : "NamedStage";
                if (fields.count("composite")) {
                    std::vector<std::shared_ptr<curator::ProcessingStage>> sub_stages;
                    for (const auto& item : curator::decode_json_array(fields.at("composite"))) {
                        sub_stages.push_back(build_stage(item));
                    }
                    return std::make_shared<CompositeTestStage>(name, class_name, std::move(sub_stages));
                }
                return std::make_shared<NamedStage>(name, class_name, source, sink, cpus, gpus, gpu_gb,
                                                    has_batch, batch, std::move(inputs),
                                                    std::move(outputs), std::move(info_error));
            };
            auto render_groups = [](const std::vector<std::vector<std::string>>& groups) {
                std::string out = "[";
                for (std::size_t i = 0; i < groups.size(); ++i) {
                    if (i) out.push_back(',');
                    out.push_back('[');
                    for (std::size_t j = 0; j < groups[i].size(); ++j) {
                        if (j) out.push_back(',');
                        out += curator::encode_json_string(groups[i][j]);
                    }
                    out.push_back(']');
                }
                out.push_back(']');
                return out;
            };
            const auto input = curator::read_jsonl(std::cin);
            curator::DocumentBatch output;
            for (const auto& record : input.records) {
                const std::string op = json_string(record, "op");
                curator::DocumentBatch::Record out;
                try {
                    if (op == "jsonl-write") {
                        // Round-trip rows through the production read/write path and expose the
                        // rendered JSONL text for a byte-level parity check against pandas
                        // to_json(lines=True, orient="records", force_ascii=False).
                        std::string text;
                        for (const auto& raw : curator::decode_json_array(record.at("rows"))) {
                            text += raw;
                            text.push_back('\n');
                        }
                        std::istringstream rows_input(text);
                        std::ostringstream rendered;
                        curator::write_jsonl(curator::read_jsonl(rows_input), rendered);
                        out["lines"] = curator::encode_json_string(rendered.str());
                        output.columns = {"lines"};
                    } else if (op == "float-format") {
                        // Randomized differential parity: py_float_repr vs repr(float) and
                        // pandas_json_double vs pandas to_json double rendering.
                        const double v = number_fragment(record.at("v"));
                        out["repr"] = curator::encode_json_string(curator::py_float_repr(v));
                        out["pandas"] =
                            curator::encode_json_string(curator::detail::pandas_json_double(v));
                        output.columns = {"repr", "pandas"};
                    } else if (op == "assign-root") {
                        std::vector<std::unique_ptr<curator::TaskBase>> owned;
                        std::vector<curator::TaskBase*> tasks;
                        for (const auto& item : curator::decode_json_array(record.at("tasks"))) {
                            const auto fields = curator::decode_json_object(item);
                            const std::string kind = fields.count("kind") ? json_string(fields, "kind") : "";
                            if (kind == "empty") {
                                owned.emplace_back(new curator::EmptyTask());
                            } else {
                                owned.emplace_back(new TestTask("", ""));
                                if (fields.count("id")) {
                                    owned.back()->set_task_id_str(json_string(fields, "id"));
                                }
                            }
                            tasks.push_back(owned.back().get());
                        }
                        curator::assign_root_task_ids(tasks);
                        std::vector<std::string> ids;
                        for (const auto* task : tasks) ids.push_back(task->task_id());
                        out["ids"] = render_groups({ids});
                        output.columns = {"ids"};
                    } else if (op == "build") {
                        curator::Pipeline pipeline(json_string(record, "name"),
                                                   record.count("description") ? json_string(record, "description") : "");
                        for (const auto& item : curator::decode_json_array(record.at("stages"))) {
                            pipeline.add_stage(build_stage(item));
                        }
                        pipeline.build();
                        std::vector<std::string> names;
                        std::string source_name;
                        std::string sink_name;
                        for (const auto& stage : pipeline.stages()) {
                            names.push_back(stage->name());
                            if (stage->is_source_stage) source_name = stage->name();
                            if (stage->is_sink_stage) sink_name = stage->name();
                        }
                        out["stages"] = render_groups({names});
                        out["source"] = curator::encode_json_string(source_name);
                        out["sink"] = curator::encode_json_string(sink_name);
                        std::string info = "{";
                        bool first = true;
                        for (const auto& entry : pipeline.decomposition_info()) {
                            if (!first) info.push_back(',');
                            first = false;
                            info += curator::encode_json_string(entry.first) + ": [";
                            for (std::size_t i = 0; i < entry.second.size(); ++i) {
                                if (i) info.push_back(',');
                                info += curator::encode_json_string(entry.second[i]);
                            }
                            info.push_back(']');
                        }
                        info.push_back('}');
                        out["info"] = info;
                        out["repr"] = curator::encode_json_string(pipeline.repr());
                        out["describe"] = curator::encode_json_string(pipeline.describe());
                        output.columns = {"stages", "source", "sink", "info", "repr", "describe"};
                    } else if (op == "post-process" || op == "resumability") {
                        const auto stage_fields = curator::decode_json_object(record.at("stage"));
                        NamedStage stage(json_string(record, "stage_name"),
                                         stage_fields.count("cls") ? json_string(stage_fields, "cls") : "NamedStage",
                                         stage_fields.count("source") && stage_fields.at("source") == "true",
                                         stage_fields.count("sink") && stage_fields.at("sink") == "true",
                                         1.0, 0.0, 0.0, false, 0, curator::StageInputSpecs(), {{}, {}}, "");
                        std::vector<std::unique_ptr<TestTask>> owned;
                        auto make_task = [&](const std::string& item) {
                            const auto fields = curator::decode_json_object(item);
                            std::string det;
                            if (fields.count("det") && fields.at("det").size() >= 2 && fields.at("det")[0] == '"') {
                                det = curator::decode_json_string(fields.at("det"));
                            }
                            std::string kind;
                            if (fields.count("kind")) kind = json_string(fields, "kind");
                            owned.emplace_back(new TestTask(det, kind));
                            if (fields.count("id")) owned.back()->set_task_id_str(json_string(fields, "id"));
                            if (fields.count("sid")) owned.back()->set_source_id(json_string(fields, "sid"));
                            return owned.back().get();
                        };
                        std::vector<const curator::TaskBase*> inputs;
                        for (const auto& item : curator::decode_json_array(record.at("inputs"))) {
                            inputs.push_back(make_task(item));
                        }
                        std::vector<curator::TaskBase*> outputs2;
                        for (const auto& item : curator::decode_json_array(record.at("outputs"))) {
                            outputs2.push_back(make_task(item));
                        }
                        curator::BaseStageAdapter adapter(stage);
                        std::vector<std::vector<std::string>> events;
                        if (op == "post-process") {
                            adapter.post_process_task_ids(inputs, outputs2);
                        } else {
                            std::vector<std::string> completed;
                            if (record.count("completed")) {
                                for (const auto& item : curator::decode_json_array(record.at("completed"))) {
                                    completed.push_back(curator::decode_json_string(item));
                                }
                            }
                            const auto is_completed = [&](const std::string& id) {
                                return std::find(completed.begin(), completed.end(), id) != completed.end();
                            };
                            const auto survivors = adapter.apply_resumability_counters(
                                inputs, outputs2,
                                [&](const curator::ResumabilityDelta& delta) {
                                    events.push_back({std::get<0>(delta), std::get<1>(delta),
                                                      std::to_string(std::get<2>(delta))});
                                },
                                is_completed);
                            std::vector<std::string> ids;
                            for (const auto* task : survivors) ids.push_back(task->task_id());
                            out["survivors"] = render_groups({ids});
                        }
                        std::vector<std::string> ids;
                        std::vector<std::string> sids;
                        for (const auto* task : outputs2) {
                            ids.push_back(task->task_id());
                            sids.push_back(task->source_id());
                        }
                        out["task_ids"] = render_groups({ids});
                        out["source_ids"] = render_groups({sids});
                        out["events"] = render_groups(events);
                        output.columns = {"task_ids", "source_ids", "events", "survivors"};
                    } else if (op == "slurm") {
                        static const char* const env_names[] = {
                            "NEMO_CURATOR_SLURM_ARRAY_ENABLED", "NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX",
                            "NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS",
                            "NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "SLURM_ARRAY_TASK_ID",
                            "SLURM_ARRAY_TASK_COUNT"};
                        for (const char* name : env_names) unsetenv(name);
                        for (const auto& item : curator::decode_json_array(record.at("env"))) {
                            const auto pair = curator::decode_json_array(item);
                            setenv(curator::decode_json_string(pair[0]).c_str(),
                                   curator::decode_json_string(pair[1]).c_str(), 1);
                        }
                        curator::SlurmArrayConfig config;
                        const bool present = curator::SlurmArrayConfig::from_env(config);
                        std::vector<std::string> shards;
                        std::vector<std::string> filtered_ids;
                        if (present) {
                            std::vector<std::unique_ptr<TestTask>> owned;
                            std::vector<const curator::TaskBase*> tasks;
                            for (const auto& item : curator::decode_json_array(record.at("task_ids"))) {
                                owned.emplace_back(new TestTask("", ""));
                                owned.back()->set_task_id_str(curator::decode_json_string(item));
                                tasks.push_back(owned.back().get());
                                shards.push_back(std::to_string(
                                    curator::slurm_array_shard_for_task(owned.back()->task_id(), config)));
                            }
                            const auto filtered = curator::filter_slurm_array_source_tasks(
                                tasks, &config, json_string(record, "stage_name"));
                            for (const auto* task : filtered) filtered_ids.push_back(task->task_id());
                        }
                        std::vector<long long> indices;
                        for (const auto& item : curator::decode_json_array(record.at("indices"))) {
                            indices.push_back(std::strtoll(item.c_str(), nullptr, 10));
                        }
                        out["config"] = present
                            ? "{\"shard_index\": " + std::to_string(config.shard_index) +
                                  ", \"total_shards\": " + std::to_string(config.total_shards) +
                                  ", \"minimum_shard_index\": " + std::to_string(config.minimum_shard_index) + "}"
                            : "null";
                        out["shards"] = render_groups({shards});
                        out["filtered"] = render_groups({filtered_ids});
                        out["formatted"] =
                            curator::encode_json_string(curator::format_slurm_array_indices(indices));
                        output.columns = {"config", "shards", "filtered", "formatted"};
                    } else if (op == "slurm-resolve") {
                        static const char* const env_names[] = {
                            "NEMO_CURATOR_SLURM_ARRAY_ENABLED", "NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX",
                            "NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS",
                            "NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "SLURM_ARRAY_TASK_ID",
                            "SLURM_ARRAY_TASK_COUNT", "SLURM_NODEID"};
                        for (const char* name : env_names) unsetenv(name);
                        for (const auto& item : curator::decode_json_array(record.at("env"))) {
                            const auto pair = curator::decode_json_array(item);
                            setenv(curator::decode_json_string(pair[0]).c_str(),
                                   curator::decode_json_string(pair[1]).c_str(), 1);
                        }
                        if (record.count("configure")) {
                            const auto args = curator::decode_json_array(record.at("configure"));
                            curator::configure_slurm_array_source_filtering(
                                std::strtoll(args[0].c_str(), nullptr, 10),
                                std::strtoll(args[1].c_str(), nullptr, 10),
                                std::strtoll(args[2].c_str(), nullptr, 10));
                        }
                        curator::SlurmArrayConfig config;
                        std::string warning;
                        const bool present = curator::resolve_slurm_array_config(
                            record.count("is_source") && record.at("is_source") == "true", config,
                            &warning);
                        out["config"] = present
                            ? "{\"shard_index\": " + std::to_string(config.shard_index) +
                                  ", \"total_shards\": " + std::to_string(config.total_shards) +
                                  ", \"minimum_shard_index\": " + std::to_string(config.minimum_shard_index) + "}"
                            : "null";
                        out["driver"] = curator::is_slurm_array_driver_process() ? "true" : "false";
                        out["warning"] = curator::encode_json_string(warning);
                        output.columns = {"config", "driver", "warning"};
                    } else if (op == "slurm-retry") {
                        curator::SlurmArrayRetryPlan plan;
                        for (const auto& item : curator::decode_json_array(record.at("indices"))) {
                            plan.shard_indices.push_back(std::strtoll(item.c_str(), nullptr, 10));
                        }
                        plan.total_shards = std::strtoll(json_string(record, "total").c_str(), nullptr, 10);
                        plan.minimum_shard_index =
                            std::strtoll(json_string(record, "minimum").c_str(), nullptr, 10);
                        long long max_array_size = -1;
                        if (record.at("max") != "null") {
                            const std::string& raw_max = record.at("max");
                            max_array_size = std::strtoll(
                                (raw_max.size() >= 2 && raw_max[0] == '"'
                                     ? curator::decode_json_string(raw_max)
                                     : raw_max)
                                    .c_str(),
                                nullptr, 10);
                        }
                        const auto submissions =
                            curator::build_slurm_array_retry_submissions(plan, max_array_size);
                        std::vector<std::string> rendered;
                        for (const auto& submission : submissions) {
                            std::string text = std::to_string(submission.shard_index_offset) + ":";
                            for (std::size_t i = 0; i < submission.array_indices.size(); ++i) {
                                if (i != 0) {
                                    text.push_back(',');
                                }
                                text += std::to_string(submission.array_indices[i]);
                            }
                            rendered.push_back(text);
                        }
                        out["submissions"] = render_groups({rendered});
                        output.columns = {"submissions"};
                    } else if (op == "backend-utils") {
                        const auto base = object_field(record, "base");
                        const auto over = object_field(record, "override");
                        const auto existing = object_field(record, "existing");
                        const auto merged_cfg = object_field(record, "merged_cfg");
                        try {
                            out["merged"] = encode_map(curator::merge_executor_configs(
                                base.has ? &base.value : nullptr, over.has ? &over.value : nullptr));
                        } catch (const std::exception& error) {
                            out["merged"] = error_field(error.what());
                        }
                        try {
                            std::string warning;
                            curator::warn_on_env_var_override(
                                existing.has ? &existing.value : nullptr,
                                merged_cfg.has ? &merged_cfg.value : nullptr, &warning);
                            out["env_keys"] = encode_string_array(curator::overridden_env_vars(
                                existing.has ? &existing.value : nullptr,
                                merged_cfg.has ? &merged_cfg.value : nullptr));
                            out["env_warning"] = curator::encode_json_string(warning);
                        } catch (const std::exception& error) {
                            out["env_keys"] = error_field(error.what());
                            out["env_warning"] = error_field(error.what());
                        }
                        try {
                            out["sizing_keys"] = encode_string_array(
                                curator::get_configured_actor_pool_sizing_keys(
                                    string_list(record.at("spec_keys"))));
                        } catch (const std::exception& error) {
                            out["sizing_keys"] = error_field(error.what());
                        }
                        output.columns = {"merged", "env_keys", "env_warning", "sizing_keys"};
                    } else if (op == "worker-sizing") {
                        const std::string stage_name = json_string(record, "stage_name");
                        const bool has_value = record.at("value") != "null";
                        const double value = number_fragment(record.at("value"));
                        const long long node_count = integer_fragment(record.at("node_count"));
                        try {
                            out["nwpn"] = has_value
                                ? curator::encode_json_string(curator::py_float_repr(
                                      curator::validate_num_workers_per_node(true, value, stage_name)))
                                : curator::encode_json_string("None");
                        } catch (const std::exception& error) {
                            out["nwpn"] = error_field(error.what());
                        }
                        try {
                            out["workers"] = std::to_string(
                                curator::get_num_workers_for_nodes(value, node_count, stage_name));
                        } catch (const std::exception& error) {
                            out["workers"] = error_field(error.what());
                        }
                        try {
                            // Mirrors get_stage_num_workers_per_node() inside the upstream
                            // _validate_worker_sizing: an invalid per-node value raises first.
                            if (has_value) {
                                curator::validate_num_workers_per_node(true, value, stage_name);
                            }
                            curator::validate_worker_sizing(
                                stage_name, record.at("has_num_workers") == "true", has_value,
                                curator::get_configured_actor_pool_sizing_keys(
                                    string_list(record.at("spec_keys"))));
                            out["sizing_error"] = "\"\"";
                        } catch (const std::exception& error) {
                            out["sizing_error"] = curator::encode_json_string(error.what());
                        }
                        output.columns = {"nwpn", "workers", "sizing_error"};
                    } else if (op == "actor-pool") {
                        const double avail_cpus = number_fragment(record.at("avail_cpus"));
                        const double avail_gpus = number_fragment(record.at("avail_gpus"));
                        const double reserved_cpus = number_fragment(record.at("reserved_cpus"));
                        const double reserved_gpus = number_fragment(record.at("reserved_gpus"));
                        const std::pair<double, double> baseline{number_fragment(record.at("base0")),
                                                                 number_fragment(record.at("base1"))};
                        const auto available = curator::available_actor_pool_resources(
                            avail_cpus, avail_gpus, reserved_cpus, reserved_gpus);
                        // Upstream update_resource_baseline() re-queries the cluster, i.e. the
                        // current snapshot equals `available` (reservations already subtracted).
                        const auto updated = curator::update_resource_baseline(baseline, available);
                        out["available"] = curator::encode_json_string(
                            curator::py_float_repr(available.first) + "," +
                            curator::py_float_repr(available.second));
                        out["baseline"] = curator::encode_json_string(
                            curator::py_float_repr(updated.first) + "," +
                            curator::py_float_repr(updated.second));
                        const curator::Resources resources(number_fragment(record.at("cpus")), 0.0,
                                                           number_fragment(record.at("gpus")));
                        const bool has_workers = record.at("num_workers") != "null";
                        const bool has_nwpn = record.at("nwpn") != "null";
                        std::string warning;
                        try {
                            const long long actors = curator::calculate_optimal_actors_for_resources(
                                json_string(record, "stage_name"), resources,
                                record.at("has_batch") == "true",
                                integer_fragment(record.at("batch_size")),
                                integer_fragment(record.at("num_tasks")), avail_cpus, avail_gpus,
                                has_workers,
                                has_workers ? integer_fragment(record.at("num_workers")) : 0,
                                has_nwpn, has_nwpn ? number_fragment(record.at("nwpn")) : 0.0,
                                integer_fragment(record.at("num_nodes")), &warning);
                            out["actors"] = std::to_string(actors);
                        } catch (const curator::NoResourcesAvailableError& error) {
                            out["actors"] = curator::encode_json_string(std::string("\001NORES ") +
                                                                        error.what());
                        } catch (const std::exception& error) {
                            out["actors"] = error_field(error.what());
                        }
                        out["warning"] = curator::encode_json_string(warning);
                        output.columns = {"available", "baseline", "actors", "warning"};
                    } else if (op == "task-batches") {
                        std::vector<long long> weights;
                        if (record.at("weights") != "null") {
                            weights = longlong_array(record.at("weights"));
                        }
                        try {
                            out["batches"] = encode_index_batches(curator::generate_task_batches(
                                integer_fragment(record.at("num_tasks")),
                                record.at("batch_size") != "null",
                                integer_fragment(record.at("batch_size")),
                                record.at("num_output") != "null",
                                integer_fragment(record.at("num_output")), weights));
                        } catch (const std::exception& error) {
                            out["batches"] = error_field(error.what());
                        }
                        output.columns = {"batches"};
                    } else if (op == "runtime-env") {
                        const auto env = object_field(record, "runtime_env");
                        std::string warning;
                        try {
                            out["env"] = encode_map(curator::parse_runtime_env(env.value, &warning));
                        } catch (const std::exception& error) {
                            out["env"] = error_field(error.what());
                        }
                        out["env_warning"] = curator::encode_json_string(warning);
                        try {
                            const curator::Resources resources(number_fragment(record.at("cpus")), 0.0,
                                                               number_fragment(record.at("gpus")));
                            out["options"] = encode_map(curator::actor_options(
                                resources, record.at("has_nwpn") == "true"));
                        } catch (const std::exception& error) {
                            out["options"] = error_field(error.what());
                        }
                        try {
                            const auto spec = object_field(record, "spec");
                            curator::validate_stage_spec(json_string(record, "stage_name"),
                                                         spec.value);
                            out["spec_error"] = "\"\"";
                        } catch (const std::exception& error) {
                            out["spec_error"] = curator::encode_json_string(error.what());
                        }
                        output.columns = {"env", "env_warning", "options", "spec_error"};
                    } else if (op == "ray-data") {
                        const std::string stage_name = json_string(record, "stage_name");
                        const bool has_workers = record.at("num_workers") != "null";
                        curator::JsonMap spec;
                        static const char* const sizing_keys[] = {"min_workers", "max_workers",
                                                                  "initial_workers"};
                        for (const char* key : sizing_keys) {
                            if (record.count(key) && record.at(key) != "null") {
                                spec[key] = std::to_string(integer_fragment(record.at(key)));
                            }
                        }
                        try {
                            const auto params =
                                curator::actor_compute_strategy_for_stage(
                                    stage_name, has_workers,
                                    has_workers ? integer_fragment(record.at("num_workers")) : 0,
                                    spec);
                            const bool infinite = params.max_size ==
                                std::numeric_limits<double>::infinity();
                            std::string text = "{\"fixed\": ";
                            text += params.fixed_size ? "true" : "false";
                            text += ", \"min\": " + std::to_string(params.min_size);
                            text += ", \"max\": " +
                                    curator::encode_json_string(infinite
                                        ? "inf"
                                        : std::to_string(static_cast<long long>(params.max_size)));
                            text += ", \"initial\": " + std::to_string(params.initial_size);
                            text.push_back('}');
                            out["strategy"] = text;
                        } catch (const std::exception& error) {
                            out["strategy"] = error_field(error.what());
                        }
                        const curator::Resources resources(number_fragment(record.at("cpus")), 0.0,
                                                           number_fragment(record.at("gpus")));
                        out["is_actor"] =
                            curator::is_actor_stage(record.at("setup_overridden") == "true",
                                                    resources)
                            ? "true"
                            : "false";
                        output.columns = {"strategy", "is_actor"};
                    } else if (op == "diagnostics") {
                        std::vector<std::pair<std::string, curator::LogFieldValue>> fields;
                        for (const auto& item : curator::decode_json_array(record.at("fields"))) {
                            const auto pair = curator::decode_json_array(item);
                            const std::string key = curator::decode_json_string(pair[0]);
                            const std::string kind = curator::decode_json_string(pair[1]);
                            const std::string& raw_value = pair[2];
                            if (kind == "str") {
                                fields.emplace_back(key, curator::LogFieldValue::string(
                                                             curator::decode_json_string(raw_value)));
                            } else if (kind == "null") {
                                fields.emplace_back(key, curator::LogFieldValue::null());
                            } else if (kind == "bool") {
                                fields.emplace_back(key, curator::LogFieldValue::bool_(
                                                             curator::decode_json_string(raw_value) ==
                                                             "true"));
                            } else if (kind == "int") {
                                fields.emplace_back(key,
                                                    curator::LogFieldValue::long_(integer_fragment(raw_value)));
                            } else if (kind == "float") {
                                fields.emplace_back(key,
                                                    curator::LogFieldValue::double_(number_fragment(raw_value)));
                            } else {
                                fields.emplace_back(key, curator::LogFieldValue::raw(
                                                             curator::decode_json_string(raw_value)));
                            }
                        }
                        try {
                            out["line"] =
                                curator::encode_json_string(curator::format_logfmt_event(
                                    json_string(record, "event"), fields));
                        } catch (const std::exception& error) {
                            out["line"] = error_field(error.what());
                        }
                        try {
                            std::vector<std::string> rendered;
                            std::vector<std::pair<std::string, curator::LogFieldValue>> flat;
                            if (record.at("res") == "null") {
                                flat = curator::execution_resource_fields(
                                    json_string(record, "prefix"), false, nullptr, nullptr,
                                    nullptr, nullptr);
                            } else {
                                const auto res = curator::decode_json_array(record.at("res"));
                                double slots[4] = {0.0, 0.0, 0.0, 0.0};
                                const double* values[4];
                                for (std::size_t i = 0; i < 4; ++i) {
                                    if (res[i] == "null") {
                                        values[i] = nullptr;
                                    } else {
                                        slots[i] = number_fragment(res[i]);
                                        values[i] = &slots[i];
                                    }
                                }
                                flat = curator::execution_resource_fields(
                                    json_string(record, "prefix"), true, values[0], values[1],
                                    values[2], values[3]);
                            }
                            for (const auto& pair : flat) {
                                std::string token = curator::format_logfmt_event("", {pair});
                                token.erase(0, 1);
                                rendered.push_back(token);
                            }
                            out["res_fields"] = encode_string_array(rendered);
                        } catch (const std::exception& error) {
                            out["res_fields"] = error_field(error.what());
                        }
                        output.columns = {"line", "res_fields"};
                    } else if (op == "raft-comms") {
                        try {
                            out["resolved"] = curator::encode_json_string(
                                curator::validate_nccl_root_location(json_string(record, "location")));
                        } catch (const std::exception& error) {
                            out["resolved"] = error_field(error.what());
                        }
                        output.columns = {"resolved"};
                    } else if (op == "xenna-executor") {
                        try {
                            curator::validate_xenna_executor_config(record.at("ignore_head_node") == "true");
                            out["init_error"] = "\"\"";
                        } catch (const std::exception& error) {
                            out["init_error"] = curator::encode_json_string(error.what());
                        }
                        const auto config = object_field(record, "config");
                        out["config_value"] = curator::xenna_pipeline_config(
                            config.has ? &config.value : nullptr, json_string(record, "key"));
                        try {
                            const auto spec = object_field(record, "spec");
                            const bool has_method_nwpn = record.at("method_nwpn") != "null";
                            const curator::XennaStageSizing sizing =
                                curator::validate_xenna_stage_sizing(
                                    json_string(record, "stage_name"), spec.value,
                                    record.at("has_num_workers") == "true",
                                    integer_fragment(record.at("num_workers")), has_method_nwpn,
                                    has_method_nwpn ? number_fragment(record.at("method_nwpn")) : 0.0);
                            std::string text = "{\"num_workers\": ";
                            text += sizing.has_num_workers ? std::to_string(sizing.num_workers) : "null";
                            text += ", \"num_workers_per_node\": ";
                            text += sizing.has_num_workers_per_node
                                ? curator::py_float_repr(sizing.num_workers_per_node)
                                : "null";
                            text.push_back('}');
                            out["sizing"] = text;
                            out["spec_error"] = "\"\"";
                        } catch (const std::exception& error) {
                            out["sizing"] = error_field(error.what());
                            out["spec_error"] = curator::encode_json_string(error.what());
                        }
                        output.columns = {"init_error", "config_value", "spec_error", "sizing"};
                    } else if (op == "xenna-adapter") {
                        std::vector<std::pair<std::string, std::string>> runtime_env;
                        curator::JsonMap runtime_env_map;
                        for (const auto& item : curator::decode_json_array(record.at("runtime_env"))) {
                            const auto pair = curator::decode_json_array(item);
                            const std::string key = curator::decode_json_string(pair[0]);
                            const std::string fragment = curator::decode_json_string(pair[1]);
                            runtime_env.emplace_back(key, fragment);
                            runtime_env_map[key] = fragment;
                        }
                        const curator::CuratorRuntimeEnv env(std::move(runtime_env));
                        out["extra"] = encode_map(env.extra_env_vars_);
                        out["format"] = curator::encode_json_string(env.format());
                        out["batch"] = std::to_string(curator::xenna_stage_batch_size(
                            record.at("has_batch") == "true",
                            integer_fragment(record.at("batch_size"))));
                        const bool env_null = record.at("env_null") == "true";
                        out["env_present"] =
                            curator::xenna_env_info_present(!env_null, runtime_env_map) ? "true" : "false";
                        out["adapter_name"] =
                            curator::encode_json_string(curator::xenna_adapter_class_name(
                                json_string(record, "stage_class_name")));
                        output.columns = {"extra", "format", "batch", "env_present", "adapter_name"};
                    } else if (op == "cosmos-approx") {
                        namespace cx = curator::cosmos_xenna::utils;
                        const double a = number_fragment(record.at("a"));
                        const double b = number_fragment(record.at("b"));
                        const bool has_epsilon = record.at("epsilon") != "null";
                        const double epsilon = has_epsilon ? number_fragment(record.at("epsilon"))
                                                           : cx::kApproxEpsilon;
                        const std::string fn = json_string(record, "fn");
                        bool result = false;
                        if (fn == "eq") {
                            result = has_epsilon ? cx::float_eq(a, b, epsilon) : cx::float_eq(a, b);
                        } else if (fn == "gt") {
                            result = has_epsilon ? cx::float_gt(a, b, epsilon) : cx::float_gt(a, b);
                        } else if (fn == "lt") {
                            result = has_epsilon ? cx::float_lt(a, b, epsilon) : cx::float_lt(a, b);
                        } else if (fn == "gte") {
                            result = has_epsilon ? cx::float_gte(a, b, epsilon) : cx::float_gte(a, b);
                        } else if (fn == "lte") {
                            result = has_epsilon ? cx::float_lte(a, b, epsilon) : cx::float_lte(a, b);
                        } else if (fn == "almost-whole") {
                            result = has_epsilon ? cx::is_almost_whole(a, epsilon)
                                                 : cx::is_almost_whole(a);
                        } else {
                            throw std::invalid_argument("unknown cosmos-approx fn: " + fn);
                        }
                        out["result"] = result ? "true" : "false";
                        output.columns = {"result"};
                    } else if (op == "cosmos-specs") {
                        namespace cx = curator::cosmos_xenna::pipelines::private_;
                        const std::string kind = json_string(record, "kind");
                        auto parse_stage_spec = [&](const curator::JsonMap& fields) {
                            cx::StageSpec spec;
                            if (fields.count("class_name")) {
                                spec.stage_class_name = json_string(fields, "class_name");
                            }
                            auto set_int = [&](const char* key, bool* has, long long* value) {
                                if (fields.count(key) && fields.at(key) != "null") {
                                    *has = true;
                                    *value = integer_fragment(fields.at(key));
                                }
                            };
                            auto set_float = [&](const char* key, bool* has, double* value) {
                                if (fields.count(key) && fields.at(key) != "null") {
                                    *has = true;
                                    *value = number_fragment(fields.at(key));
                                }
                            };
                            auto set_bool = [&](const char* key, bool* has, bool* value) {
                                if (fields.count(key) && fields.at(key) != "null") {
                                    *has = true;
                                    *value = fields.at(key) == "true";
                                }
                            };
                            set_int("num_workers", &spec.has_num_workers, &spec.num_workers);
                            set_float("num_workers_per_node", &spec.has_num_workers_per_node,
                                      &spec.num_workers_per_node);
                            set_int("num_setup_attempts_python", &spec.has_num_setup_attempts_python,
                                    &spec.num_setup_attempts_python);
                            set_int("num_run_attempts_python", &spec.has_num_run_attempts_python,
                                    &spec.num_run_attempts_python);
                            set_bool("ignore_failures", &spec.has_ignore_failures,
                                     &spec.ignore_failures);
                            set_bool("reset_workers_on_failure", &spec.has_reset_workers_on_failure,
                                     &spec.reset_workers_on_failure);
                            set_int("slots_per_actor", &spec.has_slots_per_actor,
                                    &spec.slots_per_actor);
                            set_int("worker_max_lifetime_m", &spec.has_worker_max_lifetime_m,
                                    &spec.worker_max_lifetime_m);
                            set_int("worker_restart_interval_m", &spec.has_worker_restart_interval_m,
                                    &spec.worker_restart_interval_m);
                            set_float("max_setup_failure_percentage",
                                      &spec.has_max_setup_failure_percentage,
                                      &spec.max_setup_failure_percentage);
                            set_float("over_provision_factor", &spec.has_over_provision_factor,
                                      &spec.over_provision_factor);
                            return spec;
                        };
                        auto parse_config = [&](const curator::JsonMap& fields) {
                            cx::PipelineConfig config;
                            auto set_int = [&](const char* key, long long* value) {
                                if (fields.count(key) && fields.at(key) != "null") {
                                    *value = integer_fragment(fields.at(key));
                                }
                            };
                            auto set_float = [&](const char* key, double* value) {
                                if (fields.count(key) && fields.at(key) != "null") {
                                    *value = number_fragment(fields.at(key));
                                }
                            };
                            auto set_bool = [&](const char* key, bool* value) {
                                if (fields.count(key) && fields.at(key) != "null") {
                                    *value = fields.at(key) == "true";
                                }
                            };
                            if (fields.count("execution_mode")) {
                                const std::string name = json_string(fields, "execution_mode");
                                if (name == "STREAMING") {
                                    config.execution_mode = cx::ExecutionMode::kStreaming;
                                } else if (name == "BATCH") {
                                    config.execution_mode = cx::ExecutionMode::kBatch;
                                } else if (name == "SERVING") {
                                    config.execution_mode = cx::ExecutionMode::kServing;
                                } else {
                                    throw std::invalid_argument("unknown execution_mode: " + name);
                                }
                            }
                            set_int("num_setup_attempts_python", &config.num_setup_attempts_python);
                            set_int("num_run_attempts_python", &config.num_run_attempts_python);
                            if (fields.count("max_setup_failure_percentage") &&
                                fields.at("max_setup_failure_percentage") != "null") {
                                config.has_max_setup_failure_percentage = true;
                                config.max_setup_failure_percentage =
                                    number_fragment(fields.at("max_setup_failure_percentage"));
                            }
                            set_bool("ignore_failures", &config.ignore_failures);
                            set_bool("reset_workers_on_failure", &config.reset_workers_on_failure);
                            set_int("slots_per_actor", &config.slots_per_actor);
                            set_bool("enable_work_stealing", &config.enable_work_stealing);
                            set_int("max_tasks_to_poll_per_chunk",
                                    &config.max_tasks_to_poll_per_chunk);
                            set_int("worker_max_lifetime_m", &config.worker_max_lifetime_m);
                            set_int("worker_restart_interval_m",
                                    &config.worker_restart_interval_m);
                            if (fields.count("logging_interval_s")) {
                                const std::string& fragment = fields.at("logging_interval_s");
                                const bool is_int = fragment.find_first_not_of("-0123456789") ==
                                                    std::string::npos &&
                                                    fragment.find_first_of("0123456789") !=
                                                        std::string::npos;
                                if (is_int) {
                                    config.logging_interval_s_is_int = true;
                                    config.logging_interval_s =
                                        static_cast<double>(integer_fragment(fragment));
                                } else {
                                    config.logging_interval_s_is_int = false;
                                    config.logging_interval_s = number_fragment(fragment);
                                }
                            }
                            set_bool("failures_return_nones", &config.failures_return_nones);
                            set_bool("return_last_stage_outputs",
                                     &config.return_last_stage_outputs);
                            if (fields.count("actor_pool_verbosity_level")) {
                                config.actor_pool_verbosity_level = static_cast<cx::VerbosityLevel>(
                                    integer_fragment(fields.at("actor_pool_verbosity_level")));
                            }
                            if (fields.count("monitoring_verbosity_level")) {
                                config.monitoring_verbosity_level =
                                    static_cast<cx::VerbosityLevel>(
                                        integer_fragment(fields.at("monitoring_verbosity_level")));
                            }
                            set_bool("log_worker_allocation_layout",
                                     &config.log_worker_allocation_layout);
                            set_float("cpu_allocation_percentage",
                                      &config.cpu_allocation_percentage);
                            set_bool("clear_cuda_visible_devices_on_cpu_actors",
                                     &config.clear_cuda_visible_devices_on_cpu_actors);
                            return config;
                        };
                        if (kind == "name") {
                            cx::StageSpec spec;
                            spec.stage_class_name = json_string(record, "stage");
                            const bool has_index = record.at("index") != "null";
                            out["name"] = curator::encode_json_string(cx::stage_spec_name(
                                spec, has_index,
                                has_index ? integer_fragment(record.at("index")) : 0));
                            output.columns = {"name"};
                        } else if (kind == "validate") {
                            cx::StageSpec spec;
                            if (record.at("num_workers") != "null") {
                                spec.has_num_workers = true;
                                spec.num_workers = integer_fragment(record.at("num_workers"));
                            }
                            if (record.at("num_workers_per_node") != "null") {
                                spec.has_num_workers_per_node = true;
                                spec.num_workers_per_node =
                                    number_fragment(record.at("num_workers_per_node"));
                            }
                            try {
                                cx::stage_spec_validate(spec);
                                out["error"] = "\"\"";
                            } catch (const std::exception& error) {
                                out["error"] = error_field(error.what());
                            }
                            output.columns = {"error"};
                        } else if (kind == "override") {
                            const cx::StageSpec spec =
                                parse_stage_spec(curator::decode_json_object(record.at("spec")));
                            const cx::PipelineConfig config =
                                parse_config(curator::decode_json_object(record.at("config")));
                            const cx::StageSpec overridden =
                                cx::stage_spec_override_with_pipeline_params(spec, config);
                            auto field_fragment = [](bool has, bool is_bool, bool bool_value,
                                                     bool is_float, long long int_value,
                                                     double float_value) {
                                if (!has) {
                                    return std::string("null");
                                }
                                if (is_bool) {
                                    return bool_value ? std::string("true") : std::string("false");
                                }
                                if (is_float) {
                                    return curator::py_float_repr(float_value);
                                }
                                return std::to_string(int_value);
                            };
                            curator::JsonMap merged;
                            merged["num_setup_attempts_python"] = field_fragment(
                                overridden.has_num_setup_attempts_python,
                                false, false, false, overridden.num_setup_attempts_python, 0.0);
                            merged["num_run_attempts_python"] = field_fragment(
                                overridden.has_num_run_attempts_python,
                                false, false, false, overridden.num_run_attempts_python, 0.0);
                            merged["ignore_failures"] = field_fragment(
                                overridden.has_ignore_failures, true,
                                overridden.ignore_failures, false, 0, 0.0);
                            merged["reset_workers_on_failure"] = field_fragment(
                                overridden.has_reset_workers_on_failure,
                                true, overridden.reset_workers_on_failure, false, 0, 0.0);
                            merged["slots_per_actor"] = field_fragment(
                                overridden.has_slots_per_actor, false, false,
                                false, overridden.slots_per_actor, 0.0);
                            merged["worker_max_lifetime_m"] = field_fragment(
                                overridden.has_worker_max_lifetime_m,
                                false, false, false, overridden.worker_max_lifetime_m, 0.0);
                            merged["worker_restart_interval_m"] = field_fragment(
                                overridden.has_worker_restart_interval_m,
                                false, false, false, overridden.worker_restart_interval_m, 0.0);
                            merged["max_setup_failure_percentage"] = field_fragment(
                                overridden.has_max_setup_failure_percentage, false, false, true, 0,
                                overridden.max_setup_failure_percentage);
                            out["fields"] = encode_map(merged);
                            output.columns = {"fields"};
                        } else if (kind == "dashboard") {
                            out["ip"] = curator::encode_json_string(
                                cx::dashboard_spec_get_ip(integer_fragment(record.at("port"))));
                            output.columns = {"ip"};
                        } else if (kind == "spec-str") {
                            cx::PipelineSpecView view;
                            view.config =
                                parse_config(curator::decode_json_object(record.at("config")));
                            const auto job_info = object_field(record, "job_info");
                            if (job_info.has) {
                                view.has_job_info = true;
                                view.job_info_pipeline_type =
                                    json_string(job_info.value, "pipeline_type");
                                view.job_info_pipeline_version =
                                    json_string(job_info.value, "pipeline_version");
                                view.job_info_pipeline_mode =
                                    json_string(job_info.value, "pipeline_mode");
                            }
                            for (const auto& item :
                                 curator::decode_json_array(record.at("stages"))) {
                                cx::PipelineSpecStageView stage;
                                stage.spec =
                                    parse_stage_spec(curator::decode_json_object(item));
                                stage.resources_text = json_string(
                                    curator::decode_json_object(item), "resources");
                                view.stages.push_back(stage);
                            }
                            out["text"] =
                                curator::encode_json_string(cx::pipeline_spec_to_string(view));
                            output.columns = {"text"};
                        } else if (kind == "actor-pool") {
                            cx::PipelineConfig config;
                            config.clear_cuda_visible_devices_on_cpu_actors =
                                record.at("clear_cuda") == "true";
                            cx::StageSpec spec =
                                parse_stage_spec(curator::decode_json_object(record.at("spec")));
                            try {
                                const cx::ActorPoolStageParams params =
                                    cx::make_actor_pool_stage_params(
                                        config, spec, integer_fragment(record.at("stage_idx")),
                                        number_fragment(record.at("gpus")),
                                        integer_fragment(record.at("batch")));
                                out["name"] = curator::encode_json_string(params.name);
                                out["modify"] =
                                    params.modify_cuda_visible_devices_env_var ? "true" : "false";
                                out["error"] = "\"\"";
                            } catch (const std::exception& error) {
                                out["name"] = "null";
                                out["modify"] = "null";
                                out["error"] = error_field(error.what());
                            }
                            output.columns = {"name", "modify", "error"};
                        } else {
                            throw std::invalid_argument("unknown cosmos-specs kind: " + kind);
                        }
                    } else if (op == "cosmos-resources") {
                        namespace cx = curator::cosmos_xenna::pipelines::private_;
                        const std::string kind = json_string(record, "kind");
                        auto parse_gpu_infos = [&](const std::string& json, bool with_names) {
                            std::vector<cx::GpuInfo> gpus;
                            for (const auto& item : curator::decode_json_array(json)) {
                                const auto fields = curator::decode_json_object(item);
                                cx::GpuInfo gpu;
                                gpu.index = integer_fragment(fields.at("index"));
                                if (fields.count("uuid") && fields.at("uuid") != "null") {
                                    gpu.uuid = cx::parse_python_uuid(json_string(fields, "uuid"));
                                }
                                if (with_names && fields.count("name")) {
                                    gpu.name = json_string(fields, "name");
                                }
                                gpus.push_back(gpu);
                            }
                            return gpus;
                        };
                        auto encode_indices = [](const std::vector<cx::GpuInfo>& gpus) {
                            std::string out = "[";
                            for (std::size_t i = 0; i < gpus.size(); ++i) {
                                if (i) {
                                    out.push_back(',');
                                }
                                out += std::to_string(gpus[i].index);
                            }
                            out.push_back(']');
                            return out;
                        };
                        if (kind == "parse-cvd") {
                            const std::string cvd_fragment = record.at("cvd");
                            const std::string* cvd = nullptr;
                            std::string cvd_text;
                            if (cvd_fragment != "null") {
                                cvd_text = curator::decode_json_string(cvd_fragment);
                                cvd = &cvd_text;
                            }
                            try {
                                std::vector<cx::VisibleDevice> tokens;
                                if (!cx::parse_visible_cuda_devices(cvd, &tokens)) {
                                    out["tokens"] = "null";
                                } else {
                                    std::string encoded = "[";
                                    for (std::size_t i = 0; i < tokens.size(); ++i) {
                                        if (i) {
                                            encoded.push_back(',');
                                        }
                                        if (tokens[i].kind == cx::VisibleDevice::kIndex) {
                                            encoded += "[\"int\"," +
                                                       std::to_string(tokens[i].index) + "]";
                                        } else if (tokens[i].kind == cx::VisibleDevice::kUuid) {
                                            encoded += "[\"uuid\"," +
                                                       curator::encode_json_string(
                                                           tokens[i].uuid.canonical) +
                                                       "]";
                                        } else {
                                            encoded += "[\"prefix\"," +
                                                       curator::encode_json_string(
                                                           tokens[i].prefix) +
                                                       "]";
                                        }
                                    }
                                    encoded.push_back(']');
                                    out["tokens"] = encoded;
                                }
                                out["error"] = "\"\"";
                            } catch (const std::exception& error) {
                                out["tokens"] = "null";
                                out["error"] = error_field(error.what());
                            }
                            output.columns = {"tokens", "error"};
                        } else if (kind == "filter-gpus") {
                            const std::string cvd_fragment = record.at("cvd");
                            std::string cvd_text;
                            const std::string* cvd = nullptr;
                            if (cvd_fragment != "null") {
                                cvd_text = curator::decode_json_string(cvd_fragment);
                                cvd = &cvd_text;
                            }
                            try {
                                const std::vector<cx::GpuInfo> filtered =
                                    cx::filter_gpus_by_cuda_visible_devices(
                                        parse_gpu_infos(record.at("gpus"), true), cvd);
                                out["indices"] = encode_indices(filtered);
                                out["error"] = "\"\"";
                            } catch (const std::exception& error) {
                                out["indices"] = "null";
                                out["error"] = error_field(error.what());
                            }
                            output.columns = {"indices", "error"};
                        } else if (kind == "get-gpus") {
                            cx::ResourceInfoFromRay from_ray;
                            if (record.at("ray_gpus") != "null") {
                                from_ray.has_gpus = true;
                                from_ray.gpus = number_fragment(record.at("ray_gpus"));
                            }
                            cx::ResourceInfoFromNode from_node;
                            from_node.gpus = parse_gpu_infos(record.at("gpus"), false);
                            out["indices"] = encode_indices(cx::get_gpus(from_ray, from_node));
                            output.columns = {"indices"};
                        } else if (kind == "get-cpu-count") {
                            cx::ResourceInfoFromRay from_ray;
                            if (record.at("ray_cpus") != "null") {
                                from_ray.has_cpus = true;
                                from_ray.cpus_is_float = record.at("ray_cpus_is_float") == "true";
                                from_ray.cpus = number_fragment(record.at("ray_cpus"));
                            }
                            cx::ResourceInfoFromNode from_node;
                            from_node.cpus = integer_fragment(record.at("node_cpus"));
                            out["cpus"] = std::to_string(cx::get_cpu_count(from_ray, from_node));
                            output.columns = {"cpus"};
                        } else if (kind == "pool-add" || kind == "pool-multiply" ||
                                   kind == "to-pool" || kind == "total-pool") {
                            auto encode_pool = [](const cx::PoolOfResources& pool) {
                                std::string encoded = "{\"cpus\":";
                                encoded += curator::py_float_repr(pool.cpus);
                                encoded += ",\"gpus\":";
                                encoded += curator::py_float_repr(pool.gpus);
                                encoded.push_back('}');
                                return encoded;
                            };
                            auto parse_pool = [&](const std::string& json) {
                                const auto fields = curator::decode_json_object(json);
                                cx::PoolOfResources pool;
                                pool.cpus = number_fragment(fields.at("cpus"));
                                pool.gpus = number_fragment(fields.at("gpus"));
                                return pool;
                            };
                            cx::PoolOfResources result;
                            if (kind == "pool-add") {
                                result = cx::pool_add(parse_pool(record.at("a")),
                                                      parse_pool(record.at("b")));
                            } else if (kind == "pool-multiply") {
                                result = cx::pool_multiply_by(parse_pool(record.at("pool")),
                                                              integer_fragment(record.at("factor")));
                            } else if (kind == "to-pool") {
                                cx::Resources resources;
                                resources.cpus = number_fragment(record.at("cpus"));
                                resources.gpus = number_fragment(record.at("gpus"));
                                result = cx::resources_to_pool(resources);
                            } else {
                                cx::ClusterResources cluster;
                                for (const auto& item :
                                     curator::decode_json_array(record.at("nodes"))) {
                                    const auto fields = curator::decode_json_object(item);
                                    cx::NodeResources node;
                                    node.total_cpus = number_fragment(fields.at("total_cpus"));
                                    const long long num_gpus =
                                        integer_fragment(fields.at("num_gpus"));
                                    node.gpus.resize(static_cast<std::size_t>(num_gpus));
                                    cluster.nodes.emplace_back(
                                        fields.count("node_id")
                                            ? json_string(fields, "node_id")
                                            : std::string(),
                                        node);
                                }
                                result = cx::cluster_total_pool(cluster);
                            }
                            out["pool"] = encode_pool(result);
                            output.columns = {"pool"};
                        } else if (kind == "to-dict") {
                            cx::Resources resources;
                            resources.cpus = number_fragment(record.at("cpus"));
                            resources.gpus = number_fragment(record.at("gpus"));
                            const auto entries = cx::resources_to_dict(resources);
                            std::string encoded = "[[\"cpu\"," +
                                                  curator::py_float_repr(entries[0].second) +
                                                  "],[\"gpu\"," +
                                                  curator::py_float_repr(entries[1].second) + "]]";
                            out["entries"] = encoded;
                            output.columns = {"entries"};
                        } else if (kind == "dist-roundtrip") {
                            std::vector<std::pair<std::string, std::string>> env;
                            for (const auto& item : curator::decode_json_array(record.at("env"))) {
                                const auto pair = curator::decode_json_array(item);
                                env.emplace_back(curator::decode_json_string(pair[0]),
                                                 curator::decode_json_string(pair[1]));
                            }
                            try {
                                const auto roundtrip = cx::distributed_execution_params_to_env(
                                    cx::distributed_execution_params_from_env(env));
                                std::string encoded = "[";
                                for (std::size_t i = 0; i < roundtrip.size(); ++i) {
                                    if (i) {
                                        encoded.push_back(',');
                                    }
                                    encoded.push_back('[');
                                    encoded += curator::encode_json_string(roundtrip[i].first);
                                    encoded.push_back(',');
                                    encoded += curator::encode_json_string(roundtrip[i].second);
                                    encoded.push_back(']');
                                }
                                encoded.push_back(']');
                                out["env"] = encoded;
                                out["error"] = "\"\"";
                            } catch (const std::exception& error) {
                                out["env"] = "null";
                                out["error"] = error_field(error.what());
                            }
                            output.columns = {"env", "error"};
                        } else if (kind == "worker-meta") {
                            cx::WorkerMetadata metadata;
                            auto set_opt = [&](const char* key, bool* has, long long* value) {
                                if (record.at(key) != "null") {
                                    *has = true;
                                    *value = integer_fragment(record.at(key));
                                }
                            };
                            set_opt("rank", &metadata.has_rank, &metadata.rank);
                            set_opt("world_size", &metadata.has_world_size, &metadata.world_size);
                            set_opt("local_rank", &metadata.has_local_rank, &metadata.local_rank);
                            if (record.at("master_addr") != "null") {
                                metadata.has_rendevous_params = true;
                                metadata.rendevous_params.master_addr =
                                    curator::decode_json_string(record.at("master_addr"));
                                metadata.rendevous_params.master_port =
                                    integer_fragment(record.at("master_port"));
                            }
                            cx::DistributedExecutionParams params;
                            if (!cx::worker_metadata_distributed_execution_params(metadata,
                                                                                  &params)) {
                                out["params"] = "null";
                            } else {
                                std::string encoded = "{\"rank\":";
                                encoded += std::to_string(params.rank);
                                encoded += ",\"world_size\":";
                                encoded += std::to_string(params.world_size);
                                encoded += ",\"local_rank\":";
                                encoded += std::to_string(params.local_rank);
                                encoded += ",\"master_addr\":";
                                encoded += curator::encode_json_string(params.master_addr);
                                encoded += ",\"master_port\":";
                                encoded += std::to_string(params.master_port);
                                encoded.push_back('}');
                                out["params"] = encoded;
                            }
                            output.columns = {"params"};
                        } else if (kind == "worker-meta-dummy") {
                            const cx::WorkerMetadata metadata = cx::worker_metadata_make_dummy();
                            out["worker_id"] = curator::encode_json_string(metadata.worker_id);
                            out["worker_group_id"] =
                                curator::encode_json_string(metadata.worker_group_id);
                            out["node"] = curator::encode_json_string(metadata.allocation.node);
                            out["cpus"] = curator::py_float_repr(metadata.allocation.cpus);
                            out["should_set"] =
                                metadata.should_set_cuda_visible_devices ? "true" : "false";
                            output.columns = {"worker_id", "worker_group_id", "node", "cpus",
                                              "should_set"};
                        } else {
                            throw std::invalid_argument("unknown cosmos-resources kind: " + kind);
                        }
                    } else if (op == "document-splitter") {
                        curator::DocumentSplitter splitter;
                        splitter.separator = json_string(record, "separator");
                        splitter.text_field = json_string(record, "text_field");
                        splitter.segment_id_field = json_string(record, "segment_id_field");
                        curator::DocumentBatch batch;
                        batch.columns = string_list(record.at("columns"));
                        for (const auto& item : curator::decode_json_array(record.at("rows"))) {
                            batch.records.push_back(curator::decode_json_object(item));
                        }
                        // The upstream counterparts build a pandas DataFrame, which
                        // unifies numeric column dtypes before the stage runs.
                        curator::unify_batch_column_types(batch);
                        const auto result = splitter.process(batch, batch.columns);
                        std::string rows = "[";
                        for (std::size_t i = 0; i < result.records.size(); ++i) {
                            if (i) {
                                rows.push_back(',');
                            }
                            rows += encode_map(result.records[i]);
                        }
                        rows.push_back(']');
                        out["rows"] = rows;
                        output.columns = {"rows"};
                    } else if (op == "document-joiner") {
                        curator::DocumentJoiner joiner;
                        joiner.separator = json_string(record, "separator");
                        joiner.text_field = json_string(record, "text_field");
                        joiner.segment_id_field = json_string(record, "segment_id_field");
                        joiner.document_id_field = json_string(record, "document_id_field");
                        joiner.drop_segment_id_field = record.at("drop") == "true";
                        joiner.has_max_length = record.at("has_max_length") == "true";
                        if (record.at("max_length") != "null") {
                            joiner.max_length = integer_fragment(record.at("max_length"));
                        }
                        joiner.has_length_field = record.at("has_length_field") == "true";
                        if (record.at("length_field") != "null") {
                            joiner.length_field = curator::decode_json_string(record.at("length_field"));
                        }
                        std::vector<std::string> columns = string_list(record.at("columns"));
                        curator::DocumentBatch batch;
                        batch.columns = columns;
                        for (const auto& item : curator::decode_json_array(record.at("rows"))) {
                            batch.records.push_back(curator::decode_json_object(item));
                        }
                        // The upstream counterparts build a pandas DataFrame, which
                        // unifies numeric column dtypes before the stage runs.
                        curator::unify_batch_column_types(batch);
                        const auto result = joiner.process(batch, columns);
                        std::string rows = "[";
                        for (std::size_t i = 0; i < result.records.size(); ++i) {
                            if (i) {
                                rows.push_back(',');
                            }
                            rows += encode_map(result.records[i]);
                        }
                        rows.push_back(']');
                        out["rows"] = rows;
                        output.columns = {"rows"};
                    } else if (op == "add-id") {
                        curator::AddId add_id;
                        add_id.id_field = json_string(record, "id_field");
                        if (record.at("id_prefix") != "null") {
                            add_id.has_id_prefix = true;
                            add_id.id_prefix = curator::decode_json_string(record.at("id_prefix"));
                        }
                        add_id.overwrite = record.at("overwrite") == "true";
                        const auto columns = string_list(record.at("columns"));
                        const auto ids = add_id.make_ids(columns, static_cast<std::size_t>(
                                                                     integer_fragment(record.at("row_count"))),
                                                         json_string(record, "task_id"));
                        out["ids"] = encode_string_array(ids);
                        output.columns = {"ids"};
                    } else if (op == "batched") {
                        std::vector<std::string> values;
                        for (const auto& item : curator::decode_json_array(record.at("values"))) {
                            values.push_back(curator::decode_json_string(item));
                        }
                        const auto batches = curator::batched(values, integer_fragment(record.at("n")));
                        std::string encoded = "[";
                        for (std::size_t i = 0; i < batches.size(); ++i) {
                            if (i) {
                                encoded.push_back(',');
                            }
                            encoded += encode_string_array(batches[i]);
                        }
                        encoded.push_back(']');
                        out["batches"] = encoded;
                        output.columns = {"batches"};
                    } else if (op == "mime-sets") {
                        auto sorted = [](const std::set<std::string>& values) {
                            return std::vector<std::string>(values.begin(), values.end());
                        };
                        out["text_mime"] = encode_string_array(sorted(curator::text_mime_types()));
                        out["html_mime"] = encode_string_array(sorted(curator::html_mime_types()));
                        out["text_magic"] = encode_string_array(sorted(curator::text_magic_types()));
                        out["html_magic"] = encode_string_array(sorted(curator::html_magic_types()));
                        output.columns = {"text_mime", "html_mime", "text_magic", "html_magic"};
                    } else if (op == "interleaved-constants") {
                        out["webdataset"] = encode_string_array(curator::default_webdataset_extensions());
                        out["json"] = encode_string_array(curator::default_json_extensions());
                        out["image"] = encode_string_array(curator::default_image_extensions());
                        output.columns = {"webdataset", "json", "image"};
                    } else if (op == "nemotron-prompts") {
                        out["system"] = curator::encode_json_string(curator::nemotron_cc_system_prompt());
                        out["distill_system"] =
                            curator::encode_json_string(curator::nemotron_cc_distill_system_prompt());
                        out["wikipedia"] =
                            curator::encode_json_string(curator::wikipedia_rephrasing_prompt_template());
                        out["diverse_qa"] =
                            curator::encode_json_string(curator::diverse_qa_prompt_template());
                        out["distill"] = curator::encode_json_string(curator::distill_prompt_template());
                        out["extract_knowledge"] =
                            curator::encode_json_string(curator::extract_knowledge_prompt_template());
                        out["knowledge_list"] =
                            curator::encode_json_string(curator::knowledge_list_prompt_template());
                        output.columns = {"system", "distill_system", "wikipedia", "diverse_qa",
                                          "distill", "extract_knowledge", "knowledge_list"};
                    } else if (op == "conversation-roundtrip") {
                        const auto sample = curator::ConversationSample::from_dict(
                            curator::decode_json_object(
                                curator::decode_json_string(record.at("sample"))));
                        out["dict"] = sample.to_dict_json();
                        output.columns = {"dict"};
                    } else if (op == "validate-source-fields") {
                        const auto sample = curator::decode_json_object(
                            curator::decode_json_string(record.at("sample")));
                        std::vector<std::string> excluded;
                        for (const auto& item : curator::decode_json_array(record.at("excluded"))) {
                            excluded.push_back(curator::decode_json_string(item));
                        }
                        std::vector<std::string> fields;
                        const bool has_fields = record.at("fields") != "null";
                        if (has_fields) {
                            for (const auto& item : curator::decode_json_array(record.at("fields"))) {
                                fields.push_back(curator::decode_json_string(item));
                            }
                        }
                        const auto projected = curator::validate_and_project_source_fields(
                            sample, has_fields ? &fields : nullptr, excluded);
                        out["projected"] = encode_map(projected);
                        output.columns = {"projected"};
                    } else if (op == "resolve-storage-options") {
                        const auto decode_options = [](const std::string& fragment) {
                            curator::JsonMap options;
                            if (fragment != "null") {
                                options = curator::decode_json_object(
                                    curator::decode_json_string(fragment));
                            }
                            return options;
                        };
                        const auto task_meta = decode_options(record.at("task_metadata"));
                        const auto io_kwargs = decode_options(record.at("io_kwargs"));
                        // Upstream distinguishes "no task" (None) from "task without the key";
                        // both decode to the same absent key here, matching .get() semantics.
                        out["options"] = encode_map(
                            curator::resolve_storage_options(&task_meta, &io_kwargs));
                        output.columns = {"options"};
                    } else if (op == "image-text-ratio") {
                        curator::InterleavedImageToTextRatioFilterStage stage;
                        stage.min_ratio = number_fragment(record.at("min"));
                        if (record.at("max") != "null") {
                            stage.has_max_ratio = true;
                            stage.max_ratio = number_fragment(record.at("max"));
                        }
                        const auto columns = string_list(record.at("columns"));
                        std::vector<curator::DocumentBatch::Record> rows;
                        for (const auto& item : curator::decode_json_array(record.at("rows"))) {
                            rows.push_back(curator::decode_json_object(item));
                        }
                        const auto keep = stage.content_keep_mask(rows, columns);
                        std::string encoded = "[";
                        for (std::size_t i = 0; i < keep.size(); ++i) {
                            if (i) {
                                encoded.push_back(',');
                            }
                            encoded += keep[i] ? "true" : "false";
                        }
                        encoded.push_back(']');
                        out["keep"] = encoded;
                        output.columns = {"keep"};
                    } else if (op == "chunk-merge") {
                        curator::ChunkMergeStage stage;
                        stage.text_field = json_string(record, "text_field");
                        stage.has_raw_text_field = record.at("has_raw_text_field") == "true";
                        stage.raw_text_field = json_string(record, "raw_text_field");
                        stage.chunk_id_field = json_string(record, "chunk_id_field");
                        if (record.at("groupby") != "null") {
                            for (const auto& item : curator::decode_json_array(record.at("groupby"))) {
                                stage.groupby_columns.push_back(curator::decode_json_string(item));
                            }
                        }
                        if (record.at("markers") != "null") {
                            for (const auto& item : curator::decode_json_array(record.at("markers"))) {
                                stage.no_content_markers.push_back(curator::decode_json_string(item));
                            }
                        }
                        if (record.at("sums") != "null") {
                            for (const auto& item : curator::decode_json_array(record.at("sums"))) {
                                stage.sum_columns.push_back(curator::decode_json_string(item));
                            }
                        }
                        stage.max_text_length = integer_fragment(record.at("max_text_length"));
                        stage.separator = json_string(record, "separator");
                        const auto columns = string_list(record.at("columns"));
                        curator::DocumentBatch batch;
                        batch.columns = columns;
                        for (const auto& item : curator::decode_json_array(record.at("rows"))) {
                            batch.records.push_back(curator::decode_json_object(item));
                        }
                        // The upstream counterparts build a pandas DataFrame, which
                        // unifies numeric column dtypes before the stage runs.
                        curator::unify_batch_column_types(batch);
                        const auto result = stage.process(batch, columns);
                        std::string rows = "[";
                        for (std::size_t i = 0; i < result.records.size(); ++i) {
                            if (i) {
                                rows.push_back(',');
                            }
                            rows += encode_map(result.records[i]);
                        }
                        rows.push_back(']');
                        out["rows"] = rows;
                        output.columns = {"rows"};
                    } else if (op == "prompts-constants") {
                        out["html_to_text_prompt"] =
                            curator::encode_json_string(curator::html_to_text_prompt());
                        out["html_to_text_prompt_code"] =
                            curator::encode_json_string(curator::html_to_text_prompt_code());
                        out["math_topic_classification_prompt"] =
                            curator::encode_json_string(curator::math_topic_classification_prompt());
                        out["code_quality_prompt_simplified"] =
                            curator::encode_json_string(curator::code_quality_prompt_simplified());
                        out["code_quality_prompt"] =
                            curator::encode_json_string(curator::code_quality_prompt());
                        out["mind_two_profs"] =
                            curator::encode_json_string(curator::mind_two_profs());
                        out["mind_teacher_student"] =
                            curator::encode_json_string(curator::mind_teacher_student());
                        out["mind_two_students"] =
                            curator::encode_json_string(curator::mind_two_students());
                        out["mind_interview"] =
                            curator::encode_json_string(curator::mind_interview());
                        out["mind_problem_solving"] =
                            curator::encode_json_string(curator::mind_problem_solving());
                        out["mind_layman_knowall"] =
                            curator::encode_json_string(curator::mind_layman_knowall());
                        out["mind_debate"] = curator::encode_json_string(curator::mind_debate());
                        output.columns = {"html_to_text_prompt", "html_to_text_prompt_code",
                                          "math_topic_classification_prompt",
                                          "code_quality_prompt_simplified", "code_quality_prompt",
                                          "mind_two_profs", "mind_teacher_student",
                                          "mind_two_students", "mind_interview",
                                          "mind_problem_solving", "mind_layman_knowall",
                                          "mind_debate"};
                    } else if (op == "core-constants") {
                        const auto put_int = [&out](const char* key, long long value) {
                            out[key] = std::to_string(value);
                        };
                        const auto put_str = [&out](const char* key, const std::string& value) {
                            out[key] = curator::encode_json_string(value);
                        };
                        put_int("core_default_ray_port", curator::default_ray_port());
                        put_int("core_default_ray_dashboard_port",
                                curator::default_ray_dashboard_port());
                        put_str("core_default_ray_temp_dir", curator::default_ray_temp_dir());
                        put_int("core_default_ray_metrics_port",
                                curator::default_ray_metrics_port());
                        put_str("core_default_ray_dashboard_host",
                                curator::default_ray_dashboard_host());
                        put_int("core_default_ray_client_server_port",
                                curator::default_ray_client_server_port());
                        put_int("core_default_ray_autoscaler_metric_port",
                                curator::default_ray_autoscaler_metric_port());
                        put_int("core_default_ray_dashboard_metric_port",
                                curator::default_ray_dashboard_metric_port());
                        put_int("core_default_ray_serve_haproxy_metrics_port",
                                curator::default_ray_serve_haproxy_metrics_port());
                        put_int("core_default_ray_serve_haproxy_stats_port",
                                curator::default_ray_serve_haproxy_stats_port());
                        put_int("core_default_ray_min_worker_port",
                                curator::default_ray_min_worker_port());
                        put_int("core_default_ray_max_worker_port",
                                curator::default_ray_max_worker_port());
                        put_int("core_ray_cluster_start_verification_timeout",
                                curator::ray_cluster_start_verification_timeout());
                        put_int("core_default_serve_port", curator::default_serve_port());
                        put_int("core_default_serve_health_timeout_s",
                                curator::default_serve_health_timeout_s());
                        put_int("serve_sigterm_wait_s", curator::sigterm_wait_s());
                        put_int("serve_sigkill_wait_s", curator::sigkill_wait_s());
                        put_int("serve_placement_group_ready_timeout_s",
                                curator::placement_group_ready_timeout_s());
                        out["serve_worker_node_label"] = curator::worker_node_label_json();
                        out["serve_noset_cuda_runtime_env"] =
                            curator::noset_cuda_runtime_env_json();
                        put_str("metrics_grafana_version", curator::grafana_version());
                        put_str("metrics_prometheus_yaml_template",
                                curator::prometheus_yaml_template());
                        put_str("metrics_prometheus_port_file", curator::prometheus_port_file());
                        put_str("metrics_prometheus_pid_file", curator::prometheus_pid_file());
                        put_str("metrics_grafana_port_file", curator::grafana_port_file());
                        put_str("metrics_grafana_pid_file", curator::grafana_pid_file());
                        put_str("metrics_grafana_ini_template", curator::grafana_ini_template());
                        put_str("metrics_grafana_dashboard_yaml_template",
                                curator::grafana_dashboard_yaml_template());
                        put_str("metrics_grafana_datasource_yaml_template",
                                curator::grafana_datasource_yaml_template());
                        put_int("metrics_default_prometheus_web_port",
                                curator::default_prometheus_web_port());
                        put_int("metrics_default_grafana_web_port",
                                curator::default_grafana_web_port());
                        out["metrics_default_path"] = curator::encode_json_string(
                            curator::default_nemo_curator_metrics_path(
                                integer_fragment(record.at("uid"))));
                        put_str("fuzzy_minhash_field", curator::curator_default_minhash_field());
                        put_str("fuzzy_bucket_field", curator::curator_lsh_bucket_field());
                        put_str("fuzzy_group_field",
                                curator::curator_fuzzy_duplicate_group_field());
                        put_str("text_model_input_id_field", curator::input_id_field());
                        put_str("text_model_attention_mask_field", curator::attention_mask_field());
                        put_str("text_model_seq_order_field", curator::seq_order_field());
                        put_str("text_model_token_length_field", curator::token_length_field());
                        output.columns = {"core_default_ray_port", "core_default_ray_dashboard_port",
                                          "core_default_ray_temp_dir", "core_default_ray_metrics_port",
                                          "core_default_ray_dashboard_host",
                                          "core_default_ray_client_server_port",
                                          "core_default_ray_autoscaler_metric_port",
                                          "core_default_ray_dashboard_metric_port",
                                          "core_default_ray_serve_haproxy_metrics_port",
                                          "core_default_ray_serve_haproxy_stats_port",
                                          "core_default_ray_min_worker_port",
                                          "core_default_ray_max_worker_port",
                                          "core_ray_cluster_start_verification_timeout",
                                          "core_default_serve_port", "core_default_serve_health_timeout_s",
                                          "serve_sigterm_wait_s", "serve_sigkill_wait_s",
                                          "serve_placement_group_ready_timeout_s",
                                          "serve_worker_node_label", "serve_noset_cuda_runtime_env",
                                          "metrics_grafana_version", "metrics_prometheus_yaml_template",
                                          "metrics_prometheus_port_file", "metrics_prometheus_pid_file",
                                          "metrics_grafana_port_file", "metrics_grafana_pid_file",
                                          "metrics_grafana_ini_template",
                                          "metrics_grafana_dashboard_yaml_template",
                                          "metrics_grafana_datasource_yaml_template",
                                          "metrics_default_prometheus_web_port",
                                          "metrics_default_grafana_web_port", "metrics_default_path",
                                          "fuzzy_minhash_field", "fuzzy_bucket_field", "fuzzy_group_field",
                                          "text_model_input_id_field", "text_model_attention_mask_field",
                                          "text_model_seq_order_field", "text_model_token_length_field"};
                    } else if (op == "format-name-suffix") {
                        out["name"] = curator::encode_json_string(curator::format_name_with_suffix(
                            json_string(record, "model_identifier"),
                            json_string(record, "suffix")));
                        output.columns = {"name"};
                    } else if (op == "fragment-py-str") {
                        // pandas .astype(str) of the decoded JSON value; dict keys must
                        // render in JSON insertion order (CPython dict repr).
                        out["str"] = curator::encode_json_string(
                            curator::detail::fragment_to_py_str(record.at("value")));
                        output.columns = {"str"};
                    } else if (op == "resolve-filename-column") {
                        const std::string column = curator::resolve_filename_column(
                            record.at("value"), json_string(record, "invalid_repr"));
                        out["column"] = column.empty() ? "null"
                                                       : curator::encode_json_string(column);
                        output.columns = {"column"};
                    } else if (op == "file-group-id") {
                        std::vector<std::string> paths;
                        for (const auto& item : curator::decode_json_array(record.at("paths"))) {
                            paths.push_back(curator::decode_json_string(item));
                        }
                        out["id"] = curator::encode_json_string(
                            curator::file_group_deterministic_id(std::move(paths)));
                        output.columns = {"id"};
                    } else if (op == "lance-task-id") {
                        std::vector<long long> fragment_ids;
                        for (const auto& item : curator::decode_json_array(
                                 record.at("fragment_ids"))) {
                            fragment_ids.push_back(integer_fragment(item));
                        }
                        out["id"] = curator::encode_json_string(
                            curator::lance_read_task_deterministic_id(
                                json_string(record, "path"),
                                integer_fragment(record.at("version")), fragment_ids));
                        output.columns = {"id"};
                    } else if (op == "ocr-item") {
                        std::vector<curator::OCRDenseItem> items;
                        for (const auto& raw : curator::decode_json_array(record.at("items"))) {
                            items.push_back(curator::OCRDenseItem::from_dict(
                                curator::decode_json_object(raw)));
                        }
                        const auto joined = curator::OCRDenseItem::join(
                            items, json_string(record, "separator"));
                        std::string first = "null";
                        if (!items.empty()) {
                            first = items.front().to_dict_json();
                        }
                        out["first"] = first;
                        out["joined"] = joined.to_dict_json();
                        output.columns = {"first", "joined"};
                    } else if (op == "find-closest-indices") {
                        std::vector<float> src;
                        for (const auto& item : curator::decode_json_array(record.at("src"))) {
                            src.push_back(static_cast<float>(number_fragment(item)));
                        }
                        std::vector<float> dst;
                        for (const auto& item : curator::decode_json_array(record.at("dst"))) {
                            dst.push_back(static_cast<float>(number_fragment(item)));
                        }
                        const auto indices = curator::find_closest_indices(src, dst);
                        std::string encoded = "[";
                        for (std::size_t i = 0; i < indices.size(); ++i) {
                            if (i) {
                                encoded.push_back(',');
                            }
                            encoded += std::to_string(indices[i]);
                        }
                        encoded.push_back(']');
                        out["indices"] = encoded;
                        output.columns = {"indices"};
                    } else if (op == "json-uuid") {
                        out["canonical"] = curator::encode_json_string(
                            curator::json_encoder_custom_uuid(json_string(record, "text")));
                        output.columns = {"canonical"};
                    } else if (op == "modifier-norm") {
                        std::vector<curator::ModifierDesc> modifiers;
                        for (const auto& item : curator::decode_json_array(record.at("modifiers"))) {
                            modifiers.push_back({curator::decode_json_string(item)});
                        }
                        const int input_kind = static_cast<int>(integer_fragment(record.at("input_kind")));
                        std::vector<std::vector<std::string>> input_fields;
                        for (const auto& group : curator::decode_json_array(record.at("input_fields"))) {
                            std::vector<std::string> fields;
                            for (const auto& item : curator::decode_json_array(group)) {
                                fields.push_back(curator::decode_json_string(item));
                            }
                            input_fields.push_back(std::move(fields));
                        }
                        const int output_kind = static_cast<int>(integer_fragment(record.at("output_kind")));
                        std::vector<std::string> output_fields;
                        std::vector<bool> output_present;
                        for (const auto& item : curator::decode_json_array(record.at("output_fields"))) {
                            if (item == "null") {
                                output_fields.emplace_back();
                                output_present.push_back(false);
                            } else {
                                output_fields.push_back(curator::decode_json_string(item));
                                output_present.push_back(true);
                            }
                        }
                        if (input_kind == -1) {
                            throw std::invalid_argument("Input field cannot be None");
                        }
                        if (modifiers.empty()) {
                            throw std::invalid_argument("modifier_fn list cannot be empty");
                        }
                        const auto normalized_in = curator::normalize_input_fields(
                            input_kind, input_fields, modifiers);
                        const auto normalized_out = curator::normalize_output_fields(
                            output_kind, output_fields, output_present, normalized_in, modifiers);
                        std::string in_rendered = "[";
                        for (std::size_t i = 0; i < normalized_in.size(); ++i) {
                            if (i) {
                                in_rendered.push_back(',');
                            }
                            in_rendered += encode_string_array(normalized_in[i]);
                        }
                        in_rendered.push_back(']');
                        out["stage_name"] = curator::encode_json_string(
                            curator::get_modifier_stage_name(modifiers));
                        out["input_fields"] = in_rendered;
                        out["output_fields"] = encode_string_array(normalized_out);
                        output.columns = {"stage_name", "input_fields", "output_fields"};
                    } else if (op == "text-utils") {
                        const std::string fn = json_string(record, "fn");
                        if (fn == "paragraphs" || fn == "sentences") {
                            const std::string text = curator::decode_json_string(record.at("text"));
                            const auto items = fn == "paragraphs"
                                                   ? curator::get_paragraphs(text)
                                                   : curator::get_sentences(text);
                            std::string rendered = "[";
                            for (std::size_t i = 0; i < items.size(); ++i) {
                                if (i) {
                                    rendered.push_back(',');
                                }
                                rendered += curator::encode_json_string(items[i]);
                            }
                            rendered.push_back(']');
                            out["items"] = rendered;
                            output.columns = {"items"};
                        } else if (fn == "ngrams") {
                            std::vector<std::string> items;
                            for (const auto& item : curator::decode_json_array(record.at("items"))) {
                                items.push_back(curator::decode_json_string(item));
                            }
                            const auto ngrams = curator::get_ngrams(
                                items, static_cast<std::size_t>(integer_fragment(record.at("n"))));
                            std::string rendered = "[";
                            for (std::size_t i = 0; i < ngrams.size(); ++i) {
                                if (i) {
                                    rendered.push_back(',');
                                }
                                rendered += encode_string_array(ngrams[i]);
                            }
                            rendered.push_back(']');
                            out["ngrams"] = rendered;
                            output.columns = {"ngrams"};
                        } else if (fn == "top-bottom") {
                            std::vector<long long> indices;
                            for (const auto& item : curator::decode_json_array(record.at("indices"))) {
                                indices.push_back(std::strtoll(item.c_str(), nullptr, 10));
                            }
                            out["result"] =
                                curator::is_paragraph_indices_in_top_or_bottom_only(
                                    indices, integer_fragment(record.at("num_paragraphs")))
                                    ? "true"
                                    : "false";
                            output.columns = {"result"};
                        } else if (fn == "remove-punct") {
                            out["text"] = curator::encode_json_string(
                                curator::remove_punctuation(curator::decode_json_string(record.at("text"))));
                            output.columns = {"text"};
                        } else if (fn == "get-words") {
                            const auto words = curator::get_words(
                                curator::decode_json_string(record.at("text")));
                            std::string positions = "[";
                            for (std::size_t i = 0; i < words.second.size(); ++i) {
                                if (i) {
                                    positions.push_back(',');
                                }
                                positions += std::to_string(words.second[i]);
                            }
                            positions.push_back(']');
                            out["words"] = encode_string_array(words.first);
                            out["positions"] = positions;
                            output.columns = {"words", "positions"};
                        } else {
                            throw std::invalid_argument("unknown text-utils fn: " + fn);
                        }
                    } else if (op == "constants") {
                        const std::string fn = json_string(record, "fn");
                        auto encode_data = [](const std::vector<std::string>& items) {
                            std::string rendered = "[";
                            for (std::size_t i = 0; i < items.size(); ++i) {
                                if (i) {
                                    rendered.push_back(',');
                                }
                                rendered += curator::encode_json_string(items[i]);
                            }
                            rendered.push_back(']');
                            return rendered;
                        };
                        if (fn == "data") {
                            out["end_marks"] = encode_data(curator::ConstantsData::end_marks());
                            out["ellipsis_marks"] = encode_data(curator::ConstantsData::ellipsis_marks());
                            out["policy_substrings"] = encode_data(curator::ConstantsData::policy_substrings());
                            out["white_space_list"] =
                                encode_data(curator::ConstantsData::white_space_list());
                            out["common_english_words"] =
                                encode_data(curator::ConstantsData::common_english_words());
                            out["bullet_list"] = encode_data(curator::ConstantsData::bullet_list());
                            output.columns = {"end_marks",      "ellipsis_marks", "policy_substrings",
                                              "white_space_list", "common_english_words", "bullet_list"};
                        } else {
                            const std::string text = curator::decode_json_string(record.at("text"));
                            if (fn == "alpha-count") {
                                out["count"] = std::to_string(curator::regex_alpha_count(text));
                            } else if (fn == "digit-count") {
                                out["count"] = std::to_string(curator::regex_digit_count(text));
                            } else if (fn == "alphanum-count") {
                                out["count"] = std::to_string(curator::regex_alphanum_count(text));
                            } else if (fn == "paren-count") {
                                out["count"] = std::to_string(curator::regex_paren_count(text));
                            } else if (fn == "hash-runs") {
                                out["count"] = std::to_string(curator::regex_hash_run_count(text));
                            } else if (fn == "url-findall") {
                                std::string matches = "[";
                                const auto urls = curator::regex_url_findall(text);
                                for (std::size_t i = 0; i < urls.size(); ++i) {
                                    if (i) {
                                        matches.push_back(',');
                                    }
                                    matches += curator::encode_json_string(urls[i]);
                                }
                                matches.push_back(']');
                                out["matches"] = matches;
                                out["count"] = std::to_string(urls.size());
                                output.columns = {"matches", "count"};
                            } else if (fn == "alpha-search") {
                                out["found"] = curator::regex_alpha_search(text) ? "true" : "false";
                                output.columns = {"found"};
                            } else if (fn == "digit-search") {
                                out["found"] = curator::regex_digit_search(text) ? "true" : "false";
                                output.columns = {"found"};
                            } else {
                                throw std::invalid_argument("unknown constants fn: " + fn);
                            }
                            if (fn != "url-findall" && fn != "alpha-search" && fn != "digit-search") {
                                output.columns = {"count"};
                            }
                        }
                    } else {
                        throw std::invalid_argument("unknown op: " + op);
                    }
                } catch (const std::exception& error) {
                    out.clear();
                    out["error"] = curator::encode_json_string(error.what());
                    output.columns = {"error"};
                }
                output.records.push_back(out);
            }
            curator::write_jsonl(output, std::cout);
            return 0;
        }
        check_filters();
        check_chain();
        check_split_stages();
        check_per_extension();
        check_boilerplate_modifier();
        check_video_tasks();
        std::istringstream writer_input("{\"text\":\"a\"}\n");
        const auto batch = curator::read_jsonl(writer_input);
        std::ostringstream output;
        curator::write_jsonl(batch, output, {});
        check(output.str() == "\n", "explicitly empty projection must not write any records");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
