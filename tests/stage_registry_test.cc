// Tests for the stage registry (stages/registry.h, stages/builtin_stages.h): the executors rebuild
// stages on a worker from a class name plus a JSON config, so a rebuilt stage must behave exactly
// like the stage the driver planned with.

#include "curator/stages/builtin_stages.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/filters/factory.h"
#include "curator/stages/text/filters/score_filter.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/tasks/document.h"

#include <functional>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void check(bool passed, const std::string& message) {
    if (!passed) {
        throw std::runtime_error(message);
    }
}

bool throws_invalid_argument(const std::function<void()>& body) {
    try {
        body();
    } catch (const std::invalid_argument&) {
        return true;
    }
    return false;
}

curator::DocumentBatch parse(const std::string& jsonl) {
    std::istringstream input(jsonl);
    return curator::read_jsonl(input);
}

std::string serialise(const curator::DocumentBatch& batch) {
    std::ostringstream out;
    curator::write_jsonl(batch, out);
    return out.str();
}

void check_registered_names() {
    const std::vector<std::string> names = curator::registered_stage_names();
    const std::vector<std::string> expected = {"ExactDuplicates", "ScoreFilter", "TextLengthFilter"};
    check(names == expected, "registered names must be sorted and complete");
}

void check_unknown_stage() {
    check(throws_invalid_argument([] { curator::build_stage("FakeStage", "{}"); }),
          "an unregistered class name must be rejected");
    check(throws_invalid_argument([] { curator::build_stage("ScoreFilter", "[]"); }),
          "a non-object config must be rejected");
    check(throws_invalid_argument([] { curator::build_stage("ScoreFilter", "{\"filters\": []}"); }),
          "ScoreFilter needs exactly one of filters and preset");
    check(throws_invalid_argument([] { curator::build_stage("ScoreFilter", "{\"bogus\": 1}"); }),
          "unknown config keys must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("ScoreFilter", "{\"filters\": [{\"filter\": \"nope\"}]}");
          }),
          "an unknown filter name must be rejected");
}

void check_score_filter_matches_direct_construction() {
    std::shared_ptr<curator::ProcessingStage> stage = curator::build_stage(
        "ScoreFilter",
        "{\"filters\": [{\"filter\": \"word-count\", \"min\": 2, \"max\": 10}],"
        " \"score_fields\": [\"wc\"]}");
    check(stage->class_name() == "ScoreFilter", "class_name must be ScoreFilter");

    // The same filter the CLI would build from --filter word-count --min 2 --max 10.
    curator::DocumentFilterOptions options;
    options.name = "word-count";
    options.minimum = "2";
    options.maximum = "10";
    const curator::ScoreFilter direct(curator::make_document_filter(options, "en"),
                                      std::string("text"), std::string("wc"));

    const std::string input =
        "{\"text\":\"one two three\",\"id\":1}\n"
        "{\"text\":\"one\",\"id\":2}\n"
        "{\"text\":\"a b c d e f g h i j k\",\"id\":3}\n";
    const std::string rebuilt_output = serialise(stage->process_data(parse(input)));
    const std::string direct_output = serialise(direct.process(parse(input)));
    check(rebuilt_output == direct_output, "rebuilt ScoreFilter must equal a direct ScoreFilter");
    check(rebuilt_output == "{\"text\":\"one two three\",\"id\":1,\"wc\":3}\n",
          "word-count must keep only the 2..10 word document and write its score");
}

void check_score_filter_preset() {
    // Two records: one ordinary English paragraph and one three-word stub. The english heuristic
    // chain (word-count 50..100000 among others) keeps only the paragraph.
    const std::string paragraph =
        "Natural language processing systems often rely on large corpora of text collected from "
        "the web. Such data must be cleaned before it can be used for training, because raw "
        "documents frequently contain boilerplate, navigation links, advertisements, and other "
        "material that adds no value to the model. A common approach is to apply a sequence of "
        "heuristic filters, each of which scores a document against a simple statistic and keeps "
        "the document when the score falls within an acceptable range. The word count filter, for "
        "example, removes documents that are either far too short to carry meaning or so long that "
        "they suggest a concatenation error. Punctuation ratios, whitespace ratios, and the share "
        "of symbols compared to words all help identify machine generated or poorly formatted "
        "pages.";

    std::shared_ptr<curator::ProcessingStage> stage =
        curator::build_stage("ScoreFilter", "{\"preset\": \"english\"}");
    curator::DocumentBatch input;
    input.columns = {"text", "id"};
    input.records.push_back(curator::OrderedMap{{"text", curator::encode_json_string(paragraph)},
                                                {"id", "1"}});
    input.records.push_back(curator::OrderedMap{{"text", "\"one two three\""}, {"id", "2"}});

    const curator::DocumentBatch out = stage->process_data(input);
    check(serialise(out) == "{\"text\":" + curator::encode_json_string(paragraph) + ",\"id\":1}\n",
          "the english preset must keep the paragraph and drop the stub");

    check(throws_invalid_argument([] {
              curator::build_stage("ScoreFilter", "{\"preset\": \"english\", \"score_fields\": [\"x\"]}");
          }),
          "preset cannot take per-filter score fields");
}

void check_score_filter_chain_fields() {
    // What the CLI gets from: --filter word-count --min 5 --score-field wc
    //                       --filter repeated-lines --min 0.5 --score-field rl
    std::shared_ptr<curator::ProcessingStage> stage = curator::build_stage(
        "ScoreFilter",
        "{\"filters\": [{\"filter\": \"word-count\", \"min\": 5, \"score_field\": \"wc\"},"
        " {\"filter\": \"repeated-lines\", \"min\": 0.5, \"score_field\": \"rl\"}]}");
    const curator::DocumentBatch out = stage->process_data(parse(
        "{\"text\":\"one two three four five\",\"id\":1}\n"
        "{\"text\":\"two words\",\"id\":2}\n"));
    check(serialise(out) == "{\"text\":\"one two three four five\",\"id\":1,\"wc\":5,\"rl\":1.0}\n",
          "per-filter score fields must be written in filter order");

    // The same stage expressed with the top-level lists.
    std::shared_ptr<curator::ProcessingStage> listed = curator::build_stage(
        "ScoreFilter",
        "{\"filters\": [{\"filter\": \"word-count\", \"min\": 5}, {\"filter\": \"repeated-lines\","
        " \"min\": 0.5}], \"score_fields\": [\"wc\", \"rl\"]}");
    check(serialise(listed->process_data(parse(
              "{\"text\":\"one two three four five\",\"id\":1}\n"
              "{\"text\":\"two words\",\"id\":2}\n"))) ==
              "{\"text\":\"one two three four five\",\"id\":1,\"wc\":5,\"rl\":1.0}\n",
          "top-level score_fields must equal per-filter score_field");

    // Per-filter invert: the CLI's --invert, and the top-level list must agree.
    const std::string input =
        "{\"text\":\"one two three four five\",\"id\":1}\n{\"text\":\"a\",\"id\":2}\n";
    std::shared_ptr<curator::ProcessingStage> per_filter = curator::build_stage(
        "ScoreFilter", "{\"filters\": [{\"filter\": \"word-count\", \"min\": 5, \"invert\": true}]}");
    check(serialise(per_filter->process_data(parse(input))) == "{\"text\":\"a\",\"id\":2}\n",
          "per-filter invert must keep the rejected documents");

    std::shared_ptr<curator::ProcessingStage> listed_invert = curator::build_stage(
        "ScoreFilter", "{\"filters\": [{\"filter\": \"word-count\", \"min\": 5}], \"invert\": [true]}");
    check(serialise(listed_invert->process_data(parse(input))) == "{\"text\":\"a\",\"id\":2}\n",
          "top-level invert must equal per-filter invert");
}

void check_score_filter_sizing() {
    std::shared_ptr<curator::ProcessingStage> stage = curator::build_stage(
        "ScoreFilter",
        "{\"filters\": [{\"filter\": \"word-count\"}], \"batch_size\": 64, \"num_workers\": 3,"
        " \"num_workers_per_node\": 2.0, \"cpus\": 2.5}");
    check(stage->has_batch_size() && stage->batch_size() == 64, "batch_size must round-trip");
    check(stage->has_num_workers() && stage->num_workers() == 3, "num_workers must round-trip");
    check(stage->has_num_workers_per_node() && stage->num_workers_per_node() == 2.0,
          "num_workers_per_node must round-trip");
    check(stage->resources().cpus == 2.5, "cpus must round-trip");
}

void check_text_length_filter() {
    std::shared_ptr<curator::ProcessingStage> stage =
        curator::build_stage("TextLengthFilter", "{\"min_length\": 2, \"max_length\": 2}");
    const curator::DocumentBatch out = stage->process_data(parse(
        "{\"text\":\"a\",\"id\":1}\n"
        "{\"text\":\"ab\",\"id\":2}\n"
        "{\"text\":\"中文\",\"id\":3}\n"
        "{\"text\":\"abc\",\"id\":4}\n"));
    check(serialise(out) == "{\"text\":\"ab\",\"id\":2}\n{\"text\":\"中文\",\"id\":3}\n",
          "lengths are code points, bounds inclusive");

    std::shared_ptr<curator::ProcessingStage> unbounded =
        curator::build_stage("TextLengthFilter", "{\"min_length\": 3}");
    const curator::DocumentBatch kept = unbounded->process_data(parse(
        "{\"text\":\"a\",\"id\":1}\n{\"text\":\"abc\",\"id\":2}\n"));
    check(serialise(kept) == "{\"text\":\"abc\",\"id\":2}\n", "max_length is optional");

    check(throws_invalid_argument([] {
              curator::build_stage("TextLengthFilter", "{\"min_length\": 3, \"max_length\": 2}");
          }),
          "an inverted range must be rejected");
}

void check_exact_dedup() {
    std::shared_ptr<curator::ProcessingStage> stage = curator::build_stage("ExactDuplicates", "{}");
    check(stage->has_batch_size() && stage->batch_size() == 1, "default batch_size is 1");
    const curator::DocumentBatch first = stage->process_data(parse(
        "{\"text\":\"a\",\"id\":1}\n{\"text\":\"a\",\"id\":2}\n{\"text\":\"b\",\"id\":3}\n"));
    check(serialise(first) == "{\"text\":\"a\",\"id\":1}\n{\"text\":\"b\",\"id\":3}\n",
          "duplicates within a batch are dropped, first wins");
    const curator::DocumentBatch second =
        stage->process_data(parse("{\"text\":\"a\",\"id\":4}\n{\"text\":\"c\",\"id\":5}\n"));
    check(serialise(second) == "{\"text\":\"c\",\"id\":5}\n",
          "stage state persists across batches, like a single-worker stage");
}

void check_stage_runtime_env() {
    std::shared_ptr<curator::ProcessingStage> stage = curator::build_stage(
        "TextLengthFilter",
        "{\"min_length\": 1, \"runtime_env\": {\"env_vars\": {\"K\": \"V\"}}}");
    check(stage->runtime_env() == "{\"env_vars\": {\"K\": \"V\"}}",
          "runtime_env must round-trip as the stage's Ray runtime env");
    check(stage->has_num_workers() == false, "runtime_env must not affect worker sizing");
    check(throws_invalid_argument([] {
              curator::build_stage("TextLengthFilter", "{\"runtime_env\": \"nope\"}");
          }),
          "runtime_env must be an object");
}

}  // namespace

int main() {
    try {
        check_registered_names();
        check_unknown_stage();
        check_score_filter_matches_direct_construction();
        check_score_filter_preset();
        check_score_filter_chain_fields();
        check_score_filter_sizing();
        check_text_length_filter();
        check_exact_dedup();
        check_stage_runtime_env();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
