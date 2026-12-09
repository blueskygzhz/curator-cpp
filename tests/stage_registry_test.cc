// Tests for the stage registry (stages/registry.h, stages/builtin_stages.h): the executors rebuild
// stages on a worker from a class name plus a JSON config, so a rebuilt stage must behave exactly
// like the stage the driver planned with.

#include "curator/backends/pipeline_spec.h"
#include "curator/backends/utils.h"
#include "curator/stages/builtin_stages.h"
#include "curator/stages/deduplication/exact_dedup.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/filters/factory.h"
#include "curator/stages/text/filters/score_filter.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/stages/text/modifiers/modify_spec.h"
#include "curator/stages/text/modules.h"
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
    const std::vector<std::string> expected = {"DocumentJoiner", "DocumentSplitter", "ExactDuplicates",
                                               "Modify", "ScoreFilter", "TextLengthFilter"};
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
    check(stage->is_barrier(), "ExactDuplicates must declare itself a barrier");

    // Whole-input semantics: a duplicate in a later batch is removed too, first occurrence wins,
    // and the internal ID column does not leak into the output. The registry-built stage, run on
    // the whole input, must equal the direct exact_dedup_whole_input result.
    const std::string dup_input =
        "{\"text\":\"a\",\"id\":1}\n{\"text\":\"b\",\"id\":3}\n{\"text\":\"a\",\"id\":2}\n"
        "{\"text\":\"c\",\"id\":5}\n";
    const curator::DocumentBatch whole = curator::exact_dedup_whole_input(parse(dup_input));
    check(serialise(stage->process_data(parse(dup_input))) == serialise(whole),
          "ExactDuplicates process_data must equal the whole-input dedup");
    check(serialise(whole) == "{\"text\":\"a\",\"id\":1}\n{\"text\":\"b\",\"id\":3}\n{\"text\":\"c\",\"id\":5}\n",
          "whole-input dedup keeps the first occurrence in input order");
    check(whole.columns == std::vector<std::string>({"text", "id"}),
          "the internal dedup ID column must be dropped from the columns");

    // normalize_text is the CLI's --normalize-text: case and whitespace runs fold together.
    const std::string folded =
        "{\"text\":\"Hello World\",\"id\":1}\n{\"text\":\"hello   world \",\"id\":2}\n{\"text\":\"other\",\"id\":3}\n";
    check(serialise(curator::exact_dedup_whole_input(parse(folded), "text", true)) ==
              "{\"text\":\"Hello World\",\"id\":1}\n{\"text\":\"other\",\"id\":3}\n",
          "normalize_text must treat case and whitespace variants as duplicates");
    check(serialise(curator::exact_dedup_whole_input(parse(folded), "text", false)) ==
              serialise(parse(folded)),
          "without normalize_text the variants are distinct");

    std::shared_ptr<curator::ProcessingStage> normalized =
        curator::build_stage("ExactDuplicates", "{\"normalize_text\": true}");
    const auto typed = std::dynamic_pointer_cast<curator::ExactDedupStage>(normalized);
    check(typed && typed->normalize_text(), "normalize_text must round-trip through the stage config");
    check(throws_invalid_argument([] { curator::build_stage("ExactDuplicates", "{\"bogus\": 1}"); }),
          "unknown ExactDuplicates config keys must be rejected");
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

void check_pipeline_options() {
    // XennaExecutor._get_pipeline_config: absent keys keep the upstream defaults, present ones win.
    const curator::PipelineOptions defaults =
        curator::read_pipeline_options(curator::decode_json_object("{}"));
    check(defaults.execution_mode == curator::ExecutionMode::kStreaming &&
              defaults.logging_interval_s == 60 && !defaults.ignore_failures &&
              defaults.cpu_allocation_percentage == 0.95 && defaults.autoscale_interval_s == 180.0,
          "absent pipeline keys must keep the Xenna defaults");

    const curator::PipelineOptions configured = curator::read_pipeline_options(
        curator::decode_json_object("{\"execution_mode\": \"batch\", \"logging_interval\": 5, "
                                    "\"ignore_failures\": true, \"cpu_allocation_percentage\": "
                                    "0.5, \"autoscale_interval_s\": 30}"));
    check(configured.execution_mode == curator::ExecutionMode::kBatch &&
              configured.logging_interval_s == 5 && configured.ignore_failures &&
              configured.cpu_allocation_percentage == 0.5 && configured.autoscale_interval_s == 30.0,
          "present pipeline keys must override the defaults");
    check(throws_invalid_argument([] {
              curator::read_pipeline_options(
                  curator::decode_json_object("{\"execution_mode\": \"nope\"}"));
          }),
          "an unknown execution_mode must be rejected");

    // StageSpec's Optional fields: set in the stage spec, else the pipeline/cosmos_xenna default.
    // No builtin stage emits these keys, so the fallback is exercised on a hand-built plan.
    curator::StagePlan plan;
    plan.name = "tuned";
    plan.has_slots_per_actor = true;
    plan.slots_per_actor = 4;
    plan.has_ignore_failures = true;
    plan.ignore_failures = true;
    check(curator::stage_slots_per_actor(curator::StagePlan(), defaults) == 2 &&
              curator::stage_num_setup_attempts(curator::StagePlan(), defaults) == 1 &&
              curator::stage_worker_restart_interval_m(curator::StagePlan(), defaults) == 1 &&
              curator::stage_worker_max_lifetime_m(curator::StagePlan(), defaults) == 0,
          "an unset stage spec knob must keep the cosmos_xenna default");
    check(curator::stage_slots_per_actor(plan, defaults) == 4 &&
              curator::stage_ignore_failures(plan, defaults),
          "a stage spec knob must win over the pipeline default");

    // ignore_failures is the one knob whose default comes from the pipeline config.
    curator::PipelineOptions lenient = defaults;
    lenient.ignore_failures = true;
    check(!curator::stage_ignore_failures(curator::StagePlan(), defaults) &&
              curator::stage_ignore_failures(curator::StagePlan(), lenient),
          "stage ignore_failures must fall back to the pipeline ignore_failures");
}

void check_pipeline_stage_spec() {
    // A JSON stage's "stage_spec" object sets the per-stage retry/restart knobs; a stage without one
    // keeps the Xenna defaults, and a non-object stage_spec is rejected.
    const curator::PipelineOptions defaults =
        curator::read_pipeline_options(curator::decode_json_object("{}"));
    const std::vector<curator::StageSpec> specs = curator::parse_pipeline_description(
        "{\"stages\": [{\"class\": \"TextLengthFilter\", \"config\": {\"min_length\": 1},"
        " \"stage_spec\": {\"num_setup_attempts_python\": 3, \"num_run_attempts_python\": 2,"
        " \"ignore_failures\": true, \"reset_workers_on_failure\": true}},"
        " {\"class\": \"TextLengthFilter\", \"config\": {\"min_length\": 1}}]}").stages;
    const std::vector<curator::StagePlan> plans = curator::plan_stages(specs, 1);
    check(plans.size() == 2, "both stages must be planned");
    check(curator::stage_num_setup_attempts(plans[0], defaults) == 3 &&
              curator::stage_num_run_attempts(plans[0], defaults) == 2 &&
              curator::stage_ignore_failures(plans[0], defaults) &&
              curator::stage_reset_workers_on_failure(plans[0], defaults),
          "stage_spec must set the per-stage retry and restart knobs");
    check(curator::stage_num_setup_attempts(plans[1], defaults) == 1 &&
              !curator::stage_reset_workers_on_failure(plans[1], defaults),
          "a stage without stage_spec must keep the defaults");
    check(throws_invalid_argument([] {
              curator::parse_pipeline_description(
                  "{\"stages\": [{\"class\": \"TextLengthFilter\", \"stage_spec\": []}]}");
          }),
          "stage_spec must be an object");
}

// Documents for the splitter/joiner checks: one document per id, with a multi-segment text, a single
// segment and a text that ends in the separator (which splits into a trailing empty segment).
std::string documents_jsonl() {
    return "{\"id\":1,\"text\":\"alpha\\n\\nbeta\\n\\ngamma\",\"source\":\"a\"}\n"
           "{\"id\":2,\"text\":\"single\",\"source\":\"b\"}\n"
           "{\"id\":3,\"text\":\"x\\n\\n\",\"source\":\"c\"}\n";
}

void check_document_splitter() {
    std::shared_ptr<curator::ProcessingStage> stage =
        curator::build_stage("DocumentSplitter", "{\"separator\": \"\\n\\n\"}");
    check(stage->class_name() == "DocumentSplitter" && !stage->is_barrier(),
          "DocumentSplitter must be a per-row, non-barrier stage");

    // The same split the module function performs on the same batch.
    const curator::DocumentBatch input = parse(documents_jsonl());
    curator::DocumentSplitter direct;
    direct.separator = "\n\n";
    const curator::DocumentBatch direct_out = direct.process(input, input.columns);
    check(direct_out.records.size() == 6, "three, one and two segments must give six rows");
    check(serialise(stage->process_data(parse(documents_jsonl()))) == serialise(direct_out),
          "rebuilt DocumentSplitter must equal a direct DocumentSplitter");

    check(throws_invalid_argument([] { curator::build_stage("DocumentSplitter", "{}"); }),
          "DocumentSplitter needs a separator");
    check(throws_invalid_argument([] {
              curator::build_stage("DocumentSplitter", "{\"separator\": \"\\n\", \"bogus\": 1}");
          }),
          "unknown DocumentSplitter config keys must be rejected");
}

void check_document_joiner() {
    std::shared_ptr<curator::ProcessingStage> joiner = curator::build_stage(
        "DocumentJoiner", "{\"separator\": \"\\n\\n\", \"document_id_field\": \"id\"}");
    check(joiner->class_name() == "DocumentJoiner" && joiner->is_barrier(),
          "DocumentJoiner must declare itself a barrier");

    // Joining the splitter's output must equal the direct DocumentJoiner on the same rows.
    std::shared_ptr<curator::ProcessingStage> splitter =
        curator::build_stage("DocumentSplitter", "{\"separator\": \"\\n\\n\"}");
    const curator::DocumentBatch split_rows = splitter->process_data(parse(documents_jsonl()));
    curator::DocumentJoiner direct;
    direct.separator = "\n\n";
    direct.document_id_field = "id";
    check(serialise(joiner->process_data(split_rows)) ==
              serialise(direct.process(split_rows, split_rows.columns)),
          "rebuilt DocumentJoiner must equal a direct DocumentJoiner");

    // Round trip: split then join restores the original documents.
    check(serialise(joiner->process_data(splitter->process_data(parse(documents_jsonl())))) ==
              serialise(parse(documents_jsonl())),
          "DocumentSplitter followed by DocumentJoiner must restore the documents");

    // max_length path: rows of document 1 (length 2 each, separator length 2) do not fit together
    // under max_length 5, so the accumulator commits them as two rows.
    const std::string sized =
        "{\"id\":1,\"segment_id\":0,\"text\":\"aa\",\"n\":2}\n"
        "{\"id\":1,\"segment_id\":1,\"text\":\"bb\",\"n\":2}\n";
    std::shared_ptr<curator::ProcessingStage> sized_joiner = curator::build_stage(
        "DocumentJoiner",
        "{\"separator\": \"\\n\\n\", \"document_id_field\": \"id\", \"max_length\": 5, \"length_field\": \"n\"}");
    curator::DocumentJoiner sized_direct;
    sized_direct.separator = "\n\n";
    sized_direct.document_id_field = "id";
    sized_direct.has_max_length = true;
    sized_direct.max_length = 5;
    sized_direct.has_length_field = true;
    sized_direct.length_field = "n";
    const curator::DocumentBatch sized_input = parse(sized);
    const curator::DocumentBatch sized_out = sized_direct.process(sized_input, sized_input.columns);
    check(sized_out.records.size() == 2, "max_length must commit the two rows separately");
    check(serialise(sized_joiner->process_data(parse(sized))) == serialise(sized_out),
          "rebuilt DocumentJoiner with max_length must equal a direct DocumentJoiner");

    check(throws_invalid_argument([] { curator::build_stage("DocumentJoiner", "{\"max_length\": 5}"); }),
          "max_length without length_field must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("DocumentJoiner", "{\"length_field\": \"n\"}");
          }),
          "length_field without max_length must be rejected");
    check(throws_invalid_argument([] { curator::build_stage("DocumentJoiner", "{\"bogus\": 1}"); }),
          "unknown DocumentJoiner config keys must be rejected");
}

curator::ModifySpec named_modifier(const std::string& name) {
    curator::ModifySpec spec;
    spec.name = name;
    return spec;
}

// The modify CLI's chain applied through the module functions: the first modifier reads text_field,
// every modifier writes the result field (modify_main).
curator::DocumentBatch run_modify_directly(curator::DocumentBatch batch,
                                           const std::vector<curator::ModifySpec>& specs,
                                           const std::string& text_field,
                                           const std::string& result_field) {
    const std::string target = result_field.empty() ? text_field : result_field;
    std::string input = text_field;
    for (const auto& spec : specs) {
        batch = curator::make_modifier(spec)->modify_batch(std::move(batch), input, target);
        input = target;
    }
    return batch;
}

void check_modify() {
    const std::string input =
        "{\"text\":\"Visit https://example.com now\\n\\n\\\"Quoted\\\" line\",\"id\":1}\n"
        "{\"text\":\"plain text\\nwith newline\",\"id\":2}\n";

    // A chain of three in-place modifiers.
    std::shared_ptr<curator::ProcessingStage> chain = curator::build_stage(
        "Modify",
        "{\"modifiers\": [{\"name\": \"url-remover\"}, {\"name\": \"quotation-remover\"},"
        " {\"name\": \"newline-normalizer\"}]}");
    check(chain->class_name() == "Modify" && !chain->is_barrier(), "Modify must be a per-row stage");
    check(serialise(chain->process_data(parse(input))) ==
              serialise(run_modify_directly(parse(input),
                                            {named_modifier("url-remover"),
                                             named_modifier("quotation-remover"),
                                             named_modifier("newline-normalizer")},
                                            "text", "")),
          "a Modify chain must equal the modify CLI's chain on the same records");

    // result_field writes the modified text to a new column and leaves the input text alone.
    std::shared_ptr<curator::ProcessingStage> to_field = curator::build_stage(
        "Modify", "{\"modifiers\": [{\"name\": \"url-remover\"}], \"result_field\": \"clean\"}");
    const std::string to_field_out = serialise(to_field->process_data(parse(input)));
    check(to_field_out == serialise(run_modify_directly(parse(input), {named_modifier("url-remover")},
                                                        "text", "clean")),
          "result_field must equal the CLI's --result-field output");
    check(to_field_out.find("\"clean\"") != std::string::npos, "result_field must add the column");

    // result_field equal to text_field means in place, as in modify_main.
    std::shared_ptr<curator::ProcessingStage> same_field = curator::build_stage(
        "Modify", "{\"modifiers\": [{\"name\": \"url-remover\"}], \"text_field\": \"text\","
                  " \"result_field\": \"text\"}");
    check(serialise(same_field->process_data(parse(input))) ==
              serialise(run_modify_directly(parse(input), {named_modifier("url-remover")}, "text", "")),
          "result_field equal to text_field must update in place");

    // Slicer options carry through: left by text, right by index, exclusive right, no strip.
    std::shared_ptr<curator::ProcessingStage> slicer = curator::build_stage(
        "Modify", "{\"modifiers\": [{\"name\": \"slicer\", \"left_text\": \"Visit\", \"right_index\": 12,"
                  " \"include_right\": false, \"strip\": false}]}");
    curator::ModifySpec slice_spec;
    slice_spec.name = "slicer";
    slice_spec.left_text = true;
    slice_spec.left_string = "Visit";
    slice_spec.right_index = true;
    slice_spec.right_value = 12;
    slice_spec.include_right = false;
    slice_spec.strip = false;
    slice_spec.slicer_option = true;
    check(serialise(slicer->process_data(parse(input))) ==
              serialise(run_modify_directly(parse(input), {slice_spec}, "text", "")),
          "slicer options must equal the CLI's slicer");

    std::shared_ptr<curator::ProcessingStage> labelled = curator::build_stage(
        "Modify", "{\"modifiers\": [{\"name\": \"fasttext-label\", \"label\": \"__label__en\"}]}");
    curator::ModifySpec label_spec;
    label_spec.name = "fasttext-label";
    label_spec.label = "__label__en";
    label_spec.label_set = true;
    check(serialise(labelled->process_data(parse(input))) ==
              serialise(run_modify_directly(parse(input), {label_spec}, "text", "")),
          "fasttext-label must equal the CLI's fasttext-label");

    check(throws_invalid_argument([] { curator::build_stage("Modify", "{}"); }),
          "Modify needs a modifiers list");
    check(throws_invalid_argument([] { curator::build_stage("Modify", "{\"modifiers\": []}"); }),
          "an empty modifiers list must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [\"url-remover\"]}");
          }),
          "modifier entries must be objects");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"nope\"}]}");
          }),
          "an unknown modifier name must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"url-remover\", \"strip\": true}]}");
          }),
          "slicer options on a non-slicer modifier must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"url-remover\", \"pattern\": [\"a\"]}]}");
          }),
          "pattern on a non-line-remover modifier must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"fasttext-label\"}]}");
          }),
          "fasttext-label must require a label");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"url-remover\", \"bogus\": 1}]}");
          }),
          "unknown modifier keys must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"url-remover\"}], \"bogus\": 1}");
          }),
          "unknown Modify config keys must be rejected");
    check(throws_invalid_argument([] {
              curator::build_stage("Modify", "{\"modifiers\": [{\"name\": \"url-remover\"}], \"text_field\": \"\"}");
          }),
          "an empty text_field must be rejected");
}

}  // namespace

int main() {
    try {
        check_registered_names();
        check_document_splitter();
        check_document_joiner();
        check_modify();
        check_unknown_stage();
        check_score_filter_matches_direct_construction();
        check_score_filter_preset();
        check_score_filter_chain_fields();
        check_score_filter_sizing();
        check_text_length_filter();
        check_exact_dedup();
        check_stage_runtime_env();
        check_pipeline_options();
        check_pipeline_stage_spec();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
