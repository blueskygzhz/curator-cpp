// Tests for the checkpoint metadata (port of nemo_curator.utils.atomic_io / retry_manifest /
// backends.failed_task_markers / backends.slurm_array checkpoint I/O / resumability state).

#include "curator/utils/atomic_io.h"
#include "curator/backends/pipeline_spec.h"
#include "curator/backends/resumable_run.h"
#include "curator/utils/checkpoint.h"
#include "curator/utils/json_value.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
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

template <typename Exception>
bool throws_as(const std::function<void()>& body, const std::string& needle) {
    try {
        body();
    } catch (const Exception& error) {
        return std::string(error.what()).find(needle) != std::string::npos;
    }
    return false;
}

std::string temp_root() {
    char tmpl[] = "/tmp/curator_checkpoint_test_XXXXXX";
    char* dir = mkdtemp(tmpl);
    if (dir == nullptr) {
        throw std::runtime_error("cannot create temp dir");
    }
    return dir;
}

void remove_tree(const std::string& path) {
    std::string command = "rm -rf '" + path + "'";
    if (std::system(command.c_str()) != 0) {
        // best effort cleanup
    }
}

std::string read_file(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

void write_file(const std::string& path, const std::string& text) {
    curator::make_directories(path.substr(0, path.find_last_of('/')));
    std::ofstream out(path.c_str(), std::ios::binary);
    out << text;
}

void set_env(const char* name, const char* value) {
    if (value == nullptr) {
        unsetenv(name);
    } else {
        setenv(name, value, 1);
    }
}

void check_atomic_io(const std::string& root) {
    const std::string path = root + "/a/b.json";
    curator::write_json_atomically(path, "{\"x\":1}");
    check(read_file(path) == "{\"x\":1}\n", "atomic write must append a newline");
    check(!curator::write_json_atomically_if_absent(path, "{\"x\":2}"), "if_absent must not replace");
    check(read_file(path) == "{\"x\":1}\n", "if_absent preserved existing content");
    const std::string fresh = root + "/fresh.json";
    check(curator::write_json_atomically_if_absent(fresh, "{}"), "if_absent creates a new file");
    check(read_file(fresh) == "{}\n", "if_absent content");
}

void check_completion_manifest(const std::string& root) {
    curator::CompletionManifest manifest(root + "/ck", "slurm_array", "{\"minimum_shard_index\":0,\"shard_index\":7,\"total_shards\":11}",
                                         "", ".slurm_array_completion");
    const std::string file = manifest.mark_completed();
    check(file.find("/ck/.nemo_curator_metadata/.slurm_array_completion/") != std::string::npos,
          "manifest directory layout");
    const std::string text = read_file(file);
    check(text == "{\"minimum_shard_index\":0,\"shard_index\":7,\"status\":\"completed\",\"total_shards\":11}\n",
          "manifest bytes must match upstream: " + text);

    // Nested identity + flattened metadata + extra; status is always overwritten last.
    curator::CompletionManifest nested(root + "/ck", "example", "{\"partition_id\":3,\"status\":\"identity-value\"}",
                                       "{\"attempt\":2}", "", true, false, true);
    const std::string nested_file = nested.mark_completed("{\"worker\":\"node-1\"}");
    const std::string nested_text = read_file(nested_file);
    check(nested_text ==
              "{\"attempt\":2,\"identity\":{\"partition_id\":3,\"status\":\"identity-value\"},"
              "\"status\":\"completed\",\"worker\":\"node-1\"}\n",
          "nested manifest: " + nested_text);

    curator::CompletionManifest disabled(root + "/disabled", "example", "{\"partition_id\":3}", "", "", false);
    check(disabled.mark_completed().empty(), "disabled manifest is a no-op");
    struct stat info;
    check(stat((root + "/disabled/.nemo_curator_metadata").c_str(), &info) != 0,
          "disabled manifest creates nothing");

    const auto records = curator::read_completion_manifests(root + "/ck", "example");
    check(records.size() == 1, "one example record");
    check(records[0].payload_json.find("\"partition_id\":3") != std::string::npos, "record payload");

    check(curator::read_completion_manifests(root + "/none", "missing").empty(),
          "missing directory yields no records");

    write_file(root + "/bad/.nemo_curator_metadata/.example_completion/completed_example_bad.json", "not json");
    check(throws_as<std::invalid_argument>(
              [&] { curator::read_completion_manifests(root + "/bad", "example"); }, "Failed to read completion manifest"),
          "malformed manifest rejected");
    write_file(root + "/bad/.nemo_curator_metadata/.example_completion/completed_example_bad.json", "{\"status\":\"failed\"}");
    check(throws_as<std::invalid_argument>(
              [&] { curator::read_completion_manifests(root + "/bad", "example"); }, "must have status 'completed'"),
          "non-completed status rejected");
    write_file(root + "/bad/.nemo_curator_metadata/.example_completion/completed_example_bad.json", "{\"partition_id\":3}");
    check(throws_as<std::invalid_argument>(
              [&] { curator::read_completion_manifests(root + "/bad", "example"); }, "must contain a string status"),
          "missing status rejected");
}

void check_failed_task_markers(const std::string& root) {
    set_env(curator::kFailedTasksDirEnvVar, nullptr);
    const std::string dir = curator::configure_failed_task_manifest_dir(root + "/ck");
    const std::string suffix = "/ck/.nemo_curator_metadata/.failed_tasks/local_attempt_";
    check(dir.size() > suffix.size() &&
              dir.compare(dir.size() - suffix.size() - 32, suffix.size(), suffix) == 0 &&
              dir.compare(0, root.size(), root) == 0,
          "local attempt directory: " + dir);
    check(std::string(std::getenv(curator::kFailedTasksDirEnvVar)) == dir, "env var set");
    check(!curator::failed_task_manifest_exists(), "no marker before recording");
    curator::record_failed_tasks();
    check(curator::failed_task_manifest_exists(), "marker exists after recording");
    check(curator::failed_task_manifest_exists(dir), "explicit dir exists");

    // Explicit override is preserved.
    set_env(curator::kFailedTasksDirEnvVar, (root + "/custom").c_str());
    const std::string override_dir = curator::configure_failed_task_manifest_dir(root + "/ck2");
    check(override_dir == root + "/custom", "explicit override preserved");

    // Slurm attempt identity.
    set_env(curator::kFailedTasksDirEnvVar, nullptr);
    set_env("SLURM_JOB_ID", "123");
    set_env("SLURM_ARRAY_TASK_ID", "7");
    set_env("SLURM_RESTART_COUNT", "2");
    const std::string slurm_dir = curator::configure_slurm_array_failed_task_manifest_dir(root + "/ck3", 9);
    check(slurm_dir == root + "/ck3/.nemo_curator_metadata/.failed_tasks/slurm_job_123/array_task_7/restart_2/shard_9",
          "slurm attempt directory: " + slurm_dir);
    set_env("SLURM_JOB_ID", nullptr);
    set_env("SLURM_ARRAY_TASK_ID", nullptr);
    set_env("SLURM_RESTART_COUNT", nullptr);

    // No configured attempt: record is a no-op.
    set_env(curator::kFailedTasksDirEnvVar, nullptr);
    curator::record_failed_tasks();
    check(!curator::failed_task_manifest_exists(), "unconfigured record is a no-op");
}

void check_resumability_state(const std::string& root) {
    using curator::ResumabilityDelta;
    {
        curator::ResumabilityState state(root + "/ck", "w1");
        state.apply_deltas({{"h0", "0", 1}, {"h1", "1", 1}});
        check(state.completed_sources().empty(), "source emit does not complete");
        state.apply_deltas({{"h_sink", "0", -1}});
        check(state.completed_sources().count("0") == 1 && state.completed_sources().count("1") == 0,
              "zero counter completes the source");
        const auto flags = state.are_completed({"0", "1", "unknown"});
        check(flags.size() == 3 && flags[0] && !flags[1] && !flags[2], "are_completed parallel flags");
    }
    // Reopen: survives on disk.
    {
        curator::ResumabilityState state(root + "/ck", "w2");
        const auto flags = state.are_completed({"0", "1"});
        check(flags[0] && !flags[1], "completed sources survive reopen across writers");
    }
    // Counter math.
    {
        curator::ResumabilityState state(root + "/ck_math", "w1");
        state.apply_deltas({{"h0", "0", 1}, {"h_passthrough", "0", 0}});
        check(state.completed_sources().empty(), "zero delta leaves pending");
        state.apply_deltas({{"h_fanout", "0", 2}});
        check(!state.are_completed({"0"})[0], "fanout grows counter");
        state.apply_deltas({{"h_leaf", "0", -3}});
        check(state.are_completed({"0"})[0], "counter reaching zero completes");
    }
    // Dedup and rewrite.
    {
        curator::ResumabilityState state(root + "/ck_dedup", "w1");
        state.apply_deltas({{"h0", "0", 1}});
        state.apply_deltas({{"h_t", "0", 0}});
        state.apply_deltas({{"h_t", "0", 0}});
        check(!state.are_completed({"0"})[0], "same delta is idempotent");
        state.apply_deltas({{"h_t2", "1", 1}});
        state.apply_deltas({{"h_t2", "1", 0}});
        check(state.are_completed({"1"})[0], "rewrite 1->0 applies -old+new and completes");
        state.apply_deltas({{"h_t2", "1", 0}});
        check(state.are_completed({"1"})[0], "same delta after completion is idempotent");
    }
    // Anomaly: a new task after the source completed un-completes it (and it persists).
    {
        curator::ResumabilityState state(root + "/ck_anomaly", "w1");
        state.apply_deltas({{"h0", "0", 1}, {"h_t", "0", -1}});
        check(state.are_completed({"0"})[0], "completed before anomaly");
        state.apply_deltas({{"h_late", "0", -1}});
        check(!state.are_completed({"0"})[0], "anomaly un-completes source");
        state.close();
        state.close();  // idempotent
    }
    {
        curator::ResumabilityState state(root + "/ck_anomaly", "w2");
        check(!state.are_completed({"0"})[0], "un-complete persisted");
    }
}

void check_slurm_manifest(const std::string& root) {
    const std::string ck = root + "/slurm";
    std::unique_ptr<curator::CompletionManifest> manifest(
        curator::build_slurm_array_completion_manifest(ck, 1, 4, 1));
    check(manifest != nullptr, "manifest built");
    const std::string file = manifest->mark_completed();
    check(file.find("/.nemo_curator_metadata/.slurm_array_completion/") != std::string::npos, "slurm dir");
    check(read_file(file) ==
              "{\"minimum_shard_index\":1,\"shard_index\":1,\"status\":\"completed\",\"total_shards\":4}\n",
          "slurm manifest payload: " + read_file(file));
    const std::string run_config = read_file(ck + "/.nemo_curator_metadata/.slurm_array_completion/run.json");
    check(run_config == "{\"minimum_shard_index\":1,\"total_shards\":4}\n", "run.json: " + run_config);

    std::vector<long long> missing;
    long long total = 0, minimum = 0;
    check(curator::find_slurm_array_retries(ck, &missing, &total, &minimum), "retries plan exists");
    check(missing == std::vector<long long>({2, 3, 4}) && total == 4 && minimum == 1, "missing shards");
    check(!curator::find_slurm_array_retries(root + "/none", &missing, &total, &minimum),
          "no run.json yields none");
    check(throws_as<std::invalid_argument>([&] {
              std::unique_ptr<curator::CompletionManifest> other(
                  curator::build_slurm_array_completion_manifest(ck, 2, 20, 0));
          }, "use a separate checkpoint path"),
          "mismatched run config rejected");
    check(throws_as<std::invalid_argument>(
              [&] { curator::build_slurm_array_completion_manifest(ck, -1, 10, 0); }, "must be non-negative"),
          "negative shard rejected");
    check(throws_as<std::invalid_argument>(
              [&] { curator::build_slurm_array_completion_manifest(ck, 1, 0, 0); }, "total_shards must be greater than 0"),
          "zero total shards rejected");
    std::unique_ptr<curator::CompletionManifest> disabled(
        curator::build_slurm_array_completion_manifest("", 1, 4, 1));
    check(disabled == nullptr, "no checkpoint path disables manifest");
}

void check_json_value() {
    using curator::JsonValue;
    std::map<std::string, JsonValue> object;
    object["b"] = JsonValue::integer(2);
    object["a"] = JsonValue::array({JsonValue::string("x"), JsonValue::boolean(true)});
    check(curator::dump_json_value(JsonValue::object(object)) == "{\"a\":[\"x\",true],\"b\":2}",
          "sorted compact JSON dump");
    const JsonValue parsed = curator::parse_json_value("{\"a\":[\"x\",true],\"b\":2}");
    check(parsed == JsonValue::object(object), "JSON round trip");
    check(curator::dump_json_value(curator::parse_json_value("\"\\u4e2d\\ud83d\\ude42\"")) == "\"\\u4e2d\\ud83d\\ude42\"",
          "ensure_ascii escapes like Python json.dumps");
}

void check_exact_dedup_not_resumable(const std::string& root) {
    const std::vector<curator::StageSpec> specs{{"dedup", "ExactDuplicates", "{}", ""}};
    const std::vector<curator::StagePlan> plans = curator::plan_stages(specs, 1);
    check(plans.size() == 1 && !plans[0].is_resumable, "ExactDuplicates must not be resumable");
    check(throws_as<std::invalid_argument>(
              [&] { curator::run_resumable_pipeline(plans, root + "/dedup", "w1", {"a"},
                                                    [](const std::vector<std::size_t>&, const curator::SourceDone&) {},
                                                    [](std::size_t, const std::vector<std::string>&) {}); },
              "not marked resumable"),
          "checkpoint run refuses ExactDuplicates");
    // A plain filter stays resumable.
    const std::vector<curator::StagePlan> filter = curator::plan_stages(
        {{"len", "TextLengthFilter", "{\"min_length\":1}", ""}}, 1);
    check(filter.size() == 1 && filter[0].is_resumable, "TextLengthFilter stays resumable");
}

void check_resumable_run(const std::string& root) {
    curator::StagePlan stage;
    stage.name = "filter";
    stage.class_name = "TextLengthFilter";
    stage.is_resumable = true;
    const std::vector<curator::StagePlan> plans{stage};
    const std::string ck = root + "/run";
    const std::vector<std::string> ids{"a", "b", "c"};

    // Every source id used below; the write callback records the id of the source it was given.
    const std::vector<std::string> all_ids{"a", "b", "c", "d"};
    std::vector<std::string> written;
    const curator::WriteSourceOutput write = [&](std::size_t index, const std::vector<std::string>&) {
        written.push_back(all_ids.at(index));
    };

    // Run 1: a and b finish and are reported; the run then crashes before c. a and b must stay complete.
    bool threw = false;
    try {
        curator::run_resumable_pipeline(
            plans, ck, "w1", ids,
            [](const std::vector<std::size_t>& kept, const curator::SourceDone& done) {
                done(kept[0], {"{\"a\":1}"}, true);
                done(kept[1], {"{\"b\":1}"}, true);
                throw std::runtime_error("crash before c");
            },
            write);
    } catch (const std::runtime_error&) {
        threw = true;
    }
    check(threw, "crash propagates");
    check(written == std::vector<std::string>({"a", "b"}), "a and b were written before the crash");
    {
        curator::ResumabilityState state(ck, "reader");
        const auto flags = state.are_completed(ids);
        check(flags[0] && flags[1] && !flags[2], "finished sources survive a crash, unfinished ones do not");
    }

    // Run 2: only c is kept; it succeeds.
    written.clear();
    const auto run2 = curator::run_resumable_pipeline(
        plans, ck, "w2", ids,
        [](const std::vector<std::size_t>& kept, const curator::SourceDone& done) {
            for (const std::size_t index : kept) {
                done(index, {"{}"}, true);
            }
        },
        write);
    check(run2.skipped_indices == std::vector<std::size_t>({0, 1}) && run2.ran_indices == std::vector<std::size_t>({2}),
          "only the unfinished source runs");
    check(written == std::vector<std::string>({"c"}), "only the new source is written");

    // Run 3: nothing is left.
    check(throws_as<std::invalid_argument>([&] {
              curator::run_resumable_pipeline(plans, ck, "w2", ids,
                                              [](const std::vector<std::size_t>&, const curator::SourceDone&) {},
                                              write);
          }, "No tasks to process"),
          "fully completed pipeline reruns nothing");

    // A failed source (ok = false) stays pending; the next run runs it again.
    const std::vector<std::string> ids2{"a", "b", "c", "d"};
    const auto failed = curator::run_resumable_pipeline(
        plans, ck, "w3", ids2,
        [](const std::vector<std::size_t>& kept, const curator::SourceDone& done) {
            for (const std::size_t index : kept) {
                done(index, {}, index != 3);
            }
        },
        write);
    check(failed.failed_indices == std::vector<std::size_t>({3}), "a source reported not ok is a failed source");
    const auto retry = curator::run_resumable_pipeline(
        plans, ck, "w3", ids2,
        [](const std::vector<std::size_t>& kept, const curator::SourceDone& done) {
            for (const std::size_t index : kept) {
                done(index, {"{}"}, true);
            }
        },
        write);
    check(retry.ran_indices == std::vector<std::size_t>({3}), "only the failed source runs again");

    // A write failure keeps the source pending: the source is completed only after its output is written.
    const std::vector<std::string> ids3{"x"};
    bool write_failed = false;
    try {
        curator::run_resumable_pipeline(
            plans, ck + "_w", "w4", ids3,
            [](const std::vector<std::size_t>& kept, const curator::SourceDone& done) {
                done(kept[0], {"{}"}, true);
            },
            [](std::size_t, const std::vector<std::string>&) { throw std::runtime_error("disk full"); });
    } catch (const std::runtime_error&) {
        write_failed = true;
    }
    check(write_failed, "write failure propagates");
    {
        curator::ResumabilityState state(ck + "_w", "reader");
        check(!state.are_completed(ids3)[0], "a source whose output failed to write is not complete");
    }

    // Non-resumable and barrier stages are refused.
    std::vector<curator::StagePlan> non_resumable{stage};
    non_resumable[0].is_resumable = false;
    check(throws_as<std::invalid_argument>([&] {
              curator::run_resumable_pipeline(non_resumable, ck, "w1", ids,
                                              [](const std::vector<std::size_t>&, const curator::SourceDone&) {},
                                              write);
          }, "not marked resumable"),
          "non-resumable stage refused");
    std::vector<curator::StagePlan> barrier{stage};
    barrier[0].barrier = true;
    check(throws_as<std::invalid_argument>([&] { curator::validate_resumable(barrier); }, "not marked resumable"),
          "barrier stage refused");
}

}  // namespace

int main() {
    const std::string root = temp_root();
    try {
        check_json_value();
        check_atomic_io(root);
        check_completion_manifest(root);
        check_failed_task_markers(root);
        check_resumability_state(root);
        check_slurm_manifest(root);
        check_resumable_run(root);
        check_exact_dedup_not_resumable(root);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        remove_tree(root);
        return 1;
    }
    remove_tree(root);
    return 0;
}
