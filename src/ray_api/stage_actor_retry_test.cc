// Minimal in-process check for StageActor's setup/run retry and restart-signal behaviour
// (ray_worker.cc). Init()/ProcessBatch()/Setup() are plain C++ methods with no Ray dependency of
// their own (only the FactoryCreate/RAY_REMOTE wiring needs a live actor), so this calls them
// directly against a deliberately-flaky stage, without starting Ray at all.

#include "stage_actor.h"

#include "curator/stages/base.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/tasks/document.h"

#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

namespace {

// Test double: setup()/process_data() fail a configured number of calls, then succeed.
class FlakyStage : public curator::ProcessingStage {
public:
    explicit FlakyStage(const std::string& config_json) : ProcessingStage("flaky") {
        const curator::DocumentBatch::Record config = curator::decode_json_object(config_json);
        fail_setup_times_ = config_long(config, "fail_setup_times");
        fail_run_times_ = config_long(config, "fail_run_times");
    }

    std::string class_name() const override { return "FlakyStage"; }

    void setup(const std::string&) override {
        ++setup_calls_;
        if (setup_calls_ <= fail_setup_times_) {
            throw std::runtime_error("setup boom " + std::to_string(setup_calls_));
        }
    }

    curator::DocumentBatch process_data(curator::DocumentBatch batch) override {
        ++run_calls_;
        if (run_calls_ <= fail_run_times_) {
            throw std::runtime_error("run boom " + std::to_string(run_calls_));
        }
        return batch;
    }

private:
    static long long config_long(const curator::DocumentBatch::Record& config, const char* key) {
        const auto it = config.find(key);
        return it == config.end() ? 0 : curator::detail::fragment_to_int(it->second);
    }

    long long fail_setup_times_ = 0;
    long long fail_run_times_ = 0;
    long long setup_calls_ = 0;
    long long run_calls_ = 0;
};

void register_flaky_stage() {
    curator::register_stage("FlakyStage", [](const std::string& config_json) {
        return std::make_shared<FlakyStage>(config_json);
    });
}

void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("FAILED: " + message);
    }
}

bool starts_with(const std::string& text, const std::string& prefix) {
    return text.compare(0, prefix.size(), prefix) == 0;
}

bool contains(const std::string& haystack, const std::string& needle) {
    return haystack.find(needle) != std::string::npos;
}

std::string retry_config(long long setup_attempts, long long run_attempts, bool ignore_failures,
                         bool reset_workers) {
    return std::string("{\"num_setup_attempts\":") + std::to_string(setup_attempts) +
           ",\"num_run_attempts\":" + std::to_string(run_attempts) + ",\"ignore_failures\":" +
           (ignore_failures ? "true" : "false") + ",\"reset_workers_on_failure\":" +
           (reset_workers ? "true" : "false") + "}";
}

const char kBatch[] = "{\"text\":\"a\"}\n";

// setup() fails once; num_setup_attempts=2 must retry and let the 2nd call through.
void test_setup_retry_succeeds_within_budget() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{\"fail_setup_times\":1}", retry_config(2, 1, false, false)));
    const std::string init_error = actor->Init();
    check(init_error.empty(),
          "setup must succeed once attempts allow enough retries, got: " + init_error);
}

// setup() always fails; num_setup_attempts=2 must give up after exactly 2 calls.
void test_setup_retry_exhausted_fails() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{\"fail_setup_times\":1000}", retry_config(2, 1, false, false)));
    const std::string init_error = actor->Init();
    check(!init_error.empty() && contains(init_error, "setup boom 2"),
          "setup must fail after exactly num_setup_attempts calls, got: " + init_error);
}

// process_data() fails once; num_run_attempts=2 must retry and return the 2nd call's output.
void test_run_retry_succeeds_within_budget() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{\"fail_run_times\":1}", retry_config(1, 2, false, false)));
    const std::string result = actor->ProcessBatch(kBatch);
    check(starts_with(result, "OK\n"),
          "process_data must succeed within its retry budget, got: " + result);
}

// process_data() always fails, ignore_failures=false: must be a plain ERR (no restart signal).
void test_run_retry_exhausted_without_ignore_failures() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{\"fail_run_times\":1000}", retry_config(1, 2, false, false)));
    const std::string result = actor->ProcessBatch(kBatch);
    check(starts_with(result, "ERR\n") && contains(result, "run boom 2"),
          "exhausted retries without ignore_failures must return plain ERR, got: " + result);
}

// process_data() always fails, ignore_failures + reset_workers_on_failure: must be ERRRESTART.
void test_run_retry_exhausted_with_restart() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{\"fail_run_times\":1000}", retry_config(1, 2, true, true)));
    const std::string result = actor->ProcessBatch(kBatch);
    check(starts_with(result, "ERRRESTART\n") && contains(result, "run boom 2"),
          "ignore_failures+reset_workers_on_failure must signal ERRRESTART, got: " + result);
}

// process_data() always fails, ignore_failures but no reset_workers_on_failure: stays plain ERR.
void test_run_retry_exhausted_ignore_failures_no_restart() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{\"fail_run_times\":1000}", retry_config(1, 2, true, false)));
    const std::string result = actor->ProcessBatch(kBatch);
    check(starts_with(result, "ERR\n") && !starts_with(result, "ERRRESTART\n"),
          "ignore_failures without reset_workers_on_failure must stay a plain ERR, got: " + result);
}

// A call with N > 1 upstream tasks processes each task separately (upstream's default
// process_batch maps process() over the input tasks) and returns the per-task outputs framed.
void test_multi_input_returns_one_output_per_task() {
    std::unique_ptr<StageActor> actor(StageActor::FactoryCreate(
        "FlakyStage", "{}", retry_config(1, 1, false, false)));
    const std::string result = actor->ProcessBatch2(
        "OK\n{\"text\":\"a\"}\n", "OK\n{\"text\":\"b\"}\n");
    check(starts_with(result, "OKM\n2\n"),
          "two inputs must produce two framed outputs, got: " + result);
    check(contains(result, "{\"text\":\"a\"}") && contains(result, "{\"text\":\"b\"}"),
          "each input task keeps its own output, got: " + result);
}

}  // namespace

int main() {
    register_flaky_stage();
    try {
        test_setup_retry_succeeds_within_budget();
        test_setup_retry_exhausted_fails();
        test_run_retry_succeeds_within_budget();
        test_run_retry_exhausted_without_ignore_failures();
        test_run_retry_exhausted_with_restart();
        test_run_retry_exhausted_ignore_failures_no_restart();
        test_multi_input_returns_one_output_per_task();
    } catch (const std::exception& error) {
        std::cerr << error.what() << "\n";
        return 1;
    }
    std::cout << "all stage actor retry checks passed\n";
    return 0;
}
