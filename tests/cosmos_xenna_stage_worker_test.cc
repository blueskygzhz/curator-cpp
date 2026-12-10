// Deterministic tests for the C++ port of StageWorker (include/curator/third_party/cosmos_xenna/ray_utils/
// stage_worker.h). The upstream reference is cosmos-xenna v0.2.0 ray_utils/stage_worker.py, and retry.py for
// do_with_retries. Each check has a comment with the upstream lines it reproduces.
//
// Determinism:
//   * The object source and the stage are fakes. Their behaviour (failure counts, the failing task set, the
//     None return, the gate) is set by the test before the work starts.
//   * Retry sleeps are injected. The test records them and never waits, so the expected sleep sequence
//     (2, 4, 8, 16, ... seconds) is checked exactly.
//   * The clock is an atomic counter. Each read returns a larger value than the last, so the timing chain
//     can be checked exactly.
//   * Tests never wait for a sleep or a time. They wait on the state they need: the stage has entered a
//     call (condition variable), or a queue has reached a size (queue_sizes). Results and counters are checked
//     only where they do not depend on the interleaving of the threads.

#include "curator/third_party/cosmos_xenna/ray_utils/stage_worker.h"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using curator::cosmos_xenna::pipelines::private_::WorkerMetadata;
using curator::cosmos_xenna::ray_utils::ObjectHandle;
using curator::cosmos_xenna::ray_utils::ObjectSource;
using curator::cosmos_xenna::ray_utils::ProcessDataResult;
using curator::cosmos_xenna::ray_utils::ProcessOutput;
using curator::cosmos_xenna::ray_utils::Record;
using curator::cosmos_xenna::ray_utils::StageInterface;
using curator::cosmos_xenna::ray_utils::StageParams;
using curator::cosmos_xenna::ray_utils::StageWorker;
using curator::cosmos_xenna::ray_utils::StageWorkerOptions;
using curator::cosmos_xenna::ray_utils::TaskId;

int g_checks = 0;

void check(bool condition, const std::string& what) {
    ++g_checks;
    if (!condition) {
        throw std::runtime_error("check failed: " + what);
    }
}

bool contains(const std::string& text, const std::string& needle) {
    return text.find(needle) != std::string::npos;
}

// Returns the what() of the exception f throws, or an empty string when f returns normally.
template <typename F>
std::string error_of(F f) {
    try {
        f();
    } catch (const std::exception& e) {
        return e.what();
    } catch (...) {
        return "non-std exception";
    }
    return "";
}

// Records the sleeps requested by do_with_retries. The test never sleeps.
class SleepLog {
public:
    void record(double seconds) {
        std::lock_guard<std::mutex> lock(mu_);
        sleeps_.push_back(seconds);
    }
    std::vector<double> sleeps() const {
        std::lock_guard<std::mutex> lock(mu_);
        return sleeps_;
    }

private:
    mutable std::mutex mu_;
    std::vector<double> sleeps_;
};

// Fake object store. Ref h is fetched as "bytes:<h>", so its size is 6 + digits(h). A deserialized record is
// "record(<bytes>)".
class FakeObjectSource : public ObjectSource {
public:
    std::string fetch(ObjectHandle handle) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (fail_fetch_.count(handle) != 0) {
            throw std::runtime_error("injected fetch failure for " + std::to_string(handle));
        }
        return "bytes:" + std::to_string(handle);
    }

    Record deserialize(const std::string& bytes) override {
        std::lock_guard<std::mutex> lock(mu_);
        return "record(" + bytes + ")";
    }

    void fail_fetch(ObjectHandle handle) {
        std::lock_guard<std::mutex> lock(mu_);
        fail_fetch_.insert(handle);
    }

private:
    std::mutex mu_;
    std::set<ObjectHandle> fail_fetch_;
};

// Joins the records of one call with '|', which is the key of the per-call bookkeeping below.
std::string key_of(const std::vector<Record>& data) {
    std::string key;
    for (std::size_t i = 0; i < data.size(); ++i) {
        if (i != 0) {
            key += "|";
        }
        key += data[i];
    }
    return key;
}

// Fake stage. Every behaviour is set by the test. Each call is logged, and the thread that runs it is recorded.
class FakeStage : public StageInterface {
public:
    // times < 0 fails every attempt. times > 0 fails that many attempts, then succeeds.
    void fail_setup(int times) {
        std::lock_guard<std::mutex> lock(mu_);
        setup_failures_left_ = times;
    }
    void fail_node_setup(int times) {
        std::lock_guard<std::mutex> lock(mu_);
        node_setup_failures_left_ = times;
    }
    // times < 0 fails every attempt.
    void fail_process(const std::string& key, int times) {
        std::lock_guard<std::mutex> lock(mu_);
        process_failures_[key] = times;
    }
    void return_none_for(const std::string& key) {
        std::lock_guard<std::mutex> lock(mu_);
        none_for_.insert(key);
    }
    // While closed, the process call whose key is `key` blocks inside the stage.
    void close_gate(const std::string& key) {
        std::lock_guard<std::mutex> lock(mu_);
        gate_key_ = key;
        gate_closed_ = true;
    }
    void open_gate() {
        std::lock_guard<std::mutex> lock(mu_);
        gate_closed_ = false;
        cv_.notify_all();
    }
    // Returns once a process call for the gated key has started and is blocked in the stage.
    void wait_gate_entered() {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this] { return gate_entered_; });
    }

    int setup_calls() const {
        std::lock_guard<std::mutex> lock(mu_);
        return setup_calls_;
    }
    int node_setup_calls() const {
        std::lock_guard<std::mutex> lock(mu_);
        return node_setup_calls_;
    }
    // Number of process_data calls (attempts) that received this key.
    int attempts(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mu_);
        int n = 0;
        for (const std::string& call : calls_) {
            if (call == key) {
                ++n;
            }
        }
        return n;
    }
    std::vector<std::string> calls() const {
        std::lock_guard<std::mutex> lock(mu_);
        return calls_;
    }
    std::set<std::thread::id> setup_threads() const {
        std::lock_guard<std::mutex> lock(mu_);
        return setup_threads_;
    }
    std::set<std::thread::id> process_threads() const {
        std::lock_guard<std::mutex> lock(mu_);
        return process_threads_;
    }

    void setup_on_node(const WorkerMetadata&) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++node_setup_calls_;
        if (node_setup_failures_left_ != 0) {
            if (node_setup_failures_left_ > 0) {
                --node_setup_failures_left_;
            }
            throw std::runtime_error("injected node setup failure");
        }
    }

    void setup(const WorkerMetadata&) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++setup_calls_;
        setup_threads_.insert(std::this_thread::get_id());
        if (setup_failures_left_ != 0) {
            if (setup_failures_left_ > 0) {
                --setup_failures_left_;
            }
            throw std::runtime_error("injected setup failure");
        }
    }

    ProcessOutput process_data(const std::vector<Record>& data) override {
        const std::string key = key_of(data);
        std::unique_lock<std::mutex> lock(mu_);
        process_threads_.insert(std::this_thread::get_id());
        calls_.push_back(key);
        if (gate_closed_ && key == gate_key_) {
            gate_entered_ = true;
            cv_.notify_all();
            cv_.wait(lock, [this] { return !gate_closed_; });
        }
        auto it = process_failures_.find(key);
        if (it != process_failures_.end() && it->second != 0) {
            if (it->second > 0) {
                --it->second;
            }
            throw std::runtime_error("injected process failure for " + key);
        }
        if (none_for_.count(key) != 0) {
            return ProcessOutput::none();
        }
        std::vector<Record> out;
        for (const Record& r : data) {
            out.push_back("processed(" + r + ")");
        }
        return ProcessOutput::of(out);
    }

private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    int setup_failures_left_ = 0;
    int node_setup_failures_left_ = 0;
    int setup_calls_ = 0;
    int node_setup_calls_ = 0;
    std::map<std::string, int> process_failures_;
    std::set<std::string> none_for_;
    std::string gate_key_;
    bool gate_closed_ = false;
    bool gate_entered_ = false;
    std::vector<std::string> calls_;
    std::set<std::thread::id> setup_threads_;
    std::set<std::thread::id> process_threads_;
};

// Holds a worker and its fakes. The worker is declared last, so it is destroyed first and joins its threads
// while the fakes are still alive.
struct Rig {
    std::shared_ptr<FakeStage> stage = std::make_shared<FakeStage>();
    std::shared_ptr<FakeObjectSource> source = std::make_shared<FakeObjectSource>();
    std::shared_ptr<SleepLog> sleeps = std::make_shared<SleepLog>();
    // Each reading returns the next integer, so every timestamp is distinct and ordered by the reads.
    std::shared_ptr<std::atomic<long long>> ticks = std::make_shared<std::atomic<long long>>(0);
    std::unique_ptr<StageWorker> worker;

    void start(const StageParams& params) {
        StageWorkerOptions options;
        std::shared_ptr<std::atomic<long long>> t = ticks;
        options.clock = [t]() { return static_cast<double>(++(*t)); };
        std::shared_ptr<SleepLog> log = sleeps;
        options.sleep = [log](double seconds) { log->record(seconds); };
        worker.reset(new StageWorker(stage, source, params, WorkerMetadata(), options));
    }
};

const std::vector<double> kNoSleeps;

// retry.py: the sleeps of do_with_retries are min(2**attempt, 16), after each failed attempt but the last.
void test_ordered_processing_and_results() {
    // Covered: process_data enqueue and wait (stage_worker.py 488-511), downloader (580-639), deserializer
    // (666-677), process step (704-721), process loop (746-750), setup (798-799), _process_data (832-846),
    // retry.py without failures (no sleep).
    Rig rig;
    rig.start(StageParams());

    // Tasks are submitted before setup. They wait in the queues until the process thread starts processing.
    const TaskId a = rig.worker->submit({1});
    const TaskId b = rig.worker->submit({2, 3});
    const TaskId c = rig.worker->submit({4});
    rig.worker->setup();

    const ProcessDataResult ra = rig.worker->wait_result(a);
    const ProcessDataResult rb = rig.worker->wait_result(b);
    const ProcessDataResult rc = rig.worker->wait_result(c);

    // 505-511 yields the output in order, and 504 pops the result by id.
    check(ra.out_data == std::vector<Record>{"processed(record(bytes:1))"}, "task A output (508-511)");
    check(rb.out_data == (std::vector<Record>{"processed(record(bytes:2))", "processed(record(bytes:3))"}),
          "task B output keeps ref order (666-669)");
    check(rc.out_data == std::vector<Record>{"processed(record(bytes:4))"}, "task C output (508-511)");

    // 716: num_returns is len(out_data). 629 and 716: serialized_input_size is the sum of the object sizes.
    check(ra.metadata.num_returns == 1 && rb.metadata.num_returns == 2 && rc.metadata.num_returns == 1,
          "num_returns == len(out_data) (716)");
    check(ra.metadata.serialized_input_size == 7 && rb.metadata.serialized_input_size == 14,
          "serialized_input_size is the sum of object sizes (629, 716)");

    // 843-846: a list result means should_process_further; no restart.
    check(ra.metadata.failure_info.should_process_further && !ra.metadata.failure_info.should_restart_worker &&
              !ra.metadata.failure_info.failures_return_nones,
          "successful task: should_process_further, no restart (843-846)");

    // Timing chain: requested (492) < pull (626) < deserialize start (666-671) < deserialize end (672) <
    // process start (704-709) < process end (710). The clock reads are ordered by the hand-offs between
    // threads, so the chain holds on every run.
    const curator::cosmos_xenna::ray_utils::TimingInfo& t = ra.metadata.timing;
    check(t.requested_s < t.pull_s && t.pull_s < t.deserialize_start_s && t.deserialize_start_s < t.deserialize_end_s &&
              t.deserialize_end_s < t.process_start_time_s && t.process_start_time_s < t.process_end_time_s,
          "timing chain requested < pull < deserialize < process (492, 626, 666-672, 704-710)");

    // 705: tasks reach the stage in submission order, because one process thread runs them.
    check(rig.stage->calls() == std::vector<std::string>({"record(bytes:1)", "record(bytes:2)|record(bytes:3)",
                                                          "record(bytes:4)"}),
          "stage calls in submission order (705, FIFO queues)");

    // 739 and 746-750 with the comment at 408-410: setup and process run on the same thread.
    const std::set<std::thread::id> setup_threads = rig.stage->setup_threads();
    const std::set<std::thread::id> process_threads = rig.stage->process_threads();
    check(setup_threads.size() == 1 && setup_threads == process_threads,
          "setup and process run on one thread (739, 746-750)");
    check(setup_threads.count(std::this_thread::get_id()) == 0, "stage work is not on the caller's thread");

    check(rig.stage->setup_calls() == 1, "setup runs once when it succeeds (798)");
    check(rig.sleeps->sleeps() == kNoSleeps, "no retry sleep without a failure (retry.py 59-71)");
}

void test_process_retry_then_success() {
    // Covered: _process_data retry (842) with num_run_retries attempts; retry.py 55-62 and 71 (sleep between
    // attempts, min(2**attempt, 16)).
    Rig rig;
    StageParams params;
    params.num_run_retries = 3;
    rig.start(params);
    rig.stage->fail_process("record(bytes:1)", 2);
    rig.worker->setup();

    const ProcessDataResult r = rig.worker->process_data({1});
    check(rig.stage->attempts("record(bytes:1)") == 3, "two failures then a success take 3 attempts (842)");
    check(rig.sleeps->sleeps() == std::vector<double>({2.0, 4.0}),
          "sleeps between attempts are 2 and 4 seconds (retry.py 62, 71)");
    check(r.out_data == std::vector<Record>{"processed(record(bytes:1))"}, "the retried task returns its output");
    check(r.metadata.failure_info.should_process_further, "the retried task is sent on (843-846)");
}

void test_process_retries_exhausted_ignored() {
    // Covered: ignore_failures=True branch (847-857): the task is dropped with an empty output,
    // should_process_further False, and should_restart_worker from restart_workers_on_failure.
    Rig rig;
    StageParams params;
    params.num_run_retries = 2;
    params.ignore_failures = true;
    params.restart_workers_on_failure = true;
    rig.start(params);
    rig.stage->fail_process("record(bytes:1)", -1);
    rig.worker->setup();

    const ProcessDataResult dropped = rig.worker->process_data({1});
    check(rig.stage->attempts("record(bytes:1)") == 2, "all num_run_retries attempts are used (842)");
    check(rig.sleeps->sleeps() == std::vector<double>({2.0}), "one sleep between the two attempts (retry.py 62)");
    check(dropped.out_data.empty(), "dropped task has an empty output (851-853)");
    check(!dropped.metadata.failure_info.should_process_further, "dropped task is not sent on (853-855)");
    check(dropped.metadata.failure_info.should_restart_worker,
          "should_restart_worker follows restart_workers_on_failure (855)");
    check(dropped.metadata.num_returns == 0 && dropped.metadata.serialized_input_size == 7,
          "a dropped task still reports its input size (716, 629)");

    // The worker keeps running: no global error (848-857 return a result, not an exception).
    const ProcessDataResult next = rig.worker->process_data({2});
    check(next.out_data == std::vector<Record>{"processed(record(bytes:2))"}, "the next task is processed normally");
}

void test_process_retries_exhausted_error() {
    // Covered: ignore_failures=False (858-861 re-raise), _process_step stores the exception for this task
    // (719-721). The worker stays up: only a thread exception sets the global error (863-876).
    Rig rig;
    StageParams params;
    params.num_run_retries = 2;
    rig.start(params);
    rig.stage->fail_process("record(bytes:1)", -1);
    rig.worker->setup();

    const std::string message = error_of([&rig]() { rig.worker->process_data({1}); });
    check(contains(message, "injected process failure"), "the task's own exception reaches the caller (719-721, 497-503)");
    check(rig.stage->attempts("record(bytes:1)") == 2, "all num_run_retries attempts are used (842)");
    check(rig.sleeps->sleeps() == std::vector<double>({2.0}), "one sleep between the two attempts (retry.py 62)");

    const ProcessDataResult next = rig.worker->process_data({2});
    check(next.out_data == std::vector<Record>{"processed(record(bytes:2))"},
          "a per-task error does not stop the worker (no global error)");
}

void test_none_output_is_per_task_error() {
    // Covered: _process_data sets should_process_further = (result is not None) (845). _process_step then calls
    // len(None) at 716, which raises TypeError, and that error is stored for the task (719-721). None is not retried.
    Rig rig;
    rig.start(StageParams());
    rig.stage->return_none_for("record(bytes:1)");
    rig.worker->setup();

    const std::string message = error_of([&rig]() { rig.worker->process_data({1}); });
    check(contains(message, "NoneType"), "None output raises TypeError for the task (716, 719-721)");
    check(rig.stage->attempts("record(bytes:1)") == 1, "None is a result, not an exception, so there is no retry (842)");

    const ProcessDataResult next = rig.worker->process_data({2});
    check(next.out_data == std::vector<Record>{"processed(record(bytes:2))"}, "the worker keeps running after None");
}

void test_setup_retries_then_success() {
    // Covered: _perform_setup_in_thread retry (798) with num_setup_retries attempts, _is_setup (799).
    Rig rig;
    StageParams params;
    params.num_setup_retries = 3;
    rig.start(params);
    rig.stage->fail_setup(2);

    rig.worker->setup();
    check(rig.stage->setup_calls() == 3, "setup takes 3 attempts: 2 failures then success (798)");
    check(rig.sleeps->sleeps() == std::vector<double>({2.0, 4.0}), "sleeps 2 and 4 between setup attempts (retry.py)");

    const ProcessDataResult r = rig.worker->process_data({1});
    check(r.out_data == std::vector<Record>{"processed(record(bytes:1))"}, "processing works after a retried setup");
}

void test_setup_exhausted() {
    // Covered: _perform_setup_in_thread error path (802-806), setup raises the stored error (443-444),
    // _is_setup stays False, so _process_data raises RuntimeError for each task (832-836) without calling the stage.
    Rig rig;
    StageParams params;
    params.num_setup_retries = 2;
    rig.start(params);
    rig.stage->fail_setup(-1);

    const std::string message = error_of([&rig]() { rig.worker->setup(); });
    check(contains(message, "injected setup failure"), "setup raises the last attempt's error (443-444)");
    check(rig.stage->setup_calls() == 2, "setup stops after num_setup_retries attempts (798)");
    check(rig.sleeps->sleeps() == std::vector<double>({2.0}), "one sleep between the two setup attempts (retry.py)");

    const TaskId a = rig.worker->submit({1});
    const std::string task_error = error_of([&rig, a]() { rig.worker->wait_result(a); });
    check(contains(task_error, "has not been set up"), "a task on an unset-up worker raises RuntimeError (832-836)");
    check(rig.stage->attempts("record(bytes:1)") == 0, "the stage process_data is not called (832-836)");

    // 405-444 with the Event already set: a second setup returns the stored error without a new attempt.
    const std::string again = error_of([&rig]() { rig.worker->setup(); });
    check(contains(again, "injected setup failure") && rig.stage->setup_calls() == 2,
          "a second setup() raises the stored error without running the stage again (438-444)");
}

void test_setup_on_node_retries() {
    // Covered: _perform_setup_on_node_in_thread retry (770) with num_node_setup_retries attempts; 396-402 wait and
    // raise; the Event is never cleared, so a second call does not run the stage again.
    Rig rig;
    StageParams params;
    params.num_node_setup_retries = 2;
    rig.start(params);
    rig.stage->fail_node_setup(1);

    rig.worker->setup_on_node();
    check(rig.stage->node_setup_calls() == 2, "setup_on_node takes 2 attempts: 1 failure then success (770)");
    check(rig.sleeps->sleeps() == std::vector<double>({2.0}), "one sleep between node setup attempts (retry.py)");

    rig.worker->setup_on_node();
    check(rig.stage->node_setup_calls() == 2, "a second setup_on_node does not run the stage again (396-402)");

    rig.worker->setup();
    check(rig.stage->setup_calls() == 1, "setup still runs after setup_on_node (739-742)");
}

void test_setup_on_node_after_setup_is_rejected() {
    // Deviation (Differences, item 6): upstream waits forever for setup_on_node after the process thread has left
    // its setup phase (730-743). The port throws instead.
    Rig rig;
    rig.start(StageParams());
    rig.worker->setup();
    const std::string message = error_of([&rig]() { rig.worker->setup_on_node(); });
    check(contains(message, "must be called before setup"), "setup_on_node after setup throws instead of waiting");
    check(rig.stage->node_setup_calls() == 0, "the stage's setup_on_node is not called in that case");
}

void test_cancel_task_before_and_after_start() {
    // Covered: cancel_task (514-565). A started task is not in any queue (698-705 pops it from deserialized_queue
    // before the call), so the result is False. A queued task is removed from deserialized_queue (557-558) and
    // the result is True. Once a task has finished, nothing is queued, so the result is False.
    Rig rig;
    rig.start(StageParams());
    rig.stage->close_gate("record(bytes:1)");
    struct GateGuard {
        FakeStage& stage;
        ~GateGuard() { stage.open_gate(); }  // runs before the worker (declared earlier), so no call stays blocked
    } gate_guard{*rig.stage};

    rig.worker->setup();
    const TaskId a = rig.worker->submit({1});
    rig.stage->wait_gate_entered();  // A is inside the stage now: it has started.
    check(!rig.worker->cancel_task({1}), "cancel of a started task returns False (698-705, 550-565)");

    const TaskId b = rig.worker->submit({2});
    // B cannot start, because the process thread is held by A. Wait until B is queued in deserialized_queue. The
    // loop waits for a state, and the outcome does not depend on timing.
    while (rig.worker->queue_sizes().deserialized_queue == 0) {
        std::this_thread::yield();
    }
    check(rig.worker->cancel_task({2}), "cancel of a queued, not started task returns True (557-558)");
    check(rig.worker->queue_sizes().deserialized_queue == 0, "the cancelled task left the queue (552-558)");
    check(!rig.worker->cancel_task({2}), "a second cancel finds nothing (550-565)");
    check(!rig.worker->cancel_task({99}), "cancel of an unknown ref returns False (550-565)");

    rig.stage->open_gate();
    const ProcessDataResult ra = rig.worker->wait_result(a);
    check(ra.out_data == std::vector<Record>{"processed(record(bytes:1))"}, "the started task still finishes");
    check(!rig.worker->cancel_task({1}), "cancel of a finished task returns False (550-565)");

    // Upstream never delivers a result for a removed task. The port makes its waiter throw (Differences, item 3).
    const std::string message = error_of([&rig, b]() { rig.worker->wait_result(b); });
    check(contains(message, "cancelled"), "the waiter of a cancelled task gets an error, not a hang");
    check(rig.stage->attempts("record(bytes:2)") == 0, "a cancelled task never reaches the stage (705)");
}

void test_global_error_from_fetch() {
    // Covered: a downloader exception (603-629 through 647-652) calls _handle_thread_exception (863-876): it sets
    // the global error and the stop flag. process_data raises the global error first (497-498).
    Rig rig;
    rig.start(StageParams());
    rig.source->fail_fetch(99);

    const TaskId a = rig.worker->submit({99});
    const std::string message = error_of([&rig, a]() { rig.worker->wait_result(a); });
    check(contains(message, "injected fetch failure"), "a thread exception becomes the global error (874-875, 497-498)");

    const std::string later = error_of([&rig]() { rig.worker->submit({2}); });
    check(contains(later, "injected fetch failure"), "after a global error, later tasks see the same error (497-498)");

    rig.worker->shutdown();
    check(!rig.worker->threads_joinable(), "all threads are joined after a global error (878-883)");
}

void test_empty_refs_is_global_error() {
    // Covered: _downloader_step raises ValueError for a task without refs (598-599). That is a thread exception,
    // so it sets the global error (863-876).
    Rig rig;
    rig.start(StageParams());
    const TaskId a = rig.worker->submit({});
    const std::string message = error_of([&rig, a]() { rig.worker->wait_result(a); });
    check(contains(message, "Task has no data refs"), "a task with no refs raises ValueError (598-599)");
    rig.worker->shutdown();
    check(!rig.worker->threads_joinable(), "threads are joined after the worker stopped on its own (878-883)");
}

void test_shutdown_joins_threads() {
    // Covered: shutdown (878-883) sets the stop flag and joins the three threads. The loops exit on stop (641-646,
    // 679-685, 746).
    Rig rig;
    rig.start(StageParams());
    check(rig.worker->threads_joinable(), "three threads are running after construction (340-347)");

    // Shut down before setup. The process thread is still waiting in its setup phase (729-743).
    rig.worker->shutdown();
    check(!rig.worker->threads_joinable(), "shutdown joins all threads, even in the setup phase (878-883)");
    rig.worker->shutdown();
    check(!rig.worker->threads_joinable(), "shutdown is idempotent");

    const std::string message = error_of([&rig]() { rig.worker->submit({1}); });
    check(contains(message, "shut down"), "submit after shutdown is rejected");
    check(rig.stage->setup_calls() == 0, "no stage call happens after shutdown before setup");

    // Destroy a running worker that has pending work. The destructor must join; if it did not, the process would
    // terminate here, and ctest would fail.
    {
        Rig pending;
        pending.start(StageParams());
        pending.worker->submit({1});
    }
}

}  // namespace

int main() {
    try {
        test_ordered_processing_and_results();
        test_process_retry_then_success();
        test_process_retries_exhausted_ignored();
        test_process_retries_exhausted_error();
        test_none_output_is_per_task_error();
        test_setup_retries_then_success();
        test_setup_exhausted();
        test_setup_on_node_retries();
        test_setup_on_node_after_setup_is_rejected();
        test_cancel_task_before_and_after_start();
        test_global_error_from_fetch();
        test_empty_refs_is_global_error();
        test_shutdown_joins_threads();
    } catch (const std::exception& e) {
        std::cerr << "cosmos_xenna_stage_worker: FAILED: " << e.what() << "\n";
        return 1;
    }
    std::cout << "cosmos_xenna_stage_worker: " << g_checks << " checks passed\n";
    return 0;
}
