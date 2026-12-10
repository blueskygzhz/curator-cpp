// Implementation of the StageWorker port. The interface, the scope and the differences from upstream are in
// include/curator/third_party/cosmos_xenna/ray_utils/stage_worker.h. Line numbers in comments refer to
// cosmos-xenna v0.2.0 ray_utils/stage_worker.py unless another file is named.

#include "curator/third_party/cosmos_xenna/ray_utils/stage_worker.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <deque>
#include <exception>
#include <map>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>

namespace curator {
namespace cosmos_xenna {
namespace ray_utils {

namespace {

using WorkerMetadata = pipelines::private_::WorkerMetadata;

// retry.py: do_with_retries defaults (backoff_factor=2, max_wait_time_s=16.0).
constexpr double kBackoffFactor = 2.0;
constexpr double kMaxWaitTimeS = 16.0;

double wall_clock_s() {
    return std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
}

void sleep_for_s(double seconds) { std::this_thread::sleep_for(std::chrono::duration<double>(seconds)); }

// retry.py lines 55-72. Runs func up to max_attempts times in total. After a failed attempt that is not the last,
// sleeps min(backoff_factor**attempt, max_wait_time_s) and tries again. The last failure is rethrown.
template <typename Result, typename Func>
Result do_with_retries(Func func, long long max_attempts, const Sleeper& sleeper) {
    long long attempt = 0;
    while (attempt < max_attempts) {
        try {
            return func();
        } catch (...) {
            attempt += 1;
            if (attempt == max_attempts) {
                throw;
            }
            const double sleep_time = std::min(std::pow(kBackoffFactor, static_cast<double>(attempt)), kMaxWaitTimeS);
            sleeper(sleep_time);
        }
    }
    // retry.py line 72. Reached only when max_attempts < 1.
    throw std::logic_error("AssertionError");
}

std::exception_ptr make_runtime_error(const std::string& message) {
    return std::make_exception_ptr(std::runtime_error(message));
}

// Removes every entry whose refs equal data_refs and records its task id. Upstream's _remove_from_queue (lines
// 527-546) drains the queue and keeps the order of the others, which erase() does in place.
template <typename Queue>
void remove_matching(Queue& q, const std::vector<ObjectHandle>& data_refs, std::vector<TaskId>& removed) {
    for (auto it = q.begin(); it != q.end();) {
        if (it->data_refs == data_refs) {
            removed.push_back(it->id);
            it = q.erase(it);
        } else {
            ++it;
        }
    }
}

}  // namespace

ProcessOutput ProcessOutput::none() {
    ProcessOutput out;
    out.is_none = true;
    return out;
}

ProcessOutput ProcessOutput::of(std::vector<Record> records) {
    ProcessOutput out;
    out.records = std::move(records);
    return out;
}

// The state of one worker. Field names follow the upstream attributes they replace.
struct StageWorker::Impl {
    // _TaskDataWithId in task_queue: submitted, not yet downloaded.
    struct Submitted {
        std::vector<ObjectHandle> data_refs;
        TaskId id = 0;
        TimingInfo timing;
    };

    // _TaskDataWithId in downloaded_queue: every ref fetched. Holds the bytes that deserialization reads.
    struct Downloaded {
        std::vector<ObjectHandle> data_refs;
        TaskId id = 0;
        TimingInfo timing;
        std::vector<std::string> payloads;
        std::vector<std::uint64_t> object_sizes;
    };

    // _DeserializedTaskDataWithId in deserialized_queue.
    struct Deserialized {
        std::vector<ObjectHandle> data_refs;
        std::vector<Record> records;
        TaskId id = 0;
        TimingInfo timing;
        std::vector<std::uint64_t> object_sizes;
    };

    // _ProcessDataResult: what _process_data returns.
    struct ProcessAttempt {
        ProcessOutput output;
        FailureInfo failure;
    };

    Impl(std::shared_ptr<StageInterface> stage_in, std::shared_ptr<ObjectSource> source_in, StageParams params_in,
         WorkerMetadata metadata_in, StageWorkerOptions options)
        : stage(std::move(stage_in)),
          source(std::move(source_in)),
          params(params_in),
          metadata(std::move(metadata_in)),
          now(options.clock ? options.clock : Clock(wall_clock_s)),
          sleeper(options.sleep ? options.sleep : Sleeper(sleep_for_s)) {
        if (!stage) {
            throw std::invalid_argument("StageWorker: stage must not be null");
        }
        if (!source) {
            throw std::invalid_argument("StageWorker: object source must not be null");
        }
    }

    // Thread bodies: upstream _downloader_loop (641-652), _deserializer_loop (679-689), _process_data_loop
    // (723-750). A step that throws sets the global error and stops the worker (_handle_thread_exception).
    void downloader_loop();
    void deserializer_loop();
    void process_loop();

    // One iteration of each thread: _downloader_step (567-639), _deserializer_step (654-677), _process_step
    // (691-721). Each waits on the condition variable for its input, or returns when stop is set.
    void downloader_step();
    void deserializer_step();
    void process_step();

    // The process-thread halves of setup_on_node and setup: _perform_setup_on_node_in_thread (752-783) and
    // _perform_setup_in_thread (785-809). Each returns the exception of the last failed attempt, or null.
    std::exception_ptr run_setup_on_node();
    std::exception_ptr run_setup();

    // _process_data (815-861).
    ProcessAttempt process_data_internal(const std::vector<Record>& in);

    // _handle_thread_exception (863-876).
    void handle_thread_exception(std::exception_ptr e);

    bool is_stopped();
    void stop_and_join();

    std::shared_ptr<StageInterface> stage;
    std::shared_ptr<ObjectSource> source;
    StageParams params;
    WorkerMetadata metadata;
    Clock now;
    Sleeper sleeper;
    // Read and written on the process thread only, so it needs no lock.
    bool is_setup = false;

    // Guards everything below, including the queues, the tables and the flags.
    std::mutex mu;
    std::condition_variable cv;

    std::deque<Submitted> task_queue;
    std::deque<Downloaded> downloaded_queue;
    std::deque<Deserialized> deserialized_queue;
    std::map<TaskId, ProcessDataResult> results;
    std::map<TaskId, std::exception_ptr> errors;
    std::exception_ptr global_error;
    bool stop = false;
    TaskId next_id = 0;

    // stop_flag-style handshake for setup (_setup_requested, _setup_completed, _setup_error).
    bool setup_requested = false;
    bool setup_started = false;
    bool setup_completed = false;
    std::exception_ptr setup_error;

    // The same handshake for setup_on_node (_setup_on_node_requested, _setup_on_node_completed, _setup_on_node_error).
    bool on_node_requested = false;
    bool on_node_started = false;
    bool on_node_completed = false;
    std::exception_ptr on_node_error;

    // Serializes shutdown and the thread-handle queries.
    std::mutex lifecycle_mu;
    std::thread downloader_thread;
    std::thread deserializer_thread;
    std::thread process_thread;
};

void StageWorker::Impl::downloader_loop() {
    while (!is_stopped()) {
        try {
            downloader_step();
        } catch (...) {
            handle_thread_exception(std::current_exception());
        }
    }
}

void StageWorker::Impl::deserializer_loop() {
    while (!is_stopped()) {
        try {
            deserializer_step();
        } catch (...) {
            handle_thread_exception(std::current_exception());
        }
    }
}

void StageWorker::Impl::process_loop() {
    // 729-743: until setup_on_node or setup is requested, run the one requested. On-node has priority in each
    // pass, as upstream checks it first. Setup ends this phase, even when it failed (741-742).
    {
        std::unique_lock<std::mutex> lock(mu);
        while (!stop) {
            if (on_node_requested) {
                on_node_requested = false;
                on_node_started = true;
                lock.unlock();
                std::exception_ptr err = run_setup_on_node();
                lock.lock();
                on_node_error = err;
                on_node_completed = true;
                cv.notify_all();
                continue;
            }
            if (setup_requested) {
                setup_requested = false;
                setup_started = true;
                lock.unlock();
                std::exception_ptr err = run_setup();
                lock.lock();
                setup_error = err;
                setup_completed = true;
                cv.notify_all();
                break;
            }
            cv.wait(lock);
        }
    }
    // 746-750: process tasks until stop.
    while (!is_stopped()) {
        try {
            process_step();
        } catch (...) {
            handle_thread_exception(std::current_exception());
        }
    }
}

// Upstream _downloader_step (567-639), with FIFO order and a blocking fetch (see the scope comment).
void StageWorker::Impl::downloader_step() {
    Submitted task;
    {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [this] { return stop || !task_queue.empty(); });
        if (stop) {
            return;
        }
        task = std::move(task_queue.front());
        task_queue.pop_front();
    }

    // 598-599: a task with no refs raises ValueError, which is a thread exception.
    if (task.data_refs.empty()) {
        throw std::invalid_argument("Task has no data refs");
    }

    // 603-629: fetch every ref. The object size is the size of the fetched bytes.
    Downloaded downloaded;
    downloaded.id = task.id;
    downloaded.timing = task.timing;
    downloaded.payloads.reserve(task.data_refs.size());
    downloaded.object_sizes.reserve(task.data_refs.size());
    for (ObjectHandle ref : task.data_refs) {
        std::string bytes = source->fetch(ref);
        downloaded.object_sizes.push_back(static_cast<std::uint64_t>(bytes.size()));
        downloaded.payloads.push_back(std::move(bytes));
    }
    downloaded.data_refs = std::move(task.data_refs);
    downloaded.timing.pull_s = now();  // 615, 626

    // 632: put on the downloaded queue.
    std::lock_guard<std::mutex> lock(mu);
    downloaded_queue.push_back(std::move(downloaded));
    cv.notify_all();
}

// Upstream _deserializer_step (654-677).
void StageWorker::Impl::deserializer_step() {
    Downloaded task;
    {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [this] { return stop || !downloaded_queue.empty(); });
        if (stop) {
            return;
        }
        task = std::move(downloaded_queue.front());
        downloaded_queue.pop_front();
    }

    const double start_time = now();  // 666
    // 669: ray.get on the list of refs, one record per ref.
    std::vector<Record> records;
    records.reserve(task.payloads.size());
    for (const std::string& bytes : task.payloads) {
        records.push_back(source->deserialize(bytes));
    }

    Deserialized out;
    out.id = task.id;
    out.timing = task.timing;
    out.timing.deserialize_start_s = start_time;  // 671
    out.timing.deserialize_end_s = now();         // 672
    out.data_refs = std::move(task.data_refs);
    out.records = std::move(records);
    out.object_sizes = std::move(task.object_sizes);

    std::lock_guard<std::mutex> lock(mu);
    deserialized_queue.push_back(std::move(out));  // 675-677
    cv.notify_all();
}

// Upstream _process_step (691-721).
void StageWorker::Impl::process_step() {
    Deserialized task;
    {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [this] { return stop || !deserialized_queue.empty(); });
        if (stop) {
            return;
        }
        task = std::move(deserialized_queue.front());
        deserialized_queue.pop_front();
    }

    try {
        const double start_time = now();  // 704
        ProcessAttempt attempt = process_data_internal(task.records);  // 705
        const double done_time = now();  // 706

        TimingInfo timing = task.timing;  // 708-710
        timing.process_start_time_s = start_time;
        timing.process_end_time_s = done_time;

        // 716: len(None) raises TypeError for a stage that returned None. The error lands in _error_map.
        if (attempt.output.is_none) {
            throw std::runtime_error("TypeError: object of type 'NoneType' has no len()");
        }

        ProcessDataResult result;  // 711-718
        result.metadata.timing = timing;
        result.metadata.failure_info = attempt.failure;
        std::uint64_t total_size = 0;
        for (std::uint64_t size : task.object_sizes) {
            total_size += size;
        }
        result.metadata.serialized_input_size = total_size;
        result.metadata.num_returns = attempt.output.records.size();
        result.out_data = std::move(attempt.output.records);

        std::lock_guard<std::mutex> lock(mu);
        results[task.id] = std::move(result);
        cv.notify_all();
    } catch (...) {
        // 719-721: the exception is stored for this task. The worker keeps running.
        std::exception_ptr err = std::current_exception();
        std::lock_guard<std::mutex> lock(mu);
        errors[task.id] = err;
        cv.notify_all();
    }
}

// Upstream _perform_setup_on_node_in_thread (752-783). Retries use num_node_setup_retries (770).
std::exception_ptr StageWorker::Impl::run_setup_on_node() {
    try {
        do_with_retries<void>(
            [this]() {
                const WorkerMetadata copy = metadata;
                stage->setup_on_node(copy);
            },
            params.num_node_setup_retries, sleeper);
        return nullptr;
    } catch (...) {
        return std::current_exception();  // 776-780
    }
}

// Upstream _perform_setup_in_thread (785-809). Retries use num_setup_retries (798).
std::exception_ptr StageWorker::Impl::run_setup() {
    try {
        do_with_retries<void>(
            [this]() {
                const WorkerMetadata copy = metadata;
                stage->setup(copy);
            },
            params.num_setup_retries, sleeper);
        is_setup = true;  // 799
        return nullptr;
    } catch (...) {
        return std::current_exception();  // 802-806
    }
}

// Upstream _process_data (815-861).
StageWorker::Impl::ProcessAttempt StageWorker::Impl::process_data_internal(const std::vector<Record>& in) {
    // 832-836: process_data before a successful setup is an error for this task.
    if (!is_setup) {
        throw std::runtime_error(
            "Error, this worker has not been set up. The setup() method must be called before process_data(). "
            "This indicates a bug in the ActorPool or pipeline orchestration.");
    }
    try {
        // 838-842: num_run_retries attempts. The stage sees the same input on every attempt.
        ProcessOutput output = do_with_retries<ProcessOutput>(
            [this, &in]() { return stage->process_data(in); }, params.num_run_retries, sleeper);
        ProcessAttempt attempt;  // 843-846
        attempt.output = std::move(output);
        attempt.failure.should_process_further = !attempt.output.is_none;
        attempt.failure.should_restart_worker = false;
        return attempt;
    } catch (...) {
        if (!params.ignore_failures) {
            throw;  // 858-861
        }
        // 847-857: the task is dropped. Its output is empty and it is not sent on.
        ProcessAttempt attempt;
        attempt.output = ProcessOutput::of({});
        attempt.failure.should_process_further = false;
        attempt.failure.should_restart_worker = params.restart_workers_on_failure;
        return attempt;
    }
}

void StageWorker::Impl::handle_thread_exception(std::exception_ptr e) {
    std::lock_guard<std::mutex> lock(mu);
    global_error = std::move(e);  // 875
    stop = true;                  // 876
    cv.notify_all();
}

bool StageWorker::Impl::is_stopped() {
    std::lock_guard<std::mutex> lock(mu);
    return stop;
}

// Upstream shutdown (878-883): set the stop flag, then join the three threads.
void StageWorker::Impl::stop_and_join() {
    std::lock_guard<std::mutex> life(lifecycle_mu);
    std::thread* threads[] = {&downloader_thread, &deserializer_thread, &process_thread};
    for (std::thread* t : threads) {
        if (t->joinable() && t->get_id() == std::this_thread::get_id()) {
            throw std::logic_error("StageWorker::shutdown() called from one of its own threads");
        }
    }
    {
        std::lock_guard<std::mutex> lock(mu);
        stop = true;
        cv.notify_all();
    }
    for (std::thread* t : threads) {
        if (t->joinable()) {
            t->join();
        }
    }
}

StageWorker::StageWorker(std::shared_ptr<StageInterface> stage, std::shared_ptr<ObjectSource> source,
                         StageParams params, pipelines::private_::WorkerMetadata metadata,
                         StageWorkerOptions options)
    : impl_(new Impl(std::move(stage), std::move(source), params, std::move(metadata), std::move(options))) {
    Impl* impl = impl_.get();
    try {
        impl->downloader_thread = std::thread([impl]() { impl->downloader_loop(); });      // 340-341
        impl->deserializer_thread = std::thread([impl]() { impl->deserializer_loop(); });  // 343-344
        impl->process_thread = std::thread([impl]() { impl->process_loop(); });            // 346-347
    } catch (...) {
        // A thread could not start. Join the ones that did, so that none is left running or detached.
        impl->stop_and_join();
        throw;
    }
}

StageWorker::~StageWorker() {
    if (impl_) {
        impl_->stop_and_join();
    }
}

// Upstream setup_on_node (365-402), without the GPU precheck (see the scope comment).
void StageWorker::setup_on_node() {
    Impl& s = *impl_;
    std::unique_lock<std::mutex> lock(s.mu);
    if (!s.on_node_completed) {
        if (!s.on_node_started) {
            if (s.setup_started) {
                throw std::logic_error("setup_on_node() must be called before setup()");
            }
            s.on_node_requested = true;  // 392
            s.cv.notify_all();
        }
        s.cv.wait(lock, [&s] { return s.on_node_completed || s.stop; });  // 396-398
        if (!s.on_node_completed) {
            throw std::runtime_error("StageWorker was shut down before setup_on_node completed");
        }
    }
    std::exception_ptr err = s.on_node_error;  // 401-402
    lock.unlock();
    if (err) {
        std::rethrow_exception(err);
    }
}

// Upstream setup (405-460), without the GPU precheck and the node location (see the scope comment).
void StageWorker::setup() {
    Impl& s = *impl_;
    std::unique_lock<std::mutex> lock(s.mu);
    if (!s.setup_completed) {
        if (!s.setup_started) {
            s.setup_requested = true;  // 434
            s.cv.notify_all();
        }
        s.cv.wait(lock, [&s] { return s.setup_completed || s.stop; });  // 438-440
        if (!s.setup_completed) {
            throw std::runtime_error("StageWorker was shut down before setup completed");
        }
    }
    std::exception_ptr err = s.setup_error;  // 443-444
    lock.unlock();
    if (err) {
        std::rethrow_exception(err);
    }
}

// Upstream process_data, lines 488-492: the task gets an id and goes to the task queue.
TaskId StageWorker::submit(const std::vector<ObjectHandle>& data_refs) {
    Impl& s = *impl_;
    const double requested_s = s.now();  // 492: TimingInfo(requested_s=time.time())
    std::unique_lock<std::mutex> lock(s.mu);
    if (s.stop) {
        if (s.global_error) {
            std::rethrow_exception(s.global_error);  // 497-498 would raise it on the first wait
        }
        throw std::runtime_error("StageWorker was shut down; the task was not submitted");
    }
    Impl::Submitted task;
    task.data_refs = data_refs;
    task.id = s.next_id++;
    task.timing.requested_s = requested_s;
    const TaskId id = task.id;
    s.task_queue.push_back(std::move(task));
    s.cv.notify_all();
    return id;
}

// Upstream process_data, lines 494-511: wait for a global error, the task's error, or its result.
ProcessDataResult StageWorker::wait_result(TaskId id) {
    Impl& s = *impl_;
    std::unique_lock<std::mutex> lock(s.mu);
    for (;;) {
        if (s.global_error) {  // 497-498
            std::exception_ptr e = s.global_error;
            lock.unlock();
            std::rethrow_exception(e);
        }
        auto err_it = s.errors.find(id);  // 500-503
        if (err_it != s.errors.end()) {
            std::exception_ptr e = err_it->second;
            s.errors.erase(err_it);
            lock.unlock();
            std::rethrow_exception(e);
        }
        auto res_it = s.results.find(id);  // 504-508
        if (res_it != s.results.end()) {
            ProcessDataResult result = std::move(res_it->second);
            s.results.erase(res_it);
            return result;
        }
        if (s.stop) {
            throw std::runtime_error("StageWorker was shut down before the task finished");
        }
        s.cv.wait(lock);
    }
}

ProcessDataResult StageWorker::process_data(const std::vector<ObjectHandle>& data_refs) {
    return wait_result(submit(data_refs));
}

// Upstream cancel_task (514-565).
bool StageWorker::cancel_task(const std::vector<ObjectHandle>& data_refs) {
    Impl& s = *impl_;
    std::vector<TaskId> removed;
    {
        std::lock_guard<std::mutex> lock(s.mu);
        remove_matching(s.task_queue, data_refs, removed);          // 551
        remove_matching(s.downloaded_queue, data_refs, removed);    // 554
        remove_matching(s.deserialized_queue, data_refs, removed);  // 557
        // Upstream never delivers a result for a removed task, so its caller would wait forever. The error here
        // wakes that caller.
        for (TaskId id : removed) {
            s.errors[id] = make_runtime_error("task was cancelled before it started");
        }
        if (!removed.empty()) {
            s.cv.notify_all();
        }
    }
    return !removed.empty();  // 550-565
}

QueueSizes StageWorker::queue_sizes() const {
    Impl& s = *impl_;
    std::lock_guard<std::mutex> lock(s.mu);
    QueueSizes sizes;
    sizes.task_queue = s.task_queue.size();
    sizes.downloaded_queue = s.downloaded_queue.size();
    sizes.deserialized_queue = s.deserialized_queue.size();
    return sizes;
}

void StageWorker::shutdown() { impl_->stop_and_join(); }

bool StageWorker::threads_joinable() const {
    Impl& s = *impl_;
    std::lock_guard<std::mutex> life(s.lifecycle_mu);
    return s.downloader_thread.joinable() || s.deserializer_thread.joinable() || s.process_thread.joinable();
}

}  // namespace ray_utils
}  // namespace cosmos_xenna
}  // namespace curator
