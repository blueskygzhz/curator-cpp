#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_STAGE_WORKER_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_STAGE_WORKER_H

// Port of the actor-side state machine of class StageWorker from upstream cosmos-xenna v0.2.0
// cosmos_xenna/ray_utils/stage_worker.py (lines 264-896), together with the data classes it uses
// (_Result, _TaskDataWithId, _DeserializedTaskDataWithId, _ProcessDataResult, TimingInfo, FailureInfo,
// TaskDataInfo, TaskResultMetadata; lines 92-250) and retry.do_with_retries (cosmos_xenna/utils/retry.py).
// The checks are in tests/cosmos_xenna_stage_worker_test.cc; each one names the upstream lines it covers.
//
// Scope
//
// Ported (no Ray dependency):
//   * The three-stage pipeline: task queue -> downloaded queue -> deserialized queue -> results. Downloader,
//     deserializer and process each run on their own std::thread, as upstream's three daemon threads do.
//   * The results table and the error table, both keyed by task id (results_lock, _results, _error_map).
//   * The global error (_global_error) and the stop flag (stop_flag), with _handle_thread_exception and shutdown.
//   * cancel_task: removes a task that has not started (task queue, downloaded queue, deserialized queue).
//   * process_data: submit, wait for the result or error, the success/failure outcome of each task, and the
//     retry loop of _process_data including ignore_failures and restart_workers_on_failure.
//   * setup and setup_on_node: the retry loop, the stored error, and the requested/completed handshake with the
//     process thread. Setup and process run on the same thread, which upstream requires for thread-local state.
//   * do_with_retries: max_attempts attempts in total, and a sleep of min(2**attempt, 16) seconds after each
//     failed attempt that is not the last one.
//
// Not ported, replaced by the abstract interfaces below:
//   * ray.wait / ray.get and the object size lookup -> ObjectSource::fetch(handle) returns the serialized bytes
//     (it blocks until the object is local; bytes.size() is the object size) and
//     ObjectSource::deserialize(bytes) returns one Record. Upstream calls ray.get on the whole ref list, which
//     gives one record per ref; the downloader and deserializer do the same, one call per ref.
//   * _get_node_location -> not passed. setup_on_node receives only the WorkerMetadata (no NodeInfo).
//   * Ray actor method dispatch (@ray.method, asyncio polling, the async generator of process_data) -> direct
//     method calls. The generator's yields (extras, then items) are returned as one ProcessDataResult.
//   * The Gauge pipeline_stage_gpu_alloc, the GPU availability check at the start of setup and setup_on_node
//     (gpu.get_num_gpus), stage.open_context(logging_context), logging, and the stage_name argument, which only
//     __repr__ uses.
//   * TimingInfo.pull_dur, deserialize_dur and process_dur. They are arithmetic on the fields below, which the
//     caller can apply.
//   * ObjectRef identity. ObjectHandle (pipelines/private/streaming_queue.h) stands in for ObjectRef; refs compare
//     by value, as list equality does upstream in cancel_task.
//
// Differences from upstream
//   1. num_setup_retries, num_node_setup_retries and num_run_retries are the total number of attempts, as in
//      do_with_retries(max_attempts=...). The default 1 means one attempt and no retry.
//   2. ignore_failures=false stores the exception in the error table for that task (_process_step, lines
//      719-721). It does not set the global error. Only an exception in a worker thread sets the global error
//      (_handle_thread_exception, lines 863-876). This is the upstream behaviour.
//   3. A task removed by cancel_task never gets a result upstream, so its process_data call blocks forever. Here
//      wait_result throws for it. The removed task's error is stored in the error table.
//   4. submit and wait_result throw once the worker has stopped (global error or shutdown). Upstream keeps
//      waiting, because no thread is left to produce the result.
//   5. The downloader takes one task at a time, in FIFO order, and blocks in fetch. Upstream polls ray.wait over
//      all waiting tasks (_downloader_step, lines 595-639) and may complete them out of order. A task that the
//      downloader holds is not cancellable, in either implementation.
//   6. setup_on_node called after setup has started throws std::logic_error. Upstream waits forever, because
//      the process thread has left its setup phase. A second setup_on_node or setup call returns the stored
//      result without running the stage again.
//   7. Task ids are a counter, not uuid4 strings. Ids are unique within one worker, which is all upstream needs.
//   8. time.time() and time.sleep() are injected (Clock and Sleeper). The default is the wall clock and a real
//      sleep.
//   9. shutdown waits for a stage call or a retry sleep that is in progress, as Thread.join does upstream.
//      Calling it from a worker thread throws std::logic_error, because that thread cannot join itself.
//
// Threading
//   One mutex guards the queues, the tables, the flags and the global error. One condition variable wakes all
//   waiters. Stage and ObjectSource calls are made without the lock. The process thread is the only thread that
//   calls setup, setup_on_node and process_data on the stage, and it reads is_setup without the lock.
//   The destructor and shutdown set the stop flag and join all three threads. Each thread is joined and no
//   thread is detached. If a thread cannot be started, the constructor joins the threads already started and
//   rethrows.
//
// Records and errors
//   Record is std::string. It is a placeholder for the upstream Python objects, which the caller serializes into
//   it. Errors are std::exception_ptr, the C++ form of the Python exception objects in the error tables.

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/resources.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"

namespace curator {
namespace cosmos_xenna {
namespace ray_utils {

// ray.ObjectRef stand-in (see the streaming queue port).
using ObjectHandle = pipelines::streaming::ObjectHandle;

// Input and output element of the stage. Upstream T and V are Python objects.
using Record = std::string;

// Key of the result and error tables (upstream: the uuid4 string of the task).
using TaskId = std::uint64_t;

// The stage.Params fields that StageWorker reads. Defaults are upstream's. The num_*_retries fields count the
// total attempts; see Differences from upstream, item 1.
struct StageParams {
    long long num_node_setup_retries = 1;
    long long num_setup_retries = 1;
    long long num_run_retries = 1;
    bool ignore_failures = false;
    bool restart_workers_on_failure = false;
};

// Return value of stage.Interface.process_data: a list, or None (upstream's `result is not None` check).
struct ProcessOutput {
    bool is_none = false;
    std::vector<Record> records;

    static ProcessOutput none();
    static ProcessOutput of(std::vector<Record> records);
};

// Object store access used by the downloader and deserializer. Replaces ray.wait / ray.get and the object
// size lookup. fetch is called only from the downloader thread, and deserialize only from the deserializer
// thread, so an implementation may keep per-thread state without locking. Both calls must be safe to make
// while the test or caller thread is doing other work.
class ObjectSource {
public:
    virtual ~ObjectSource() = default;

    // Stands for ray.wait(fetch_local=True) on one ref plus the size lookup. Blocks until the object is local
    // and returns its serialized bytes. Throwing here is a thread exception: it sets the global error.
    virtual std::string fetch(ObjectHandle handle) = 0;

    // Stands for the decoding that ray.get performs for one object. Throwing sets the global error.
    virtual Record deserialize(const std::string& bytes) = 0;
};

// stage.Interface: the user-defined logic of a stage. Ray-specific arguments are removed (see the scope comment).
class StageInterface {
public:
    virtual ~StageInterface() = default;

    // Each call receives its own copy of the metadata, as upstream's copy.deepcopy does per attempt.
    virtual void setup_on_node(const pipelines::private_::WorkerMetadata& metadata) = 0;
    virtual void setup(const pipelines::private_::WorkerMetadata& metadata) = 0;
    // Called on the process thread with the records of one task, in ref order.
    virtual ProcessOutput process_data(const std::vector<Record>& data) = 0;
};

// time.time(), in seconds.
using Clock = std::function<double()>;
// time.sleep(seconds). Called only between attempts of do_with_retries.
using Sleeper = std::function<void(double)>;

// Options for StageWorker. An empty function means the default: the wall clock, or a real sleep.
struct StageWorkerOptions {
    Clock clock;
    Sleeper sleep;
};

// TimingInfo: timestamps in seconds. A field the worker never sets stays 0.0.
struct TimingInfo {
    double requested_s = 0.0;
    double pull_s = 0.0;
    double deserialize_start_s = 0.0;
    double deserialize_end_s = 0.0;
    double process_start_time_s = 0.0;
    double process_end_time_s = 0.0;
};

// FailureInfo: whether the output goes to the next stage, and whether the worker should be restarted.
struct FailureInfo {
    bool should_process_further = false;
    bool should_restart_worker = false;
    bool failures_return_nones = false;
};

// TaskResultMetadata, with task_data_info.serialized_input_size flattened into serialized_input_size.
struct TaskResultMetadata {
    TimingInfo timing;
    FailureInfo failure_info;
    std::uint64_t serialized_input_size = 0;
    std::size_t num_returns = 0;
};

// What process_data returns: upstream yields the metadata first, then each output record.
struct ProcessDataResult {
    TaskResultMetadata metadata;
    std::vector<Record> out_data;
};

// Number of tasks in each internal queue. Mirrors Queue.qsize() on upstream's three queues, for diagnostics.
struct QueueSizes {
    std::size_t task_queue = 0;
    std::size_t downloaded_queue = 0;
    std::size_t deserialized_queue = 0;
};

// Port of class StageWorker (the actor's state, minus the Ray parts; see the scope comment).
//
// Lifecycle: the constructor starts the three threads. setup_on_node and setup block until the process
// thread has run them. Tasks can be submitted before setup; they wait in the queues until the process thread
// starts processing. shutdown (also run by the destructor) stops the threads and joins them.
class StageWorker {
public:
    // Starts the three threads. Throws std::invalid_argument for a null stage or source.
    StageWorker(std::shared_ptr<StageInterface> stage, std::shared_ptr<ObjectSource> source, StageParams params,
                pipelines::private_::WorkerMetadata metadata, StageWorkerOptions options);
    // Calls shutdown().
    ~StageWorker();

    StageWorker(const StageWorker&) = delete;
    StageWorker& operator=(const StageWorker&) = delete;

    // setup_on_node(): runs stage.setup_on_node on the process thread, with num_node_setup_retries attempts.
    // Returns when it has finished, and rethrows the stored exception if all attempts failed. Once run, later calls
    // return the stored result without running the stage again.
    void setup_on_node();

    // setup(): runs stage.setup on the process thread, with num_setup_retries attempts. Rethrows the stored
    // exception if all attempts failed. Later calls return or rethrow the stored result.
    void setup();

    // The enqueue half of process_data(): assigns an id, queues the task and returns at once.
    TaskId submit(const std::vector<ObjectHandle>& data_refs);

    // The wait half of process_data(). Blocks until the task has a result, or rethrows the task's error. A
    // global error rethrows first. Throws std::runtime_error if the worker stopped before the task finished, or
    // if the task was cancelled.
    ProcessDataResult wait_result(TaskId id);

    // submit() followed by wait_result(). This is upstream's process_data.
    ProcessDataResult process_data(const std::vector<ObjectHandle>& data_refs);

    // cancel_task(task_data). Removes every queued task whose refs equal data_refs, from the task, downloaded and
    // deserialized queues. Returns true if any was removed. A task that has started (being fetched, being
    // deserialized, or running in the stage) is in none of the queues, so the result is false.
    bool cancel_task(const std::vector<ObjectHandle>& data_refs);

    // Sizes of the three queues. Diagnostics only.
    QueueSizes queue_sizes() const;

    // Sets the stop flag, joins the three threads and returns. Idempotent. Throws std::logic_error when called from
    // one of the worker's own threads.
    void shutdown();

    // True while any of the three threads has not been joined. After shutdown() this is false.
    bool threads_joinable() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace ray_utils
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_STAGE_WORKER_H
