// Tests for the C++ port of the upstream cosmos-xenna 0.2.0 ActorPool scheduling logic
// (cosmos_xenna/ray_utils/actor_pool.py). Two parts:
//
//  1. A replay of tests/fixtures/cosmos_actor_pool_fixture.txt, generated from the upstream Python
//     code by tools/fixtures/cosmos_actor_pool/gen_fixture.py. Every fixture line is
//     "<op> => <result> | <state>"; the replay executes <op> on the C++ pool, rebuilds the whole line
//     with the same formatting and requires it to match the fixture byte for byte, step by step.
//  2. Deterministic checks for rules the fixture cannot isolate (tie-breaks, the actor iteration of a
//     multi-actor worker group, the requeue order on deletion, slot resizing). Each check names the
//     upstream lines it covers.
//
// Usage: curator-cosmos-xenna-actor-pool-tests <path to cosmos_actor_pool_fixture.txt>

#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using curator::cosmos_xenna::pipelines::streaming::NodeId;
using curator::cosmos_xenna::pipelines::streaming::ObjectHandle;
using curator::cosmos_xenna::ray_utils::ActorPool;
using curator::cosmos_xenna::ray_utils::ActorRuntime;
using curator::cosmos_xenna::ray_utils::ActorSpec;
using curator::cosmos_xenna::ray_utils::Clock;
using curator::cosmos_xenna::ray_utils::PoolParams;
using curator::cosmos_xenna::ray_utils::Task;
using curator::cosmos_xenna::ray_utils::TaskResult;
using curator::cosmos_xenna::ray_utils::TaskResultMetadata;
using curator::cosmos_xenna::ray_utils::WorkerGroupSpec;

constexpr std::size_t kMinSteps = 150;

// ---- parsing and formatting shared with the fixture format --------------------------------------

std::vector<std::string> split(const std::string& text, char sep) {
    std::vector<std::string> out;
    std::string current;
    for (char c : text) {
        if (c == sep) {
            out.push_back(current);
            current.clear();
        } else {
            current.push_back(c);
        }
    }
    out.push_back(current);
    return out;
}

long long parse_int(const std::string& token) {
    if (token.empty()) {
        throw std::runtime_error("empty integer token");
    }
    errno = 0;
    char* end = nullptr;
    const long long value = std::strtoll(token.c_str(), &end, 10);
    if (errno != 0 || end == nullptr || *end != '\0') {
        throw std::runtime_error("bad integer token: " + token);
    }
    return value;
}

// <origin> is '-' for None or a node name.
NodeId parse_origin(const std::string& token) {
    if (token == "-") {
        return NodeId::none();
    }
    return NodeId::named(token);
}

// <outputs> is '-' or 'o1+o2'.
std::vector<ObjectHandle> parse_outputs(const std::string& token) {
    std::vector<ObjectHandle> out;
    if (token == "-") {
        return out;
    }
    for (const std::string& item : split(token, '+')) {
        // Outputs are stored as -i, so format_refs can tell them from inputs. The fixture writes
        // them as '<i>' (and the format also accepts 'o<i>').
        const bool has_prefix = item[0] == 'o';
        const long long value = parse_int(has_prefix ? item.substr(1) : item);
        out.push_back(-value);
    }
    return out;
}

// A reference prints as its label: a task input is t<i>, a task output is o<i>. The fixture's ids
// encode the label (the upstream refs are opaque objects), so both sides print the same text.
std::string format_refs(const std::vector<ObjectHandle>& refs) {
    std::string out;
    for (std::size_t i = 0; i < refs.size(); ++i) {
        if (i > 0) {
            out += "+";
        }
        out += (refs[i] >= 0 ? "t" : "o") + std::to_string(refs[i] >= 0 ? refs[i] : -refs[i]);
    }
    return out;
}

std::string format_origin(const NodeId& origin) { return origin.is_none() ? "-" : origin.name(); }

std::string format_state(const ActorPool& pool, double clock) {
    std::string queued;
    for (const Task& task : pool.task_queue()) {
        if (!queued.empty()) {
            queued += "|";
        }
        queued += format_refs(task.task_data);
    }
    std::string done;
    for (const Task& task : pool.completed_tasks()) {
        if (!done.empty()) {
            done += ",";
        }
        done += format_refs(task.task_data) + "@" + format_origin(task.origin_node_id);
    }
    std::string groups;
    for (const auto& group : pool.worker_groups()) {
        if (!groups.empty()) {
            groups += ",";
        }
        std::string actors;
        for (const ActorSpec& actor : group.actors()) {
            if (!actors.empty()) {
                actors += "|";
            }
            actors += actor.worker_id;
        }
        groups += group.id() + ":" +
                  (group.state() == curator::cosmos_xenna::ray_utils::WorkerGroupState::kReady ? "READY"
                                                                                               : "WAITING") +
                  ":" + actors;
    }
    std::string actors;
    for (const auto& actor : pool.ready_actors()) {
        if (!actors.empty()) {
            actors += ",";
        }
        std::string slots;
        for (std::size_t i = 0; i < actor.num_slots(); ++i) {
            if (i > 0) {
                slots += "/";
            }
            slots += actor.slot(i).has_task() ? format_refs(actor.slot(i).get_task().task.task_data) : "-";
        }
        char idle[64];
        if (actor.has_last_became_idle_time()) {
            std::snprintf(idle, sizeof idle, "idle,%lld",
                          static_cast<long long>(actor.last_became_idle_time() * 1000.0 + 0.5));
        } else {
            std::snprintf(idle, sizeof idle, "busy");
        }
        actors += actor.worker_id() + "@" + actor.spec().node + ":" + (actor.spec().is_primary ? "1" : "0") + ":" +
                  slots + ":" + idle;
    }
    char head[320];
    std::snprintf(head, sizeof head, "t=%lld q=[%s] done=[%s] null=%lld comp=%lld dyn=%lld meta=%lld ",
                  static_cast<long long>(clock * 1000.0 + 0.5), queued.c_str(), done.c_str(),
                  static_cast<long long>(pool.num_null_tasks()),
                  static_cast<long long>(pool.num_completed_tasks()),
                  static_cast<long long>(pool.num_dynamically_spawned_tasks()),
                  static_cast<long long>(pool.task_result_metadatas().size()));
    std::string out = head;
    out += "slots=" + std::to_string(pool.slots_per_actor()) + " used=" + std::to_string(pool.num_used_slots()) +
           " empty=" + std::to_string(pool.num_empty_slots()) + " ready=" + std::to_string(pool.num_ready_actors()) +
           " running=" + std::to_string(pool.num_running_actors()) + " idle=" + std::to_string(pool.num_idle_actors()) +
           " free=" + (pool.has_free_slots() ? "1" : "0") + " work=" + (pool.has_work_or_completed() ? "1" : "0") +
           " wg=[" + groups + "] r=[" + actors + "]";
    return out;
}

// ---- the Ray side of the scheduling logic: actors, an object store and a driver ----------------

struct QueueEntry {
    long long task_id = 0;
    bool started = false;
    bool done = false;
    ObjectHandle dynamic_ref = 0;
};

// Stands in for the StageWorker actors. A process_data call queues a task on the actor; the driver
// starts it (FIFO) and completes it with a result. cancel_task removes a task that has not started.
class FakeRuntime : public ActorRuntime {
public:
    struct Result {
        bool done = false;
        TaskResult value;
    };

    void clear() {
        actors_.clear();
        starts_.clear();
        results_.clear();
        next_handle_ = 100000;
    }

    ObjectHandle process_data(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) override {
        (void)data_refs;
        ++dispatch_count;
        QueueEntry entry;
        entry.dynamic_ref = ++next_handle_;
        actors_[worker_id].queue.push_back(entry);
        return entry.dynamic_ref;
    }

    bool cancel_task(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) override {
        (void)data_refs;
        if (actors_[worker_id].faulty) {
            actors_[worker_id].faulty = false;
            throw std::runtime_error("cancel failed on " + worker_id);
        }
        for (std::size_t i = 0; i < actors_[worker_id].queue.size(); ++i) {
            QueueEntry& entry = actors_[worker_id].queue[i];
            if (!entry.started && !entry.done) {
                actors_[worker_id].queue.erase(actors_[worker_id].queue.begin() + static_cast<std::ptrdiff_t>(i));
                return true;
            }
        }
        return false;
    }

    std::vector<ObjectHandle> wait_ready(const std::vector<ObjectHandle>& object_refs) override {
        std::vector<ObjectHandle> ready;
        for (ObjectHandle ref : object_refs) {
            std::map<ObjectHandle, Result>::const_iterator it = results_.find(ref);
            if (it != results_.end() && it->second.done) {
                ready.push_back(ref);
            }
        }
        return ready;
    }

    void cancel_object(const std::vector<ObjectHandle>& object_refs) override { cancelled += object_refs.size(); }

    TaskResult get_result(ObjectHandle dynamic_ref) override {
        std::map<ObjectHandle, Result>::const_iterator it = results_.find(dynamic_ref);
        if (it == results_.end() || !it->second.done) {
            throw std::runtime_error("get_result on an unfinished reference");
        }
        return it->second.value;
    }

    void kill(const std::string& worker_id) override {
        // A killed actor never finishes its queued tasks.
        kills_.push_back(worker_id);
        actors_[worker_id].queue.clear();
    }

    // Driver side.
    // The task id of a fake actor's queue entry is the first ref of the task, so distinct tasks keep
    // distinct ids (the fixture's task ids and the pool's are unrelated).
    // Tasks start in queue order; the id identifies the start, as the fixture's "start" ids do.
    void start_oldest(const std::string& worker_id, long long task_id) {
        (void)task_id;
        for (QueueEntry& entry : actors_[worker_id].queue) {
            if (!entry.started && !entry.done) {
                entry.started = true;
                entry.task_id = ++starts_[worker_id];
                return;
            }
        }
        throw std::runtime_error("worker " + worker_id + " has no queued task to start");
    }

    // A task can be completed again; the new result replaces the old one (the fixture does this to
    // reach the mismatch path).
    void finish(const std::string& worker_id, long long task_id, const std::vector<ObjectHandle>& outputs,
                bool further, bool restart, long long num_returns) {
        for (QueueEntry& entry : actors_[worker_id].queue) {
            if (entry.started && entry.task_id == task_id) {
                Result& result = results_[entry.dynamic_ref];
                result.done = true;
                result.value.metadata.failure_info.should_process_further = further;
                result.value.metadata.failure_info.should_restart_worker = restart;
                result.value.metadata.num_returns = static_cast<std::size_t>(num_returns);
                result.value.out_data = outputs;
                entry.done = true;
                return;
            }
        }
        throw std::runtime_error("task is not running on " + worker_id);
    }

    void set_faulty(const std::string& worker_id) { actors_[worker_id].faulty = true; }
    const std::vector<std::string>& kills() const { return kills_; }

    long long dispatch_count = 0;
    long long cancelled = 0;

private:
    struct ActorState {
        std::vector<QueueEntry> queue;
        bool faulty = false;
    };
    std::map<std::string, ActorState> actors_;
    std::map<std::string, long long> starts_;
    std::map<ObjectHandle, Result> results_;
    std::vector<std::string> kills_;
    ObjectHandle next_handle_ = 100000;
};

struct PoolHolder {
    std::unique_ptr<ActorPool> pool;
};

// Executes one operation (the part of a fixture line before " => ") against the pool and the fake
// runtime, and returns "<result>" (None or an exception class name).
std::string execute(const std::string& op, PoolHolder& holder, FakeRuntime& runtime, double& clock) {
    const std::vector<std::string> tok = split(op, ' ');
    const std::string& name = tok[0];
    try {
        if (name == "new") {
            const std::size_t slots = static_cast<std::size_t>(parse_int(tok.at(1)));
            const std::size_t batch = static_cast<std::size_t>(parse_int(tok.at(2)));
            PoolParams params;
            params.enable_work_stealing = parse_int(tok.at(3)) != 0;
            params.max_tasks_to_poll_per_chunk = parse_int(tok.at(4));
            params.work_steal_idle_threshold_s = std::atof(tok.at(5).c_str());
            runtime.clear();
            clock = 0.0;
            holder.pool.reset(new ActorPool("pool", slots, batch, params, runtime, [&clock]() { return clock; }));
            return "None";
        }
        ActorPool& pool = *holder.pool;
        if (name == "tick") {
            clock += std::atof(tok.at(1).c_str());
            return "None";
        }
        if (name == "add") {
            Task task;
            task.task_data.push_back(parse_int(tok.at(1)));
            if (task.task_data[0] == 0) {
                throw std::runtime_error("task ids start at 1");
            }
            task.origin_node_id = parse_origin(tok.at(2));
            pool.add_task(task);
            return "None";
        }
        if (name == "slots") {
            pool.set_num_slots_per_actor(static_cast<std::size_t>(parse_int(tok.at(1))));
            return "None";
        }
        if (name == "grow") {
            pool.maybe_increase_slots_per_actor(static_cast<std::size_t>(parse_int(tok.at(1))));
            return "None";
        }
        if (name == "create") {
            WorkerGroupSpec spec;
            spec.id = tok.at(1);
            spec.allocation_nodes.push_back(tok.at(3));
            ActorSpec actor;
            actor.worker_id = tok.at(2);
            actor.node = tok.at(3);
            actor.is_primary = true;
            spec.actors.push_back(actor);
            // Upstream's add_actor_to_create + update: the update runs before the actor's setup calls
            // complete, and the fixture's create then lets the node and actor setup calls complete.
            pool.add_worker_group(spec);
            pool.update();
            pool.actor_setup_completed(tok.at(2));
            return "None";
        }
        if (name == "setup") {
            pool.actor_setup_completed(tok.at(1));
            return "None";
        }
        if (name == "update") {
            pool.update();
            return "None";
        }
        if (name == "resize") {
            pool.maybe_resize_num_slots_per_actor();
            return "None";
        }
        if (name == "process") {
            pool.process_completed_tasks();
            return "None";
        }
        if (name == "schedule") {
            pool.schedule_new_tasks();
            return "None";
        }
        if (name == "steal") {
            pool.work_steal();
            return "None";
        }
        if (name == "start") {
            runtime.start_oldest(tok.at(1), parse_int(tok.at(2)));
            return "None";
        }
        if (name == "complete") {
            const std::vector<ObjectHandle> outputs = parse_outputs(tok.at(4));
            const long long num_returns = tok.size() > 7 ? parse_int(tok.at(7)) : parse_int(tok.at(3));
            runtime.finish(tok.at(1), parse_int(tok.at(2)), outputs, parse_int(tok.at(5)) != 0,
                           parse_int(tok.at(6)) != 0, num_returns);
            return "None";
        }
        if (name == "delete") {
            pool.delete_worker_group(tok.at(1));
            return "None";
        }
        if (name == "drain") {
            Task task;
            while (pool.pop_completed_task(&task)) {
            }
            return "None";
        }
        if (name == "faulty") {
            runtime.set_faulty(tok.at(1));
            return "None";
        }
        throw std::runtime_error("unknown op: " + op);
    } catch (const std::invalid_argument&) {
        return "ValueError";
    } catch (const std::runtime_error&) {
        return "RuntimeError";
    } catch (const std::logic_error&) {
        return "AssertionError";
    }
}

std::size_t replay_fixture(const std::string& path) {
    std::ifstream in(path);
    if (!in) {
        throw std::runtime_error("cannot open fixture: " + path);
    }
    FakeRuntime runtime;
    PoolHolder holder;
    double clock = 0.0;
    std::size_t line_no = 0;
    std::size_t steps = 0;
    std::size_t mismatches = 0;
    std::string line;
    while (std::getline(in, line)) {
        ++line_no;
        if (line.empty() || line[0] == '#') {
            continue;
        }
        const std::size_t sep = line.find(" => ");
        if (sep == std::string::npos) {
            throw std::runtime_error("line " + std::to_string(line_no) + ": missing ' => '");
        }
        const std::string op = line.substr(0, sep);
        const std::string result = execute(op, holder, runtime, clock);
        const std::string actual = op + " => " + result + " | " + format_state(*holder.pool, clock);
        ++steps;
        if (actual != line) {
            if (mismatches < 10) {
                std::cerr << "line " << line_no << " differs\n  expected: " << line << "\n  actual:   " << actual
                          << "\n";
            }
            ++mismatches;
        }
    }
    if (mismatches != 0) {
        throw std::runtime_error(std::to_string(mismatches) + " of " + std::to_string(steps) + " steps differ");
    }
    if (steps < kMinSteps) {
        throw std::runtime_error("fixture has only " + std::to_string(steps) + " steps, expected at least " +
                                 std::to_string(kMinSteps));
    }
    return steps;
}

// ---- deterministic checks ----------------------------------------------------------------------

int g_failures = 0;

void check(bool condition, const std::string& what) {
    if (!condition) {
        std::cerr << "FAIL: " << what << "\n";
        ++g_failures;
    }
}

WorkerGroupSpec one_actor_group(const std::string& id, const std::string& worker_id, const std::string& node) {
    WorkerGroupSpec spec;
    spec.id = id;
    spec.allocation_nodes.push_back(node);
    ActorSpec actor;
    actor.worker_id = worker_id;
    actor.node = node;
    actor.is_primary = true;
    spec.actors.push_back(actor);
    return spec;
}

Task make_task(long long id, const std::string& origin) {
    Task task;
    task.task_data.push_back(id);
    task.origin_node_id = origin.empty() ? NodeId::none() : NodeId::named(origin);
    return task;
}

void run_unit_checks() {
    double clock = 100.0;
    FakeRuntime runtime;
    PoolParams params;
    params.enable_work_stealing = false;
    ActorPool pool("unit", 2, 1, params, runtime, [&clock]() { return clock; });

    // _ReadyActor slots and the idle timestamp (lines 103-138, 869-881).
    pool.add_worker_group(one_actor_group("g1", "w1", "n1"));
    check(pool.num_ready_actors() == 0, "a group waiting for setup has no ready actor");
    pool.actor_setup_completed("w1");
    check(pool.num_ready_actors() == 1, "actor_setup_completed makes the actor ready");
    check(pool.find_ready_actor("w1")->num_slots() == 2, "a ready actor gets slots_per_actor slots");
    check(pool.find_ready_actor("w1")->last_became_idle_time() == clock, "a new actor starts idle now");
    check(pool.find_ready_actor("w1")->num_empty_slots() == 2, "all slots start empty");
    check(pool.has_free_slots(), "has_free_slots is num_empty_slots >= 0");
    const ActorPool& const_pool = pool;
    check(const_pool.find_worker_group("g1")->state() == curator::cosmos_xenna::ray_utils::WorkerGroupState::kReady,
          "a group whose only actor is ready becomes READY (lines 883-896)");

    // maybe_resize_num_slots_per_actor: one slot per call, and lowering throws (lines 130-138).
    pool.set_num_slots_per_actor(4);
    pool.maybe_resize_num_slots_per_actor();
    check(pool.find_ready_actor("w1")->num_slots() == 3, "resize appends one slot per call");
    pool.maybe_resize_num_slots_per_actor();
    check(pool.find_ready_actor("w1")->num_slots() == 4, "the second resize reaches the target");
    pool.maybe_resize_num_slots_per_actor();
    check(pool.find_ready_actor("w1")->num_slots() == 4, "resize at the target does nothing");
    bool threw = false;
    try {
        pool.set_num_slots_per_actor(2);
    } catch (const std::runtime_error&) {
        threw = true;
    }
    check(threw, "set_num_slots_per_actor below the current value throws (lines 633-636)");
    pool.maybe_increase_slots_per_actor(1);
    check(pool.slots_per_actor() == 4, "maybe_increase_slots_per_actor ignores a lower target (lines 638-641)");
    pool.maybe_increase_slots_per_actor(6);
    check(pool.slots_per_actor() == 6, "maybe_increase_slots_per_actor raises the target (lines 638-641)");
}

void run_selection_checks() {
    double clock = 0.0;
    FakeRuntime runtime;
    PoolParams params;
    ActorPool pool("pick", 1, 1, params, runtime, [&clock]() { return clock; });
    // Insertion order: g2 (n1, one used slot), g1 (n1, idle), g3 (n2, idle). Local beats remote, and
    // among local groups the fewest used slots wins (lines 1062-1079).
    pool.add_worker_group(one_actor_group("g2", "w2", "n1"));
    pool.add_worker_group(one_actor_group("g1", "w1", "n1"));
    pool.add_worker_group(one_actor_group("g3", "w3", "n2"));
    pool.actor_setup_completed("w2");
    pool.actor_setup_completed("w1");
    pool.actor_setup_completed("w3");
    pool.schedule_task_on_actor("w2", make_task(90, "n1"));
    pool.add_task(make_task(7, "n1"));
    std::string picked;
    check(pool.pick_worker_group_for_task(make_task(7, "n1"), &picked) && picked == "g1",
          "a local group with the fewest used slots wins (lines 1073-1079)");
    check(pool.task_queue().size() == 1, "picking a group does not consume the task");
    // Fill the two local groups: only the remote group has a free slot left.
    pool.schedule_task_on_actor("w1", make_task(91, "n1"));
    check(pool.pick_worker_group_for_task(make_task(7, "n1"), &picked) && picked == "g3",
          "with the local groups full the remote group is chosen (lines 1073-1079)");
    pool.schedule_task_on_actor("w3", make_task(92, "n1"));
    check(!pool.pick_worker_group_for_task(make_task(8, "n1"), &picked),
          "no group with a free slot returns false (lines 1055-1060)");
    check(pool.find_worker_groups_with_free_slots().empty(), "find_worker_groups_with_free_slots skips full groups");

    // A task without an origin never matches a node, so the first group in insertion order wins a
    // tie (lines 1073-1079, min keeps the first).
    FakeRuntime runtime2;
    ActorPool tie("tie", 1, 1, params, runtime2, [&clock]() { return clock; });
    tie.add_worker_group(one_actor_group("gA", "a", "n9"));
    tie.add_worker_group(one_actor_group("gB", "b", "n9"));
    tie.actor_setup_completed("a");
    tie.actor_setup_completed("b");
    check(tie.pick_worker_group_for_task(make_task(3, ""), &picked) && picked == "gA",
          "equal penalty keys keep insertion order (line 1079)");
    check(tie.pick_worker_group_for_task(make_task(4, "n9"), &picked) && picked == "gA",
          "a local tie also keeps insertion order (line 1079)");
}

void run_steal_checks() {
    double clock = 0.0;
    FakeRuntime runtime;
    PoolParams params;
    params.enable_work_stealing = true;
    params.work_steal_idle_threshold_s = 1.0;
    ActorPool pool("steal", 3, 1, params, runtime, [&clock]() { return clock; });
    pool.add_worker_group(one_actor_group("g1", "w1", "n1"));
    pool.add_worker_group(one_actor_group("g2", "w2", "n2"));
    pool.actor_setup_completed("w1");
    pool.actor_setup_completed("w2");

    // w1 gets two tasks; only the newer one is a steal candidate (lines 1336-1341).
    pool.add_task(make_task(1, "n1"));
    clock = 5.0;
    pool.schedule_new_tasks();
    pool.add_task(make_task(2, "n1"));
    clock = 6.0;
    pool.schedule_new_tasks();
    check(pool.find_ready_actor("w1")->num_used_slots() == 2, "w1 holds both tasks");
    // The most recently scheduled slot belongs to task 2.
    const auto used = pool.find_ready_actor("w1")->used_slot_indices();
    check(used.size() == 2 && pool.find_ready_actor("w1")->slot(used[1]).get_task().task.task_data[0] == 2,
          "the newer task is in the later slot");
    clock = 10.0;
    check(pool.attempt_steal_one_task("w1", "w2"), "a queued task is stolen (lines 1329-1372)");
    check(pool.find_ready_actor("w1")->num_used_slots() == 1, "the donor loses the stolen task");
    check(pool.task_queue().size() == 1 && pool.task_queue().front().task_data[0] == 2,
          "the stolen task goes to the head of the queue (line 1371)");

    // The donor's task that has started cannot be cancelled (lines 1344-1359).
    PoolParams quiet;
    FakeRuntime runtime2;
    ActorPool refused("refused", 3, 1, quiet, runtime2, [&clock]() { return clock; });
    refused.add_worker_group(one_actor_group("g1", "x1", "n1"));
    refused.add_worker_group(one_actor_group("g2", "x2", "n2"));
    refused.actor_setup_completed("x1");
    refused.actor_setup_completed("x2");
    refused.add_task(make_task(1, "n1"));
    refused.add_task(make_task(2, "n1"));
    refused.schedule_new_tasks();
    runtime2.start_oldest("x1", 1);
    runtime2.start_oldest("x1", 2);
    check(!refused.attempt_steal_one_task("x1", "x2"), "a started task is not stolen");
    check(refused.task_queue().empty(), "a refused steal does not requeue anything");

    // A cancel_task exception becomes std::runtime_error (lines 1350-1355).
    runtime2.set_faulty("x1");
    bool threw = false;
    try {
        refused.attempt_steal_one_task("x1", "x2");
    } catch (const std::runtime_error&) {
        threw = true;
    }
    check(threw, "an exception from cancel_task propagates");

    // A donor with no task is refused (line 1329).
    check(!refused.attempt_steal_one_task("x2", "x1"), "a donor with no task is refused");
}

void run_completion_checks() {
    double clock = 0.0;
    FakeRuntime runtime;
    PoolParams params;
    ActorPool pool("done", 1, 2, params, runtime, [&clock]() { return clock; });
    pool.add_worker_group(one_actor_group("g1", "w1", "n1"));
    pool.actor_setup_completed("w1");
    pool.add_task(make_task(1, "n1"));
    pool.schedule_new_tasks();
    runtime.start_oldest("w1", 1);
    check(runtime.dispatch_count == 1, "scheduling calls process_data once (line 1254)");
    // Three output references for a batch size of 2: one dynamically spawned task (lines 1452-1454).
    runtime.finish("w1", 1, std::vector<ObjectHandle>{11, 12, 13}, true, false, 3);
    pool.process_completed_tasks();
    check(pool.num_completed_tasks() == 1, "a finished task counts as completed");
    check(pool.num_dynamically_spawned_tasks() == 1, "num_returns above stage_batch_size counts as dynamic");
    check(pool.completed_tasks().size() == 1, "the output goes to the completed queue (line 1450)");
    check(pool.completed_tasks().front().origin_node_id == NodeId::named("n1"),
          "the completed task carries the actor's node (line 1450)");
    check(pool.task_result_metadatas().size() == 1, "the metadata is kept for the primary actor (line 1444)");
    check(pool.find_ready_actor("w1")->num_used_slots() == 0, "the slot is cleared (line 1458)");
    check(pool.find_ready_actor("w1")->last_became_idle_time() == clock,
          "an actor that emptied becomes idle now (lines 1315-1319)");

    // should_process_further False counts a null task instead (lines 1446-1448).
    pool.add_task(make_task(2, "n1"));
    pool.schedule_new_tasks();
    runtime.start_oldest("w1", 1);
    runtime.finish("w1", 2, std::vector<ObjectHandle>{21}, false, false, 1);
    pool.process_completed_tasks();
    check(pool.num_null_tasks() == 1, "a task with should_process_further False is a null task");
    check(pool.completed_tasks().size() == 1, "a null task is not added to the completed queue");

    // should_restart_worker deletes the group, and its tasks return to the queue (lines 1306-1313).
    pool.add_task(make_task(3, "n1"));
    pool.schedule_new_tasks();
    pool.add_task(make_task(4, "n1"));
    runtime.start_oldest("w1", 3);
    runtime.finish("w1", 3, std::vector<ObjectHandle>{31}, true, true, 1);
    pool.process_completed_tasks();
    check(pool.num_ready_actors() == 0, "a restart request deletes the worker group");
    // The processed slot was cleared before the restart signal, so only the queued task remains.
    check(pool.task_queue().size() == 1 && pool.task_queue().front().task_data[0] == 4,
          "the deleted group's remaining task stays in the queue (lines 1140-1155)");

    // A num_returns mismatch raises ValueError (lines 1436-1440).
    FakeRuntime runtime2;
    ActorPool mismatch("mismatch", 1, 1, params, runtime2, [&clock]() { return clock; });
    mismatch.add_worker_group(one_actor_group("g1", "w1", "n1"));
    mismatch.actor_setup_completed("w1");
    mismatch.add_task(make_task(1, "n1"));
    mismatch.schedule_new_tasks();
    runtime2.start_oldest("w1", 1);
    runtime2.finish("w1", 1, std::vector<ObjectHandle>{1}, true, false, 2);
    bool threw = false;
    try {
        mismatch.process_completed_tasks();
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    check(threw, "a num_returns mismatch is a ValueError");

    // A non-primary actor (rank != 0) does not record the result (is_primary, line 1283).
    FakeRuntime runtime3;
    ActorPool spmd("spmd", 1, 1, params, runtime3, [&clock]() { return clock; });
    WorkerGroupSpec spec;
    spec.id = "g1";
    spec.allocation_nodes.push_back("n1");
    for (int i = 0; i < 2; ++i) {
        ActorSpec actor;
        actor.worker_id = "w" + std::to_string(i + 1);
        actor.node = "n1";
        actor.is_primary = (i == 0);
        spec.actors.push_back(actor);
    }
    spmd.add_worker_group(spec);
    spmd.actor_setup_completed("w1");
    spmd.actor_setup_completed("w2");
    spmd.add_task(make_task(1, "n1"));
    spmd.schedule_new_tasks();
    runtime3.start_oldest("w1", 1);
    runtime3.start_oldest("w2", 1);
    check(runtime3.dispatch_count == 2, "a two-actor group gets one process_data call per actor");
    check(spmd.find_ready_actor("w1")->num_used_slots() == 1 && spmd.find_ready_actor("w2")->num_used_slots() == 1,
          "every actor of the group receives the task (lines 1237-1239)");
    runtime3.finish("w2", 1, std::vector<ObjectHandle>{51}, true, false, 1);
    spmd.process_completed_tasks();
    check(spmd.num_completed_tasks() == 0 && spmd.completed_tasks().empty(),
          "results of a non-primary actor are ignored (line 1443)");

    // Deleting a group requeues its tasks in slot order at the head (lines 1145-1152).
    FakeRuntime runtime4;
    ActorPool deleted("deleted", 2, 1, params, runtime4, [&clock]() { return clock; });
    deleted.add_worker_group(one_actor_group("g1", "w1", "n1"));
    deleted.actor_setup_completed("w1");
    deleted.add_task(make_task(1, "n1"));
    deleted.add_task(make_task(2, "n1"));
    deleted.schedule_new_tasks();
    runtime4.start_oldest("w1", 1);
    runtime4.start_oldest("w1", 2);
    deleted.delete_worker_group("g1");
    const std::deque<Task>& queue = deleted.task_queue();
    check(queue.size() == 2 && queue[0].task_data[0] == 2 && queue[1].task_data[0] == 1,
          "deletion appendlefts slot 0 then slot 1, so slot 1's task is the head (lines 1145-1150)");
    check(runtime4.kills().size() == 1 && runtime4.kills()[0] == "w1", "deletion kills the actor (line 1153)");
    check(deleted.num_ready_actors() == 0, "deletion removes the ready actor");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <cosmos_actor_pool_fixture.txt>\n";
        return 2;
    }
    std::size_t steps = 0;
    try {
        steps = replay_fixture(argv[1]);
    } catch (const std::exception& error) {
        std::cerr << "fixture replay failed: " << error.what() << "\n";
        return 1;
    }
    run_unit_checks();
    run_selection_checks();
    run_steal_checks();
    run_completion_checks();
    if (g_failures != 0) {
        std::cerr << g_failures << " checks failed\n";
        return 1;
    }
    std::cout << "cosmos_xenna actor_pool: " << steps << " fixture steps replayed, all identical; checks passed\n";
    return 0;
}
