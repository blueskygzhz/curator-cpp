// Tests for the SPMD branch of the C++ port of the upstream cosmos-xenna 0.2.0 ActorPool
// (cosmos_xenna/ray_utils/actor_pool.py). Two parts:
//
//  1. A replay of tests/fixtures/cosmos_spmd_fixture.txt, generated from the upstream Python code by
//     tools/fixtures/cosmos_spmd/gen_fixture.py. Every fixture line is "<op> => <result> | <state>"; the replay
//     executes <op> on the C++ pool, rebuilds the whole line with the same formatting and requires it to match the
//     fixture byte for byte, step by step.
//  2. Deterministic checks for rules the fixture cannot isolate (the retry limit of the rendezvous, the
//     port-registry details, a shared registry, the delete of an SPMD group, the zero-GPU group). Each check names
//     the upstream lines it covers.
//
// Usage: curator-cosmos-xenna-spmd-tests <path to cosmos_spmd_fixture.txt>

#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"

#include <algorithm>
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
using curator::cosmos_xenna::ray_utils::ActorHandle;
using curator::cosmos_xenna::ray_utils::ActorPool;
using curator::cosmos_xenna::ray_utils::ActorRuntime;
using curator::cosmos_xenna::ray_utils::ActorSpec;
using curator::cosmos_xenna::ray_utils::ClusterPortRegistry;
using curator::cosmos_xenna::ray_utils::Clock;
using curator::cosmos_xenna::ray_utils::NcclRendevousParams;
using curator::cosmos_xenna::ray_utils::PendingActor;
using curator::cosmos_xenna::ray_utils::PoolParams;
using curator::cosmos_xenna::ray_utils::ReadyActor;
using curator::cosmos_xenna::ray_utils::Task;
using curator::cosmos_xenna::ray_utils::TaskResult;
using curator::cosmos_xenna::ray_utils::TaskResultMetadata;
using curator::cosmos_xenna::ray_utils::WorkerGroupSpec;
using curator::cosmos_xenna::ray_utils::WorkerGroupState;

// The fixture has at least this many operations (the generator's MIN_STEPS).
constexpr std::size_t kMinSteps = 300;

// The fixture's cluster: node number of each node (the port and address stand-ins, see the generator's docstring).
long long node_number(const std::string& node) {
    if (node == "n1") {
        return 1;
    }
    if (node == "n2") {
        return 2;
    }
    throw std::invalid_argument("unknown node " + node);
}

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

// <outputs> is '-' or '<i>+<j>'. Outputs are stored as -i, so format_refs can tell them from inputs.
std::vector<ObjectHandle> parse_outputs(const std::string& token) {
    std::vector<ObjectHandle> out;
    if (token == "-") {
        return out;
    }
    for (const std::string& item : split(token, '+')) {
        out.push_back(-parse_int(item));
    }
    return out;
}

// A reference prints as its label: a task input is t<i>, a task output is o<i>.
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

// <placement> is '<node>:<gpu index>.<gpu index>...' per allocation, joined by '+' (the generator's placement text).
WorkerGroupSpec parse_placement(const std::string& id, const std::string& placement) {
    WorkerGroupSpec spec;
    spec.id = id;
    for (const std::string& part : split(placement, '+')) {
        const std::size_t colon = part.find(':');
        if (colon == std::string::npos) {
            throw std::runtime_error("bad placement: " + placement);
        }
        spec.allocation_nodes.push_back(part.substr(0, colon));
        std::vector<std::size_t> gpus;
        for (const std::string& index : split(part.substr(colon + 1), '.')) {
            gpus.push_back(static_cast<std::size_t>(parse_int(index)));
        }
        spec.allocation_gpu_indices.push_back(gpus);
    }
    return spec;
}

// The sorted "K=V;K=V" text of an actor's environment (the generator's env_text).
std::string env_text(const std::map<std::string, std::string>& env_vars) {
    std::string out;
    for (const auto& entry : env_vars) {  // std::map is sorted by key
        if (!out.empty()) {
            out += ";";
        }
        out += entry.first + "=" + entry.second;
    }
    return out;
}

// The fixture's <state> (see the generator's docstring), for a pool and the actors created by this operation.
std::string format_state(const ActorPool& pool, double clock, const std::vector<std::string>& created,
                         const std::map<std::string, std::map<std::string, std::string>>& envs) {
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
        std::vector<std::string> ids;
        for (const ActorSpec& actor : group.actors()) {
            ids.push_back(actor.worker_id);
        }
        std::sort(ids.begin(), ids.end());
        std::string actors;
        for (const std::string& id : ids) {
            if (!actors.empty()) {
                actors += "|";
            }
            actors += id;
        }
        groups += group.id() + ":" + (group.state() == WorkerGroupState::kReady ? "READY" : "WAITING") + ":" + actors;
    }
    std::string actors;
    for (const ReadyActor& actor : pool.ready_actors()) {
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
    std::string nodes;
    for (const std::string& node : pool.nodes_with_completed_setups()) {
        if (!nodes.empty()) {
            nodes += ",";
        }
        nodes += node;
    }
    std::string pending_nodes;
    for (const auto& entry : pool.pending_node_actors()) {
        if (!pending_nodes.empty()) {
            pending_nodes += ",";
        }
        pending_nodes += entry.first + ":" + entry.second.spec.worker_id;
    }
    std::string waiting;
    for (const auto& entry : pool.actors_waiting_for_node_setup()) {
        if (!waiting.empty()) {
            waiting += ",";
        }
        std::string workers;
        for (const PendingActor& actor : entry.second) {
            if (!workers.empty()) {
                workers += "|";
            }
            workers += actor.spec.worker_id;
        }
        waiting += entry.first + ":" + workers;
    }
    std::string pending_actors;
    for (const PendingActor& actor : pool.pending_actors()) {
        if (!pending_actors.empty()) {
            pending_actors += ",";
        }
        pending_actors += actor.spec.worker_id + "@" + actor.spec.node;
    }
    std::string to_create;
    for (const auto& spec : pool.worker_groups_to_create()) {
        if (!to_create.empty()) {
            to_create += ",";
        }
        to_create += spec.id;
    }
    std::string to_delete;
    for (const std::string& id : pool.worker_groups_to_delete()) {
        if (!to_delete.empty()) {
            to_delete += ",";
        }
        to_delete += id;
    }
    std::string ports;
    for (const auto& node : pool.cluster_port_registry().nodes()) {
        if (!ports.empty()) {
            ports += ",";
        }
        ports += node.first + ":";
        bool first = true;
        for (long long port : node.second.get_used_ports()) {
            ports += (first ? "" : "|") + std::to_string(port);
            first = false;
        }
    }
    std::vector<std::string> sorted_created = created;
    std::sort(sorted_created.begin(), sorted_created.end());
    std::string env;
    for (const std::string& worker : sorted_created) {
        if (!env.empty()) {
            env += ",";
        }
        env += worker + ":" + env_text(envs.at(worker));
    }
    std::string out = "t=" + std::to_string(static_cast<long long>(clock * 1000.0 + 0.5)) + " q=[" + queued +
                      "] done=[" + done + "] null=" + std::to_string(pool.num_null_tasks()) +
                      " comp=" + std::to_string(pool.num_completed_tasks()) +
                      " dyn=" + std::to_string(pool.num_dynamically_spawned_tasks()) +
                      " meta=" + std::to_string(pool.task_result_metadatas().size()) + " ";
    out += "slots=" + std::to_string(pool.slots_per_actor()) + " used=" + std::to_string(pool.num_used_slots()) +
           " empty=" + std::to_string(pool.num_empty_slots()) + " ready=" + std::to_string(pool.num_ready_actors()) +
           " running=" + std::to_string(pool.num_running_actors()) + " idle=" + std::to_string(pool.num_idle_actors()) +
           " free=" + (pool.has_free_slots() ? "1" : "0") + " work=" + (pool.has_work_or_completed() ? "1" : "0") +
           " pend=" + std::to_string(pool.num_pending_actors()) + " actors=" + std::to_string(pool.num_actors()) +
           " tried=" + std::to_string(pool.num_actors_tried_to_start()) +
           " failed=" + std::to_string(pool.num_actors_failed_to_start()) + " nodes=[" + nodes + "] pn=[" +
           pending_nodes + "] wn=[" + waiting + "] pa=[" + pending_actors + "] tc=[" + to_create + "] td=[" +
           to_delete + "] wg=[" + groups + "] r=[" + actors + "] ports=[" + ports + "] env=[" + env + "]";
    return out;
}

// ---- the Ray side of the scheduling logic: actors, an object store and a driver ----------------

// Stands in for the StageWorker actors and the two host calls of the rendezvous. A process_data call queues a task on
// the actor; the driver starts it (FIFO) and completes it with a result.
class FakeRuntime : public ActorRuntime {
public:
    void clear() {
        actors_.clear();
        starts_.clear();  // each actor counts its own starts from 1 (a new actor in the upstream fixture)
        results_.clear();
        setups_.clear();
        handle_worker_.clear();
        envs_.clear();
        created_.clear();
        kills_.clear();
        picks_ = 0;
        pick_calls_ = 0;
        next_handle_ = 100000;
    }

    // Creation with the environment the pool built (actor_pool.py 704-707 and 715).
    ActorHandle create_actor_with_env(const std::string& worker_id, const std::string& node,
                                      const std::map<std::string, std::string>& env_vars) override {
        (void)node;
        const ActorHandle handle = ++next_handle_;
        handle_worker_[handle] = worker_id;
        envs_[worker_id] = env_vars;
        created_.push_back(worker_id);
        return handle;
    }

    ActorHandle create_actor(const std::string& worker_id, const std::string& node) override {
        return create_actor_with_env(worker_id, node, std::map<std::string, std::string>());
    }

    // The two host calls of _get_rendevous_params_for_node. The first one starts a rendezvous call, so the pick
    // count restarts there (the generator's stand-ins do the same).
    std::string get_node_ip_address(const std::string& node_id) override {
        picks_ = 0;
        return "10.0.0." + std::to_string(node_number(node_id));
    }

    long long pick_unused_port(const std::string& node_id) override {
        ++picks_;
        ++pick_calls_;
        return 20000 + 100 * node_number(node_id) + picks_;
    }

    ObjectHandle setup_on_node(ActorHandle actor) override { return new_setup_call(actor); }

    ObjectHandle setup(ActorHandle actor) override { return new_setup_call(actor); }

    void get_setup(ObjectHandle setup_ref) override {
        const std::map<ObjectHandle, SetupCall>::const_iterator it = setups_.find(setup_ref);
        if (it == setups_.end() || !it->second.done) {
            throw std::logic_error("get_setup on an unfinished reference");
        }
        if (it->second.failed) {
            throw std::runtime_error("setup failed on " + it->second.worker_id);
        }
    }

    ObjectHandle process_data(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) override {
        (void)data_refs;
        Entry entry;
        entry.dynamic_ref = ++next_handle_;
        actors_[worker_id].queue.push_back(entry);
        return entry.dynamic_ref;
    }

    bool cancel_task(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) override {
        (void)worker_id;
        (void)data_refs;
        return false;  // no work stealing in the SPMD fixture
    }

    std::vector<ObjectHandle> wait_ready(const std::vector<ObjectHandle>& object_refs) override {
        std::vector<ObjectHandle> ready;
        for (ObjectHandle ref : object_refs) {
            const std::map<ObjectHandle, Result>::const_iterator result = results_.find(ref);
            if (result != results_.end() && result->second.done) {
                ready.push_back(ref);
                continue;
            }
            const std::map<ObjectHandle, SetupCall>::const_iterator setup = setups_.find(ref);
            if (setup != setups_.end() && setup->second.done) {
                ready.push_back(ref);
            }
        }
        return ready;
    }

    void cancel_object(const std::vector<ObjectHandle>& object_refs) override { (void)object_refs; }

    TaskResult get_result(ObjectHandle dynamic_ref) override {
        const std::map<ObjectHandle, Result>::const_iterator it = results_.find(dynamic_ref);
        if (it == results_.end() || !it->second.done) {
            throw std::logic_error("get_result on an unfinished reference");
        }
        return it->second.value;
    }

    void kill(const std::string& worker_id) override {
        kills_.push_back(worker_id);
        actors_[worker_id].queue.clear();  // a killed actor never finishes its queued tasks
    }

    // Driver side (Ray), not part of the pool. Tasks start in queue order; the id is the actor's start count.
    void start_oldest(const std::string& worker_id) {
        std::vector<Entry>& queue = actors_[worker_id].queue;
        for (Entry& entry : queue) {
            if (!entry.started && !entry.done) {
                entry.started = true;
                entry.task_id = ++starts_[worker_id];
                return;
            }
        }
        throw std::runtime_error("worker " + worker_id + " has no queued task to start");
    }

    void finish(const std::string& worker_id, long long task_id, const std::vector<ObjectHandle>& outputs,
                bool further) {
        std::vector<Entry>& queue = actors_[worker_id].queue;
        for (Entry& entry : queue) {
            if (entry.started && entry.task_id == task_id) {
                Result& result = results_[entry.dynamic_ref];
                result.done = true;
                result.value.metadata.failure_info.should_process_further = further;
                result.value.metadata.failure_info.should_restart_worker = false;
                result.value.metadata.num_returns = outputs.size();
                result.value.out_data = outputs;
                entry.done = true;
                return;
            }
        }
        throw std::runtime_error("task " + std::to_string(task_id) + " is not running on " + worker_id);
    }

    // The Ray side completes a setup call of the pool (the node setup call when node is true).
    void complete_setup(ObjectHandle ref, bool failed) {
        SetupCall& call = setups_.at(ref);
        if (!call.done) {
            call.done = true;
            call.failed = failed;
        }
    }

    void begin_op() { created_.clear(); }
    const std::vector<std::string>& created() const { return created_; }
    const std::map<std::string, std::string>& env_of(const std::string& worker_id) const {
        return envs_.at(worker_id);
    }
    const std::map<std::string, std::map<std::string, std::string>>& envs() const { return envs_; }
    const std::vector<std::string>& kills() const { return kills_; }
    long long pick_calls() const { return pick_calls_; }

private:
    struct Entry {
        long long task_id = 0;
        bool started = false;
        bool done = false;
        ObjectHandle dynamic_ref = 0;
    };
    struct ActorState {
        std::vector<Entry> queue;
    };
    struct Result {
        bool done = false;
        TaskResult value;
    };
    struct SetupCall {
        std::string worker_id;
        bool done = false;
        bool failed = false;
    };

    ObjectHandle new_setup_call(ActorHandle actor) {
        SetupCall call;
        call.worker_id = handle_worker_.at(actor);
        const ObjectHandle ref = ++next_handle_;
        setups_[ref] = call;  // a setup call completes only when the driver says so
        return ref;
    }

    std::map<std::string, ActorState> actors_;
    std::map<std::string, long long> starts_;
    std::map<ObjectHandle, Result> results_;
    std::map<ObjectHandle, SetupCall> setups_;
    std::map<ActorHandle, std::string> handle_worker_;
    std::map<std::string, std::map<std::string, std::string>> envs_;
    std::vector<std::string> created_;
    std::vector<std::string> kills_;
    long long picks_ = 0;
    long long pick_calls_ = 0;
    ObjectHandle next_handle_ = 100000;
};

// The driver side of one worker's setup (the fixture's setup and setupfail ops): the node setup call completes first
// when the worker runs it (the pool checks node setups), then the actor setup call when the worker is pending.
void finish_setup(ActorPool& pool, FakeRuntime& runtime, const std::string& worker_id, bool node_fails,
                  bool setup_fails) {
    for (const auto& entry : pool.pending_node_actors()) {
        if (entry.second.spec.worker_id == worker_id) {
            runtime.complete_setup(entry.second.setup_call_ref, node_fails);
            pool.check_pending_node_setup_actors();
            break;
        }
    }
    for (const PendingActor& actor : pool.pending_actors()) {
        if (actor.spec.worker_id == worker_id) {
            runtime.complete_setup(actor.setup_call_ref, setup_fails);
            pool.move_pending_actors_to_ready();
            break;
        }
    }
}

struct PoolHolder {
    std::unique_ptr<ActorPool> pool;
};

// Executes one operation (the part of a fixture line before " => ") against the pool and the fake runtime, and
// returns "<result>" (None or an exception class name).
std::string execute(const std::string& op, PoolHolder& holder, FakeRuntime& runtime, double& clock) {
    const std::vector<std::string> tok = split(op, ' ');
    const std::string& name = tok[0];
    runtime.begin_op();
    try {
        if (name == "new") {
            PoolParams params;
            params.is_spmd = true;
            params.enable_work_stealing = false;
            params.max_tasks_to_poll_per_chunk = parse_int(tok.at(3));
            params.worker_max_lifetime_m = parse_int(tok.at(4));
            params.worker_restart_interval_m = parse_int(tok.at(5));
            runtime.clear();
            clock = 0.0;
            holder.pool.reset(new ActorPool("pool", static_cast<std::size_t>(parse_int(tok.at(1))),
                                            static_cast<std::size_t>(parse_int(tok.at(2))), params, runtime,
                                            [&clock]() { return clock; }));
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
            task.origin_node_id = tok.at(2) == "-" ? NodeId::none() : NodeId::named(tok.at(2));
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
            pool.add_worker_group(parse_placement(tok.at(1), tok.at(2)));
            pool.update();
            return "None";
        }
        if (name == "request") {
            pool.add_actor_to_create(parse_placement(tok.at(1), tok.at(2)));
            return "None";
        }
        if (name == "rmreq") {
            pool.add_actor_to_delete(tok.at(1));
            pool.update();
            return "None";
        }
        if (name == "delete") {
            pool.delete_worker_group(tok.at(1));
            return "None";
        }
        if (name == "setup") {
            finish_setup(pool, runtime, tok.at(1), false, false);
            return "None";
        }
        if (name == "setupfail") {
            // setupfail <worker> node|setup: the named call fails.
            finish_setup(pool, runtime, tok.at(1), tok.at(2) == "node", tok.at(2) == "setup");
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
        if (name == "start") {
            runtime.start_oldest(tok.at(1));
            return "None";
        }
        if (name == "complete") {
            runtime.finish(tok.at(1), parse_int(tok.at(2)), parse_outputs(tok.at(4)), parse_int(tok.at(5)) != 0);
            return "None";
        }
        if (name == "drain") {
            Task task;
            while (pool.pop_completed_task(&task)) {
            }
            return "None";
        }
        if (name == "mismatch") {
            // _create_actor_for_worker_group(group, allocation with two GPUs, 0, 2) (lines 691-694): one allocation.
            const WorkerGroupSpec probe = parse_placement("probe", tok.at(1));
            ActorSpec actor;
            actor.node = probe.allocation_nodes.front();
            actor.gpu_indices = probe.allocation_gpu_indices.front();
            actor.has_rank = true;
            actor.rank = 0;
            actor.world_size = 2;
            actor.has_rendezvous = true;
            actor.rendezvous.master_addr = "10.0.0.9";
            actor.rendezvous.master_port = 29500;
            pool.create_actor_for_worker_group("probe", &actor);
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
        const std::string actual = op + " => " + result + " | " +
                                   format_state(*holder.pool, clock, runtime.created(), runtime.envs());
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

// The public const lookup (a non-const pool would pick the private overload).
const curator::cosmos_xenna::ray_utils::WorkerGroup* group_of(const ActorPool& pool, const std::string& id) {
    return pool.find_worker_group(id);
}

void check(bool condition, const std::string& what) {
    if (!condition) {
        std::cerr << "FAIL: " << what << "\n";
        ++g_failures;
    }
}

// Runs fn and reports whether it threw an exception of type E.
template <typename E, typename Fn>
bool throws(Fn fn) {
    try {
        fn();
    } catch (const E&) {
        return true;
    } catch (...) {
        return false;
    }
    return false;
}

// Makes an SPMD pool on a fresh runtime. The clock is a fixed value unless the caller moves it.
struct SpmdPool {
    FakeRuntime runtime;
    double clock = 0.0;
    std::unique_ptr<ActorPool> pool;

    explicit SpmdPool(long long lifetime_m = 0, bool spmd = true) {
        PoolParams params;
        params.is_spmd = spmd;
        params.worker_max_lifetime_m = lifetime_m;
        params.worker_restart_interval_m = 1;
        pool.reset(new ActorPool("spmd", 2, 1, params, runtime, [this]() { return clock; }));
    }
};

void run_registry_checks() {
    // _NodePortRegistry (lines 320-346) and ClusterPortRegistry (lines 349-364).
    ClusterPortRegistry registry;
    check(registry.get_used_ports_for_node("n1").empty(), "an unknown node has no used ports (line 363)");
    check(registry.nodes().empty(), "a lookup does not create a node entry (line 362)");
    registry.clear_port("n1", "g1");
    check(registry.nodes().empty(), "clearing an unknown node does nothing (lines 357-358)");
    registry.register_port("n1", "g1", 20101);
    registry.register_port("n1", "g1", 20102);
    registry.register_port("n1", "g2", 20103);
    registry.register_port("n2", "g1", 20201);
    const std::set<long long> n1 = registry.get_used_ports_for_node("n1");
    check(n1 == std::set<long long>({20101, 20102, 20103}), "ports are kept per node (lines 353-354)");
    registry.clear_port("n1", "g1");
    check(registry.get_used_ports_for_node("n1") == std::set<long long>({20103}),
          "clear_port releases the ports of one group only (lines 336-338)");
    check(registry.get_used_ports_for_node("n2") == std::set<long long>({20201}),
          "clear_port is per node (lines 356-358)");
    check(registry.nodes().count("n1") == 1, "a node keeps its entry after its ports are released (line 349)");

    // A port registered again by another group is owned by the new one; clearing the old owner still releases it,
    // because upstream pops the port from the node's map whoever owns it (lines 328, 337-338).
    registry.register_port("n2", "g3", 20201);
    registry.clear_port("n2", "g1");
    check(registry.get_used_ports_for_node("n2").empty(),
          "clearing the old owner releases a port the new owner registered (lines 337-338)");
}

void run_rendezvous_checks() {
    // _get_rendevous_params_for_node (lines 368-391): the first free port of at most 100 picks.
    FakeRuntime runtime;
    const std::set<long long> used = {20101, 20102};
    const NcclRendevousParams params = runtime.pick_rendezvous("n1", used);
    check(params.master_addr == "10.0.0.1" && params.master_port == 20103,
          "the first pick that is not in use is returned (lines 389-390)");
    check(runtime.pick_calls() == 3, "each skipped port is a pick (line 388)");

    // All 100 picks used: RuntimeError (line 391).
    class AllUsed : public FakeRuntime {
    public:
        long long pick_unused_port(const std::string& node_id) override {
            ++calls;
            return FakeRuntime::pick_unused_port(node_id);
        }
        long long calls = 0;
    };
    AllUsed exhausted;
    std::set<long long> every;
    for (long long port = 20101; port <= 20200; ++port) {
        every.insert(port);
    }
    bool threw = false;
    try {
        exhausted.pick_rendezvous("n1", every);
    } catch (const std::runtime_error& error) {
        threw = std::string(error.what()) == "Unable to find available port for NCCL rendezvous on node n1";
    }
    check(threw, "100 picks that are all in use raise RuntimeError with upstream's message (line 391)");
    check(exhausted.calls == 100, "the rendezvous makes exactly 100 picks (line 387)");

    // A runtime that does not place SPMD groups throws, rather than inventing an address.
    class NoPlacement : public ActorRuntime {
    public:
        ActorHandle create_actor(const std::string&, const std::string&) override { return 1; }
        ObjectHandle setup_on_node(ActorHandle) override { return 1; }
        ObjectHandle setup(ActorHandle) override { return 1; }
        void get_setup(ObjectHandle) override {}
        ObjectHandle process_data(const std::string&, const std::vector<ObjectHandle>&) override { return 1; }
        bool cancel_task(const std::string&, const std::vector<ObjectHandle>&) override { return false; }
        std::vector<ObjectHandle> wait_ready(const std::vector<ObjectHandle>& refs) override { return refs; }
        void cancel_object(const std::vector<ObjectHandle>&) override {}
        TaskResult get_result(ObjectHandle) override { return TaskResult(); }
        void kill(const std::string&) override {}
    };
    NoPlacement none;
    check(throws<std::runtime_error>([&] { none.pick_rendezvous("n1", std::set<long long>()); }),
          "a runtime without node IP and port primitives cannot place an SPMD group");
}

void run_spmd_group_checks() {
    // A group with two allocations (node n1: GPUs 0 and 1; node n2: GPU 4). Three actors: rank 0, 1, 2 (the split
    // order, lines 790-800), local_rank = GPU index, world_size 3, one rendezvous on the first allocation's node
    // (lines 766-776).
    SpmdPool spmd;
    spmd.pool->add_worker_group(parse_placement("g1", "n1:0.1+n2:4"));
    const std::vector<std::string> created = spmd.runtime.created();
    check(created == std::vector<std::string>({"spmd-1", "spmd-2", "spmd-3"}),
          "one actor per GPU, named in split order (lines 790-800)");
    const std::map<std::string, std::string>& env = spmd.runtime.env_of("spmd-2");
    check(env.count("CUDA_VISIBLE_DEVICES") == 0, "an SPMD actor gets no CUDA_VISIBLE_DEVICES (lines 673, 700)");
    check(env.at("RANK") == "1" && env.at("WORLD_SIZE") == "3" && env.at("LOCAL_RANK") == "1" &&
              env.at("MASTER_ADDR") == "10.0.0.1" && env.at("MASTER_PORT") == "20101" && env.size() == 5,
          "the env vars are the distributed execution params of the actor (lines 704-707)");
    check(spmd.runtime.env_of("spmd-3").at("LOCAL_RANK") == "4" && spmd.runtime.env_of("spmd-3").at("RANK") == "2",
          "local_rank is the GPU index of the actor's allocation (line 686)");
    // Node setup: the first actor on each node runs setup_on_node; spmd-2 waits behind spmd-1 (lines 735-740).
    const auto& pending = spmd.pool->pending_node_actors();
    check(pending.size() == 2 && pending[0].first == "n1" && pending[0].second.spec.worker_id == "spmd-1" &&
              pending[0].second.spec.is_primary && pending[1].first == "n2" &&
              pending[1].second.spec.worker_id == "spmd-3" && !pending[1].second.spec.is_primary,
          "the node setups are rank 0 on n1 and rank 2 on n2; only rank 0 is primary (line 1283)");
    check(spmd.pool->actors_waiting_for_node_setup().size() == 1 &&
              spmd.pool->actors_waiting_for_node_setup()[0].second[0].spec.worker_id == "spmd-2",
          "rank 1 waits for the n1 node setup (lines 735-737)");
    check(group_of(*spmd.pool, "g1")->primary_node_id() == "n1", "the primary node is the first allocation's");

    // Lowest-level checks on the primary rule: a rank above 0 is not primary (line 1283).
    ActorSpec rank2;
    rank2.node = "n2";
    rank2.gpu_indices = {5};
    rank2.has_rank = true;
    rank2.rank = 2;
    rank2.world_size = 3;
    rank2.has_rendezvous = true;
    rank2.rendezvous.master_addr = "10.0.0.1";
    rank2.rendezvous.master_port = 20101;
    spmd.pool->create_actor_for_worker_group("spmd-extra", &rank2);
    check(!rank2.is_primary && rank2.local_rank == 5, "a rank above 0 is not primary, and local_rank is its GPU");
    check(rank2.worker_id == "spmd-4", "an extra actor is named by the pool's counter (line 669)");
}

void run_spmd_error_checks() {
    // The one-GPU check (lines 691-694): the pool's split never gives two GPUs, so the check is driven directly.
    SpmdPool spmd;
    ActorSpec two_gpus;
    two_gpus.node = "n1";
    two_gpus.gpu_indices = {0, 1};
    two_gpus.has_rank = true;
    two_gpus.rank = 0;
    two_gpus.world_size = 2;
    two_gpus.has_rendezvous = true;
    two_gpus.rendezvous.master_addr = "10.0.0.1";
    two_gpus.rendezvous.master_port = 20101;
    std::string message;
    try {
        spmd.pool->create_actor_for_worker_group("g9", &two_gpus);
    } catch (const std::runtime_error& error) {
        message = error.what();
    }
    check(message.find("SPMD actor pool should have exactly one GPU allocation per actor") == 0,
          "two GPUs for one SPMD actor raise RuntimeError with upstream's message (lines 691-694)");
    check(spmd.runtime.created().empty(), "the error is raised before the actor is created (line 692)");
    check(two_gpus.worker_id == "spmd-1", "the worker id is made before the check (line 669)");

    // An SPMD group takes allocations, not actors (the port's contract, see add_worker_group).
    WorkerGroupSpec with_actors = parse_placement("g2", "n1:0.1");
    ActorSpec actor;
    actor.worker_id = "x";
    with_actors.actors.push_back(actor);
    check(throws<std::invalid_argument>([&] { spmd.pool->add_worker_group(with_actors); }),
          "an SPMD group with actors is rejected");

    // A group with no GPU makes no actors (upstream's split is empty), but its rendezvous is still registered
    // (lines 780-781).
    WorkerGroupSpec no_gpu;
    no_gpu.id = "g3";
    no_gpu.allocation_nodes.push_back("n2");
    spmd.pool->add_worker_group(no_gpu);
    check(group_of(*spmd.pool, "g3") != nullptr && group_of(*spmd.pool, "g3")->actors().empty(),
          "an SPMD group without GPUs has no actors");
    check(spmd.pool->cluster_port_registry().get_used_ports_for_node("n2").count(20201) == 1,
          "the rendezvous of a group without GPUs is still registered (lines 780-781, 776)");
}

void run_delete_and_restart_checks() {
    // Deleting an SPMD group releases its port on the primary node (lines 1109-1110).
    SpmdPool spmd;
    spmd.pool->add_worker_group(parse_placement("g1", "n1:0.1+n2:4"));
    spmd.pool->add_worker_group(parse_placement("g2", "n2:0.1"));
    check(spmd.pool->cluster_port_registry().get_used_ports_for_node("n1") == std::set<long long>({20101}) &&
              spmd.pool->cluster_port_registry().get_used_ports_for_node("n2") == std::set<long long>({20201}),
          "each group registers its rendezvous port on its primary node");
    spmd.pool->delete_worker_group("g1");
    check(spmd.pool->cluster_port_registry().get_used_ports_for_node("n1").empty(),
          "deleting an SPMD group releases its port on the primary node (lines 1109-1110)");
    check(spmd.pool->cluster_port_registry().get_used_ports_for_node("n2") == std::set<long long>({20201}),
          "deleting a group keeps the other groups' ports");
    spmd.pool->add_worker_group(parse_placement("g1", "n1:0.1+n2:4"));
    check(spmd.pool->cluster_port_registry().get_used_ports_for_node("n1") == std::set<long long>({20101}),
          "a released port is picked again by the next rendezvous (lines 389-390)");

    // The pool's registry can be shared with another pool of the cluster.
    auto shared = std::make_shared<ClusterPortRegistry>();
    FakeRuntime rt_a;
    FakeRuntime rt_b;
    PoolParams params;
    params.is_spmd = true;
    ActorPool pool_a("a", 1, 1, params, rt_a);
    ActorPool pool_b("b", 1, 1, params, rt_b);
    pool_a.set_cluster_port_registry(shared);
    pool_b.set_cluster_port_registry(shared);
    pool_a.add_worker_group(parse_placement("ga", "n1:0.1"));
    pool_b.add_worker_group(parse_placement("gb", "n1:0.1"));
    check(shared->get_used_ports_for_node("n1") == std::set<long long>({20101, 20102}),
          "two pools of one cluster share the port registry (line 446)");

    // The lifetime restart is disabled for SPMD pools (lines 987-989), even when a long-running actor is due.
    double clock = 0.0;
    PoolParams lifetime;
    lifetime.is_spmd = true;
    lifetime.worker_max_lifetime_m = 1;
    lifetime.worker_restart_interval_m = 1;
    FakeRuntime rt_life;
    ActorPool life("life", 1, 1, lifetime, rt_life, [&clock]() { return clock; });
    life.add_worker_group(parse_placement("gl", "n1:0.1"));
    finish_setup(life, rt_life, "life-1", false, false);  // node setup, then the actor setup (ready)
    finish_setup(life, rt_life, "life-2", false, false);
    check(life.num_ready_actors() == 2, "the SPMD actors are ready after their setups");
    clock = 61.0;
    life.maybe_restart_long_running_actor();
    check(life.worker_groups().size() == 1 && group_of(life, "gl")->actors()[0].worker_id == "life-1",
          "an SPMD pool does not restart a long-running actor (lines 987-989)");

    // The same group in a non-SPMD pool is restarted (line 988 is the SPMD check only).
    PoolParams plain = lifetime;
    plain.is_spmd = false;
    FakeRuntime rt_plain;
    ActorPool plain_pool("plain", 1, 1, plain, rt_plain, [&clock]() { return clock; });
    WorkerGroupSpec single;
    single.id = "gp";
    single.allocation_nodes.push_back("n1");
    ActorSpec member;
    member.worker_id = "plain-x";
    member.node = "n1";
    single.actors.push_back(member);
    plain_pool.add_worker_group(single);
    finish_setup(plain_pool, rt_plain, "plain-x", false, false);
    clock = 122.0;
    plain_pool.maybe_restart_long_running_actor();
    check(plain_pool.pending_actors().size() == 1, "a non-SPMD pool still restarts it (lines 1019-1022)");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <cosmos_spmd_fixture.txt>\n";
        return 2;
    }
    std::size_t steps = 0;
    try {
        steps = replay_fixture(argv[1]);
    } catch (const std::exception& error) {
        std::cerr << "fixture replay failed: " << error.what() << "\n";
        return 1;
    }
    run_registry_checks();
    run_rendezvous_checks();
    run_spmd_group_checks();
    run_spmd_error_checks();
    run_delete_and_restart_checks();
    if (g_failures != 0) {
        std::cerr << g_failures << " checks failed\n";
        return 1;
    }
    std::cout << "cosmos_xenna spmd: " << steps << " fixture steps replayed, all identical; checks passed\n";
    return 0;
}
