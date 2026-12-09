// Replays tests/fixtures/cosmos_autoscaler_fixture.txt against the C++ glue layer (streaming_autoscaler.h). The
// fixture comes from tools/fixtures/cosmos_autoscaler/gen_fixture.py, which runs the upstream cosmos-xenna 0.2.0
// Autoscaler. The replay walks the fixture line by line:
//   * an input line (CLUSTER, NODE, STAGE, GROUP, ROUND, TASK, ...) is parsed, the C++ objects are built from it,
//     and the line is rebuilt from the parsed values and compared with the fixture;
//   * an output line (PROBLEM, STATE, APPLY, SOLUTION, CREATE, ...) is computed by the C++ code, and the computed
//     text must equal the next fixture line.
// Every compared line must match byte for byte. The shape of a case is therefore fixed by the fixture: a line
// the C++ does not produce, or one it produces early, is a mismatch.
//
// Usage: curator-cosmos-xenna-autoscaler-tests <path to cosmos_autoscaler_fixture.txt>

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.h"

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

namespace sc = curator::cosmos_xenna::scheduling;
namespace st = curator::cosmos_xenna::pipelines::streaming;
namespace sp = curator::cosmos_xenna::pipelines::private_;

// The fixture has 120 cases. Fewer would mean a truncated file.
constexpr std::size_t kMinCases = 100;
constexpr std::size_t kMaxReportedMismatches = 20;

// ---------------------------------------------------------------------------
// Text helpers
// ---------------------------------------------------------------------------

// Python '%.17g' % value.
std::string fmt(double value) {
    char buf[64];
    std::snprintf(buf, sizeof buf, "%.17g", value);
    return buf;
}

double parse_double(const std::string& text) {
    if (text.empty()) {
        throw std::runtime_error("empty number");
    }
    errno = 0;
    char* end = nullptr;
    const double value = std::strtod(text.c_str(), &end);
    if (end == text.c_str() || *end != '\0' || errno == ERANGE) {
        throw std::runtime_error("bad number: " + text);
    }
    return value;
}

long long parse_int(const std::string& text) {
    if (text.empty()) {
        throw std::runtime_error("empty integer");
    }
    errno = 0;
    char* end = nullptr;
    const long long value = std::strtoll(text.c_str(), &end, 10);
    if (end == text.c_str() || *end != '\0' || errno == ERANGE) {
        throw std::runtime_error("bad integer: " + text);
    }
    return value;
}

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

// Tokens of a fixture line (space separated). The keyword is tokens[0].
std::vector<std::string> tokens_of(const std::string& line) { return split(line, ' '); }

void expect_keyword(const std::vector<std::string>& tokens, const char* keyword) {
    if (tokens.empty() || tokens[0] != keyword) {
        throw std::runtime_error(std::string("expected ") + keyword + " line");
    }
}

// key=value tokens from index `first`.
std::map<std::string, std::string> kv_of(const std::vector<std::string>& tokens, std::size_t first) {
    std::map<std::string, std::string> out;
    for (std::size_t i = first; i < tokens.size(); ++i) {
        const std::size_t eq = tokens[i].find('=');
        if (eq == std::string::npos) {
            throw std::runtime_error("expected key=value: " + tokens[i]);
        }
        out[tokens[i].substr(0, eq)] = tokens[i].substr(eq + 1);
    }
    return out;
}

const std::string& field(const std::map<std::string, std::string>& kv, const std::string& key) {
    auto it = kv.find(key);
    if (it == kv.end()) {
        throw std::runtime_error("missing field " + key);
    }
    return it->second;
}

// ---------------------------------------------------------------------------
// Allocation text: node/cpus/off:frac,off:frac;node/cpus/- (or "-" for no allocation)
// ---------------------------------------------------------------------------

struct GpuText {
    GpuText(long long gpu_offset, double gpu_fraction) : offset(gpu_offset), fraction(gpu_fraction) {}
    long long offset;
    double fraction;
};

struct AllocText {
    std::string node;
    double cpus = 0.0;
    std::vector<GpuText> gpus;
};

std::vector<AllocText> parse_allocs(const std::string& token) {
    std::vector<AllocText> out;
    if (token == "-") {
        return out;
    }
    for (const std::string& part : split(token, ';')) {
        const std::vector<std::string> fields = split(part, '/');
        if (fields.size() != 3) {
            throw std::runtime_error("bad allocation: " + part);
        }
        AllocText alloc;
        alloc.node = fields[0];
        alloc.cpus = parse_double(fields[1]);
        if (fields[2] != "-") {
            for (const std::string& gpu : split(fields[2], ',')) {
                const std::vector<std::string> pair = split(gpu, ':');
                if (pair.size() != 2) {
                    throw std::runtime_error("bad gpu allocation: " + gpu);
                }
                alloc.gpus.push_back(GpuText(parse_int(pair[0]), parse_double(pair[1])));
            }
        }
        out.push_back(alloc);
    }
    return out;
}

std::string format_allocs(const std::vector<AllocText>& allocs) {
    if (allocs.empty()) {
        return "-";
    }
    std::string out;
    for (std::size_t i = 0; i < allocs.size(); ++i) {
        if (i > 0) {
            out += ";";
        }
        const AllocText& a = allocs[i];
        out += a.node + "/" + fmt(a.cpus) + "/";
        if (a.gpus.empty()) {
            out += "-";
        }
        for (std::size_t g = 0; g < a.gpus.size(); ++g) {
            if (g > 0) {
                out += ",";
            }
            out += std::to_string(a.gpus[g].offset) + ":" + fmt(a.gpus[g].fraction);
        }
    }
    return out;
}

// The values the C++ worker resources hold, written in the same text form (FixedUtil -> f32 -> double).
std::string format_worker_resources(const std::vector<sc::WorkerResources>& allocs) {
    if (allocs.empty()) {
        return "-";
    }
    std::string out;
    for (std::size_t i = 0; i < allocs.size(); ++i) {
        if (i > 0) {
            out += ";";
        }
        const sc::WorkerResources& a = allocs[i];
        out += a.node + "/" + fmt(static_cast<double>(a.cpus.to_f32())) + "/";
        if (a.gpus.empty()) {
            out += "-";
        }
        for (std::size_t g = 0; g < a.gpus.size(); ++g) {
            if (g > 0) {
                out += ",";
            }
            out += std::to_string(a.gpus[g].offset) + ":" + fmt(static_cast<double>(a.gpus[g].used_fraction.to_f32()));
        }
    }
    return out;
}

std::vector<sc::WorkerResources> to_worker_resources(const std::vector<AllocText>& allocs) {
    std::vector<sc::WorkerResources> out;
    for (const AllocText& a : allocs) {
        std::vector<sc::GpuAllocation> gpus;
        for (const GpuText& g : a.gpus) {
            gpus.emplace_back(static_cast<std::size_t>(g.offset), sc::FixedUtil::from_num(static_cast<float>(g.fraction)));
        }
        // Upstream passes Python floats to f32 fields: the value is rounded to nearest, as from_num(float) does.
        out.emplace_back(a.node, sc::FixedUtil::from_num(static_cast<float>(a.cpus)), std::move(gpus));
    }
    return out;
}

// Uuid text (8-4-4-4-12 lowercase hex) to 16 bytes.
sc::Uuid parse_uuid(const std::string& text) {
    std::string hex;
    for (char c : text) {
        if (c != '-') {
            hex.push_back(c);
        }
    }
    if (hex.size() != 32) {
        throw std::runtime_error("bad uuid: " + text);
    }
    sc::Uuid uuid;
    for (std::size_t i = 0; i < 16; ++i) {
        uuid.bytes[i] = static_cast<std::uint8_t>(std::strtoul(hex.substr(2 * i, 2).c_str(), nullptr, 16));
    }
    return uuid;
}

// Rust WorkerShape variant with its fields, sorted by field name. FixedUtil fields are printed as raw bits.
std::string shape_text(const sc::WorkerShape& shape) {
    switch (shape.kind()) {
        case sc::WorkerShape::Kind::CpuOnly:
            return "CpuOnly:num_cpus_bits=" + std::to_string(shape.cpu_only().num_cpus.to_bits());
        case sc::WorkerShape::Kind::FractionalGpu:
            return "FractionalGpu:gpu_fraction_bits=" + std::to_string(shape.fractional_gpu().gpu_fraction.to_bits()) +
                   ",num_cpus_bits=" + std::to_string(shape.fractional_gpu().num_cpus.to_bits());
        case sc::WorkerShape::Kind::WholeNumberedGpu:
            return "WholeNumberedGpu:num_cpus_bits=" + std::to_string(shape.whole_numbered_gpu().num_cpus.to_bits()) +
                   ",num_gpus=" + std::to_string(shape.whole_numbered_gpu().num_gpus);
        case sc::WorkerShape::Kind::SpmdNodeMultiple:
            return "SpmdNodeMultiple:num_cpus_per_actor_bits=" +
                   std::to_string(shape.spmd_node_multiple().num_cpus_per_actor.to_bits()) +
                   ",num_gpu_actors_in_group=" + std::to_string(shape.spmd_node_multiple().num_gpu_actors_in_group) +
                   ",num_gpus_in_node=" + std::to_string(shape.spmd_node_multiple().num_gpus_in_node);
        case sc::WorkerShape::Kind::SpmdSmallerThanNode:
            return "SpmdSmallerThanNode:num_cpus_per_actor_bits=" +
                   std::to_string(shape.spmd_smaller_than_node().num_cpus_per_actor.to_bits()) +
                   ",num_gpu_actors_in_group=" + std::to_string(shape.spmd_smaller_than_node().num_gpu_actors_in_group) +
                   ",num_gpus_in_node=" + std::to_string(shape.spmd_smaller_than_node().num_gpus_in_node);
    }
    throw std::logic_error("unknown WorkerShape kind");
}

// ---------------------------------------------------------------------------
// Fake pool: the ActorPool members the autoscaler uses. It records each call, so apply's effects can be printed.
// ---------------------------------------------------------------------------

struct Effect {
    enum class Kind { kSetSlots, kCreate, kDelete };
    Effect(Kind effect_kind, std::size_t effect_slots, sc::WorkerGroup effect_group)
        : kind(effect_kind), slots(effect_slots), group(std::move(effect_group)) {}
    Kind kind;
    std::size_t slots;
    sc::WorkerGroup group;
};

class FakePool : public st::ActorPoolInterface {
public:
    FakePool(std::string pool_name, std::size_t slots) : name_(std::move(pool_name)), slots_(slots) {}

    const std::string& name() const override { return name_; }
    std::size_t slots_per_actor() const override { return slots_; }

    void set_num_slots_per_actor(std::size_t target) override {
        // Upstream ActorPool.set_num_slots_per_actor raises RuntimeError for a lower target.
        if (target < slots_) {
            throw std::runtime_error("Lowering slots per actor is not supported yet.");
        }
        slots_ = target;
        effects_.push_back(Effect(Effect::Kind::kSetSlots, target, sc::WorkerGroup()));
    }

    void add_actor_to_create(const sc::WorkerGroup& worker) override {
        effects_.push_back(Effect(Effect::Kind::kCreate, 0, worker));
    }

    void add_actor_to_delete(const sc::WorkerGroup& worker) override {
        effects_.push_back(Effect(Effect::Kind::kDelete, 0, worker));
    }

    std::vector<Effect> effects_;

private:
    std::string name_;
    std::size_t slots_;
};

// The executor of the replay. Inline rounds run the calculation at once. Deferred rounds queue it, and
// FINISH runs the queue, as a worker thread would finish the calculation.
class QueuedExecutor {
public:
    bool inline_mode = true;

    st::Executor executor() {
        return [this](std::function<void()> job) {
            if (inline_mode) {
                job();
            } else {
                jobs_.push_back(std::move(job));
            }
        };
    }

    void run_all() {
        std::vector<std::function<void()>> pending;
        pending.swap(jobs_);
        for (auto& job : pending) {
            job();
        }
    }

private:
    std::vector<std::function<void()>> jobs_;
};

struct Sim {
    double now = 0.0;
};

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

class Replay {
public:
    explicit Replay(std::vector<std::string> lines) : lines_(std::move(lines)) {}

    bool at_end() const { return pos_ >= lines_.size(); }

    // The next fixture line (not consumed).
    const std::string& peek() const {
        if (at_end()) {
            throw std::runtime_error("fixture ends inside a case");
        }
        return lines_[pos_];
    }

    // Consumes the next fixture line and compares it with `actual`.
    void expect(const std::string& actual) {
        if (at_end()) {
            record("fixture ends; expected: " + actual);
            return;
        }
        if (lines_[pos_] != actual) {
            record("line " + std::to_string(pos_ + 1) + "\n    fixture: " + lines_[pos_] + "\n    C++:     " + actual);
        }
        ++pos_;
        ++compared_;
    }

    // Consumes a line that is not compared (comments and blank lines outside cases).
    void skip() {
        if (!at_end()) {
            ++pos_;
        }
    }

    // After an error in a case, continue at the next CASE line.
    void resync() {
        while (!at_end() && lines_[pos_].compare(0, 5, "CASE ") != 0) {
            ++pos_;
        }
    }

    std::size_t compared() const { return compared_; }
    std::size_t mismatches() const { return mismatches_; }
    std::size_t pos() const { return pos_; }
    std::size_t size() const { return lines_.size(); }

private:
    void record(const std::string& message) {
        ++mismatches_;
        if (mismatches_ <= kMaxReportedMismatches) {
            std::cerr << "MISMATCH " << message << "\n";
        }
    }

    std::vector<std::string> lines_;
    std::size_t pos_ = 0;
    std::size_t compared_ = 0;
    std::size_t mismatches_ = 0;
};

struct Totals {
    std::size_t cases = 0;
    std::size_t failed_cases = 0;
    std::size_t rounds = 0;
    std::size_t applied = 0;
};

// Everything one case needs while it is replayed.
struct CaseContext {
    Replay* replay = nullptr;
    sc::WorkerAllocator* allocator = nullptr;
    std::vector<std::unique_ptr<FakePool>>* pools = nullptr;
    st::Autoscaler* autoscaler = nullptr;
    Totals* totals = nullptr;

    std::vector<st::ActorPoolInterface*> pool_pointers() const {
        std::vector<st::ActorPoolInterface*> out;
        for (const auto& pool : *pools) {
            out.push_back(pool.get());
        }
        return out;
    }
};

// One apply_autoscale_result_if_ready() call and the lines it must produce:
//   idle: no calculation was started (nothing pending);
//   pending: the calculation has not finished, so nothing is applied;
//   applied: the solution (SOLUTION, NEW, DELETED), then the pool calls, then the allocator is updated the way
//   ActorPool.update() does it (deletes first, then creates).
void apply_op(CaseContext& c) {
    for (const auto& pool : *c.pools) {
        pool->effects_.clear();
    }
    const bool had_calculation = c.autoscaler->has_pending_calculation();
    sc::Solution solution;
    const bool applied = c.autoscaler->apply_autoscale_result_if_ready(c.pool_pointers(), &solution);
    if (!had_calculation) {
        c.replay->expect("APPLY result=idle");
        return;
    }
    if (!applied) {
        c.replay->expect("APPLY result=pending");
        return;
    }
    c.replay->expect("APPLY result=applied");
    ++c.totals->applied;

    for (std::size_t i = 0; i < solution.stages.size(); ++i) {
        const sc::StageSolution& stage = solution.stages[i];
        std::vector<sc::ProblemWorkerGroupState> deleted = stage.deleted_workers;
        std::sort(deleted.begin(), deleted.end(),
                  [](const sc::ProblemWorkerGroupState& a, const sc::ProblemWorkerGroupState& b) { return a.id < b.id; });
        c.replay->expect("SOLUTION stage=" + std::to_string(i) + " slots=" + std::to_string(stage.slots_per_worker) +
                         " new=" + std::to_string(stage.new_workers.size()) +
                         " deleted=" + std::to_string(deleted.size()));
        for (const sc::ProblemWorkerGroupState& w : stage.new_workers) {
            c.replay->expect("NEW id=" + w.id + " stage=" + std::to_string(i) +
                             " allocs=" + format_worker_resources(w.resources));
        }
        for (const sc::ProblemWorkerGroupState& w : deleted) {
            c.replay->expect("DELETED id=" + w.id + " stage=" + std::to_string(i) +
                             " allocs=" + format_worker_resources(w.resources));
        }
    }

    for (std::size_t i = 0; i < c.pools->size(); ++i) {
        const FakePool& pool = *(*c.pools)[i];
        for (const Effect& e : pool.effects_) {
            if (e.kind == Effect::Kind::kSetSlots) {
                c.replay->expect("SET_SLOTS pool=" + std::to_string(i) + " slots=" + std::to_string(e.slots));
            }
        }
        for (const Effect& e : pool.effects_) {
            if (e.kind == Effect::Kind::kCreate) {
                c.replay->expect("CREATE pool=" + std::to_string(i) + " id=" + e.group.id +
                                 " allocs=" + format_worker_resources(e.group.allocations));
            }
        }
        std::vector<sc::WorkerGroup> deletes;
        for (const Effect& e : pool.effects_) {
            if (e.kind == Effect::Kind::kDelete) {
                deletes.push_back(e.group);
            }
        }
        std::sort(deletes.begin(), deletes.end(),
                  [](const sc::WorkerGroup& a, const sc::WorkerGroup& b) { return a.id < b.id; });
        for (const sc::WorkerGroup& g : deletes) {
            c.replay->expect("DELETE pool=" + std::to_string(i) + " id=" + g.id +
                             " allocs=" + format_worker_resources(g.allocations));
        }
    }

    // ActorPool.update(): remove the deleted worker groups from the allocator, then add the created ones.
    for (const auto& pool : *c.pools) {
        for (const Effect& e : pool->effects_) {
            if (e.kind == Effect::Kind::kDelete) {
                c.allocator->remove_worker(e.group.id);
            }
        }
    }
    for (const auto& pool : *c.pools) {
        for (const Effect& e : pool->effects_) {
            if (e.kind == Effect::Kind::kCreate) {
                c.allocator->add_worker(e.group);
            }
        }
    }
}

std::string pstage_line(std::size_t index, const sc::ProblemStage& stage) {
    return "PSTAGE index=" + std::to_string(index) + " batch=" + std::to_string(stage.stage_batch_size) +
           " requested=" + (stage.has_requested_num_workers ? std::to_string(stage.requested_num_workers) : "-") +
           " over=" + (stage.has_over_provision_factor ? fmt(static_cast<double>(stage.over_provision_factor)) : "-") +
           " shape=" + shape_text(stage.worker_shape) + " name=" + stage.name;
}

void replay_case(Replay& replay, Totals& totals) {
    // CASE index=N idle_apply=B
    std::vector<std::string> t = tokens_of(replay.peek());
    expect_keyword(t, "CASE");
    auto case_kv = kv_of(t, 1);
    const long long case_index = parse_int(field(case_kv, "index"));
    const bool idle_apply = parse_int(field(case_kv, "idle_apply")) != 0;
    replay.expect("CASE index=" + std::to_string(case_index) + " idle_apply=" + (idle_apply ? "1" : "0"));
    ++totals.cases;

    // CLUSTER nodes=N, then per node: NODE line and its GPU lines.
    t = tokens_of(replay.peek());
    expect_keyword(t, "CLUSTER");
    const long long node_count = parse_int(field(kv_of(t, 1), "nodes"));
    replay.expect("CLUSTER nodes=" + std::to_string(node_count));
    std::map<std::string, sc::NodeResources> node_map;
    for (long long n = 0; n < node_count; ++n) {
        t = tokens_of(replay.peek());
        expect_keyword(t, "NODE");
        auto node_kv = kv_of(t, 1);
        const std::string name = field(node_kv, "name");
        const double cpus = parse_double(field(node_kv, "cpus"));
        const double used_cpus = parse_double(field(node_kv, "used_cpus"));
        const long long gpu_count = parse_int(field(node_kv, "gpus"));
        replay.expect("NODE name=" + name + " cpus=" + fmt(cpus) + " used_cpus=" + fmt(used_cpus) +
                      " gpus=" + std::to_string(gpu_count));
        std::vector<sc::GpuResources> gpus;
        for (long long g = 0; g < gpu_count; ++g) {
            t = tokens_of(replay.peek());
            expect_keyword(t, "GPU");
            auto gpu_kv = kv_of(t, 1);
            const long long index = parse_int(field(gpu_kv, "index"));
            const std::string uuid_text = field(gpu_kv, "uuid");
            const double used = parse_double(field(gpu_kv, "used"));
            replay.expect("GPU index=" + std::to_string(index) + " uuid=" + uuid_text + " used=" + fmt(used));
            gpus.emplace_back(static_cast<std::uint8_t>(index), parse_uuid(uuid_text),
                              sc::FixedUtil::from_num(static_cast<float>(used)));
        }
        node_map.emplace(name, sc::NodeResources(sc::FixedUtil::from_num(static_cast<float>(used_cpus)),
                                                 sc::FixedUtil::from_num(static_cast<float>(cpus)), std::move(gpus),
                                                 name));
    }
    sc::ClusterResources cluster(std::move(node_map));

    // CONFIG window=W min_points=M
    t = tokens_of(replay.peek());
    expect_keyword(t, "CONFIG");
    auto config_kv = kv_of(t, 1);
    const double window = parse_double(field(config_kv, "window"));
    const long long min_points = parse_int(field(config_kv, "min_points"));
    replay.expect("CONFIG window=" + fmt(window) + " min_points=" + std::to_string(min_points));

    st::AutoscalerPipelineSpec pipeline;
    pipeline.config.has_mode_specific = true;
    pipeline.config.mode_specific.autoscale_speed_estimation_window_duration_s = window;
    pipeline.config.mode_specific.autoscale_speed_estimation_min_data_points = min_points;

    // STAGES n, then per stage: STAGE line.
    t = tokens_of(replay.peek());
    expect_keyword(t, "STAGES");
    const long long stage_count = parse_int(t.at(1));
    replay.expect("STAGES " + std::to_string(stage_count));
    for (long long i = 0; i < stage_count; ++i) {
        t = tokens_of(replay.peek());
        expect_keyword(t, "STAGE");
        auto stage_kv = kv_of(t, 1);
        if (parse_int(field(stage_kv, "index")) != i) {
            throw std::runtime_error("STAGE index out of order");
        }
        const std::string cls = field(stage_kv, "class");
        const long long batch = parse_int(field(stage_kv, "batch"));
        const double cpus = parse_double(field(stage_kv, "cpus"));
        const double gpus = parse_double(field(stage_kv, "gpus"));
        const bool spmd = parse_int(field(stage_kv, "spmd")) != 0;
        const std::string num_workers_text = field(stage_kv, "num_workers");
        const std::string wpn_text = field(stage_kv, "workers_per_node");
        const std::string over_text = field(stage_kv, "over");

        st::PipelineStageSpec stage;
        stage.spec.stage_class_name = cls;
        if (num_workers_text != "-") {
            stage.spec.has_num_workers = true;
            stage.spec.num_workers = parse_int(num_workers_text);
        }
        if (wpn_text != "-") {
            stage.spec.has_num_workers_per_node = true;
            stage.spec.num_workers_per_node = parse_double(wpn_text);
        }
        if (over_text != "-") {
            stage.spec.has_over_provision_factor = true;
            stage.spec.over_provision_factor = parse_double(over_text);
        }
        stage.stage_batch_size = static_cast<std::size_t>(batch);
        stage.required_resources = sc::Resources(static_cast<float>(cpus), static_cast<float>(gpus), spmd);
        replay.expect("STAGE index=" + std::to_string(i) + " class=" + cls + " batch=" + std::to_string(batch) +
                      " cpus=" + fmt(cpus) + " gpus=" + fmt(gpus) + " spmd=" + (spmd ? "1" : "0") +
                      " num_workers=" + (stage.spec.has_num_workers ? std::to_string(stage.spec.num_workers) : "-") +
                      " workers_per_node=" +
                      (stage.spec.has_num_workers_per_node ? fmt(stage.spec.num_workers_per_node) : "-") +
                      " over=" + (stage.spec.has_over_provision_factor ? fmt(stage.spec.over_provision_factor) : "-"));
        pipeline.stages.push_back(stage);
    }

    // POOL index=i slots=S: one pool per stage, named as the stage.
    std::vector<std::unique_ptr<FakePool>> pools;
    for (long long i = 0; i < stage_count; ++i) {
        t = tokens_of(replay.peek());
        expect_keyword(t, "POOL");
        auto pool_kv = kv_of(t, 1);
        const long long slots = parse_int(field(pool_kv, "slots"));
        replay.expect("POOL index=" + std::to_string(i) + " slots=" + std::to_string(slots));
        const std::string name = sp::stage_spec_name(pipeline.stages[static_cast<std::size_t>(i)].spec, true, i);
        pools.emplace_back(new FakePool(name, static_cast<std::size_t>(slots)));
    }

    sc::WorkerAllocator allocator(cluster);

    // GROUPS m, then m GROUP lines: initial worker groups, added to the allocator in this order.
    t = tokens_of(replay.peek());
    expect_keyword(t, "GROUPS");
    const long long group_count = parse_int(t.at(1));
    replay.expect("GROUPS " + std::to_string(group_count));
    for (long long k = 0; k < group_count; ++k) {
        t = tokens_of(replay.peek());
        expect_keyword(t, "GROUP");
        auto group_kv = kv_of(t, 1);
        const std::string id = field(group_kv, "id");
        const long long stage = parse_int(field(group_kv, "stage"));
        const std::vector<AllocText> allocs = parse_allocs(field(group_kv, "allocs"));
        replay.expect("GROUP id=" + id + " stage=" + std::to_string(stage) + " allocs=" + format_allocs(allocs));
        if (stage < 0 || stage >= stage_count) {
            throw std::runtime_error("GROUP stage out of range");
        }
        sc::WorkerGroup group;
        group.id = id;
        group.stage_name = pools[static_cast<std::size_t>(stage)]->name();
        group.allocations = to_worker_resources(allocs);
        allocator.add_worker(group);
    }

    // PROBLEM stages=n, then one PSTAGE line per ProblemStage of the Problem built from the spec.
    const sc::Problem problem = st::make_problem_from_pipeline_spec(pipeline, cluster);
    replay.expect("PROBLEM stages=" + std::to_string(problem.stages.size()));
    for (std::size_t i = 0; i < problem.stages.size(); ++i) {
        replay.expect(pstage_line(i, problem.stages[i]));
    }

    // The Autoscaler under test. Its clock reads the simulated time of the current round.
    Sim sim;
    QueuedExecutor queue;
    st::Autoscaler autoscaler(allocator, pipeline, cluster, [&sim]() { return sim.now; }, queue.executor());

    CaseContext context;
    context.replay = &replay;
    context.allocator = &allocator;
    context.pools = &pools;
    context.autoscaler = &autoscaler;
    context.totals = &totals;

    // ROUNDS n, optionally an apply before any calculation.
    t = tokens_of(replay.peek());
    expect_keyword(t, "ROUNDS");
    const long long round_count = parse_int(t.at(1));
    replay.expect("ROUNDS " + std::to_string(round_count));
    if (idle_apply) {
        apply_op(context);
    }

    for (long long r = 0; r < round_count; ++r) {
        // ROUND index=r time=T mode=inline|deferred measure=0|1 extra_apply=0|1
        t = tokens_of(replay.peek());
        expect_keyword(t, "ROUND");
        auto round_kv = kv_of(t, 1);
        if (parse_int(field(round_kv, "index")) != r) {
            throw std::runtime_error("ROUND index out of order");
        }
        const double time = parse_double(field(round_kv, "time"));
        const std::string mode = field(round_kv, "mode");
        const bool measure = parse_int(field(round_kv, "measure")) != 0;
        const bool extra_apply = parse_int(field(round_kv, "extra_apply")) != 0;
        if (mode != "inline" && mode != "deferred") {
            throw std::runtime_error("unknown mode: " + mode);
        }
        replay.expect("ROUND index=" + std::to_string(r) + " time=" + fmt(time) + " mode=" + mode +
                      " measure=" + (measure ? "1" : "0") + " extra_apply=" + (extra_apply ? "1" : "0"));
        sim.now = time;
        queue.inline_mode = (mode == "inline");
        ++totals.rounds;

        // MEASURE stage=i tasks=k, then k TASK lines per stage.
        if (measure) {
            std::vector<std::vector<st::TaskResultMetadata>> per_pool;
            for (long long i = 0; i < stage_count; ++i) {
                t = tokens_of(replay.peek());
                expect_keyword(t, "MEASURE");
                auto measure_kv = kv_of(t, 1);
                const long long tasks = parse_int(field(measure_kv, "tasks"));
                replay.expect("MEASURE stage=" + std::to_string(i) + " tasks=" + std::to_string(tasks));
                std::vector<st::TaskResultMetadata> metas;
                for (long long k = 0; k < tasks; ++k) {
                    t = tokens_of(replay.peek());
                    expect_keyword(t, "TASK");
                    auto task_kv = kv_of(t, 1);
                    const double start = parse_double(field(task_kv, "start"));
                    const double end = parse_double(field(task_kv, "end"));
                    const long long returns = parse_int(field(task_kv, "returns"));
                    replay.expect("TASK start=" + fmt(start) + " end=" + fmt(end) +
                                  " returns=" + std::to_string(returns));
                    st::TaskResultMetadata meta;
                    meta.timing.process_start_time_s = start;
                    meta.timing.process_end_time_s = end;
                    meta.num_returns = static_cast<std::uint32_t>(returns);
                    metas.push_back(meta);
                }
                per_pool.push_back(metas);
            }
            autoscaler.add_measurements(per_pool);
        }

        // STATE stage=i done=D slots=S groups=G, then the G GROUP lines of the stage (ascending id).
        std::vector<bool> dones;
        for (long long i = 0; i < stage_count; ++i) {
            t = tokens_of(replay.peek());
            expect_keyword(t, "STATE");
            auto state_kv = kv_of(t, 1);
            const bool done = parse_int(field(state_kv, "done")) != 0;
            const FakePool& pool = *pools[static_cast<std::size_t>(i)];
            const std::vector<sc::WorkerGroup> workers = allocator.get_workers_in_stage(pool.name());
            replay.expect("STATE stage=" + std::to_string(i) + " done=" + (done ? "1" : "0") +
                          " slots=" + std::to_string(pool.slots_per_actor()) +
                          " groups=" + std::to_string(workers.size()));
            for (const sc::WorkerGroup& w : workers) {
                replay.expect("GROUP id=" + w.id + " stage=" + std::to_string(i) +
                              " allocs=" + format_worker_resources(w.allocations));
            }
            dones.push_back(done);
        }

        // START second=0. A deferred round applies once before the result is ready, then starts again
        // (skipped while pending), then finishes the calculation and applies it.
        autoscaler.start_autoscale_calculation(context.pool_pointers(), dones);
        replay.expect("START second=0");
        if (mode == "deferred") {
            apply_op(context);
        }
        autoscaler.start_autoscale_calculation(context.pool_pointers(), dones);
        replay.expect("START second=1");
        if (mode == "deferred") {
            queue.run_all();
            replay.expect("FINISH");
        }
        apply_op(context);

        if (extra_apply) {
            apply_op(context);
        }
    }

    t = tokens_of(replay.peek());
    expect_keyword(t, "END");
    replay.expect("END");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <cosmos_autoscaler_fixture.txt>\n";
        return 2;
    }
    std::ifstream in(argv[1], std::ios::binary);
    if (!in) {
        std::cerr << "cannot open " << argv[1] << "\n";
        return 2;
    }
    std::vector<std::string> lines;
    std::string line;
    while (std::getline(in, line)) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        lines.push_back(line);
    }

    Replay replay(std::move(lines));
    Totals totals;
    std::size_t failed_cases = 0;
    while (!replay.at_end()) {
        const std::string& first = replay.peek();
        if (first.empty() || first[0] == '#') {
            replay.skip();
            continue;
        }
        if (first.compare(0, 5, "CASE ") != 0) {
            std::cerr << "unexpected line outside a case: " << first << "\n";
            replay.skip();
            ++failed_cases;
            continue;
        }
        try {
            replay_case(replay, totals);
        } catch (const std::exception& e) {
            std::cerr << "case failed near line " << replay.pos() + 1 << ": " << e.what() << "\n";
            ++failed_cases;
            replay.skip();
            replay.resync();
        }
    }
    totals.failed_cases = failed_cases;

    const bool enough_cases = totals.cases >= kMinCases;
    std::cout << "cosmos_xenna_autoscaler: " << totals.cases << " cases, " << totals.rounds << " rounds, "
              << totals.applied << " applied results, " << replay.compared() << " lines compared, "
              << replay.mismatches() << " mismatches, " << failed_cases << " failed cases\n";
    if (!enough_cases) {
        std::cerr << "expected at least " << kMinCases << " cases\n";
    }
    return (replay.mismatches() == 0 && failed_cases == 0 && enough_cases) ? 0 : 1;
}
