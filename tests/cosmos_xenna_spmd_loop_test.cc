// Checks for the SPMD wiring of the loop path (pipelines/private/loop_pool.cc, ray_utils/actor_pool.cc): the stage's shape
// reaches the pool's PoolParams, a loop worker group of an SPMD stage gets one actor per GPU with the rendezvous
// environment (and no CUDA_VISIBLE_DEVICES), and a non-SPMD stage is unchanged. The runtime is a recording stand-in, so
// no Ray runtime is needed. The env dict is compared with the output of upstream cosmos-xenna 0.2.0
// (DistributedExecutionParams.to_env_var_dict, pipelines/private/resources.py 347-357).
//
// Each CHECK counts one assertion; the program prints how many ran and exits non-zero when one failed.

#include "curator/third_party/cosmos_xenna/pipelines/private/loop_pool.h"

#include <cstddef>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/resources.h"
#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"
#include "curator/third_party/cosmos_xenna/scheduling/allocator.h"
#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace {

namespace private_ = curator::cosmos_xenna::pipelines::private_;
namespace ps = curator::cosmos_xenna::pipelines::streaming;
namespace ray_utils = curator::cosmos_xenna::ray_utils;
namespace sc = curator::cosmos_xenna::scheduling;

int checks = 0;
int failures = 0;

#define CHECK(condition)                                                            \
    do {                                                                            \
        ++checks;                                                                   \
        if (!(condition)) {                                                         \
            ++failures;                                                             \
            std::cerr << __FILE__ << ":" << __LINE__ << ": check failed: " #condition \
                      << "\n";                                                      \
        }                                                                           \
    } while (0)

using Env = std::map<std::string, std::string>;

// Records the actors the pool creates; the pool's other calls are not reached by these checks.
class RecordingRuntime : public ray_utils::ActorRuntime {
public:
    ray_utils::ActorHandle create_actor(const std::string& worker_id, const std::string& node) override {
        return create_actor_with_env(worker_id, node, Env());
    }

    ray_utils::ActorHandle create_actor_with_env(const std::string& worker_id, const std::string& node,
                                                 const std::map<std::string, std::string>& env_vars) override {
        created_nodes[worker_id] = node;
        envs[worker_id] = env_vars;
        return ++next_handle;
    }

    ray_utils::NcclRendevousParams pick_rendezvous(const std::string& node_id,
                                                   const std::set<long long>& used_ports) override {
        picked_nodes.push_back(node_id);
        picked_used.push_back(used_ports);
        ray_utils::NcclRendevousParams params;
        params.master_addr = "10.0.0.1";
        params.master_port = 20101;
        return params;
    }

    // Creating an actor starts its node setup (actor_pool.py 730-740); the setup calls only return a reference here.
    ray_utils::ObjectHandle setup_on_node(ray_utils::ActorHandle) override { return ++next_handle; }
    ray_utils::ObjectHandle setup(ray_utils::ActorHandle) override { return ++next_handle; }
    void get_setup(ray_utils::ObjectHandle) override { throw std::logic_error("not reached"); }
    ray_utils::ObjectHandle process_data(const std::string&,
                                         const std::vector<ray_utils::ObjectHandle>&) override {
        throw std::logic_error("not reached");
    }
    bool cancel_task(const std::string&, const std::vector<ray_utils::ObjectHandle>&) override {
        throw std::logic_error("not reached");
    }
    std::vector<ray_utils::ObjectHandle> wait_ready(const std::vector<ray_utils::ObjectHandle>&) override {
        throw std::logic_error("not reached");
    }
    void cancel_object(const std::vector<ray_utils::ObjectHandle>&) override { throw std::logic_error("not reached"); }
    ray_utils::TaskResult get_result(ray_utils::ObjectHandle) override { throw std::logic_error("not reached"); }
    void kill(const std::string&) override {}

    std::map<std::string, std::string> created_nodes;
    std::map<std::string, Env> envs;
    std::vector<std::string> picked_nodes;
    std::vector<std::set<long long>> picked_used;
    ray_utils::ActorHandle next_handle = 0;
};

// A stage of the loop: one GPU-or-SPMD resource shape, as run_pipeline builds it (streaming_loop.cc).
ps::PipelineStageSpec make_stage(const sc::Resources& resources) {
    ps::PipelineStageSpec stage;
    stage.spec.has_slots_per_actor = true;
    stage.spec.slots_per_actor = 1;
    stage.required_resources = resources;
    return stage;
}

// A cluster with one node "n0" of two GPUs whose indices are 3 and 5 (not 0 and 1), so the CUDA indices and the
// rank's local_rank can be told apart from the GPU offsets.
sc::ClusterResources two_gpu_cluster() {
    std::map<std::string, sc::NodeResources> node_map;
    std::vector<sc::GpuResources> gpus;
    gpus.push_back(sc::GpuResources(3, sc::Uuid::new_v4(), sc::FixedUtil::zero()));
    gpus.push_back(sc::GpuResources(5, sc::Uuid::new_v4(), sc::FixedUtil::zero()));
    node_map.emplace("n0", sc::NodeResources(sc::FixedUtil::from_num(0.0), sc::FixedUtil::from_num(16.0), gpus, "n0"));
    return sc::ClusterResources(std::move(node_map));
}

// A worker group of one allocation on n0 with the given GPU offsets (the allocator's public placement).
sc::WorkerGroup group_on_n0(const std::string& id, const std::vector<std::size_t>& offsets) {
    sc::WorkerResources allocation;
    allocation.node = "n0";
    allocation.cpus = sc::FixedUtil::from_num(static_cast<double>(offsets.size()));
    for (std::size_t offset : offsets) {
        allocation.gpus.push_back(sc::GpuAllocation(offset, sc::FixedUtil::from_num(1.0)));
    }
    sc::WorkerGroup group;
    group.id = id;
    group.stage_name = "stage";
    group.allocations.push_back(allocation);
    return group;
}

void check_pool_params_carry_shape() {
    // actor_pool.py 473: the pool's flag is the stage shape's is_spmd (here the stage's Resources.is_spmd).
    private_::PipelineConfig config;
    CHECK(ps::stage_pool_params(config, make_stage(sc::Resources(1.0f, 2.0f, true))).is_spmd);
    CHECK(!ps::stage_pool_params(config, make_stage(sc::Resources(1.0f, 2.0f, false))).is_spmd);
    CHECK(!ps::stage_pool_params(config, make_stage(sc::Resources(1.0f, 0.0f, false))).is_spmd);
}

void check_upstream_env_dict() {
    // DistributedExecutionParams.to_env_var_dict() of upstream cosmos-xenna 0.2.0, for two parameter sets, in its key
    // order: RANK, WORLD_SIZE, LOCAL_RANK, MASTER_ADDR, MASTER_PORT, every value a string.
    private_::DistributedExecutionParams first;
    first.rank = 3;
    first.world_size = 8;
    first.local_rank = 5;
    first.master_addr = "10.0.0.7";
    first.master_port = 20123;
    const std::vector<std::pair<std::string, std::string>> expected_first = {
        {"RANK", "3"}, {"WORLD_SIZE", "8"}, {"LOCAL_RANK", "5"}, {"MASTER_ADDR", "10.0.0.7"}, {"MASTER_PORT", "20123"}};
    CHECK(private_::distributed_execution_params_to_env(first) == expected_first);

    private_::DistributedExecutionParams single;
    single.rank = 0;
    single.world_size = 1;
    single.local_rank = 0;
    single.master_addr = "127.0.0.1";
    single.master_port = 1;
    const std::vector<std::pair<std::string, std::string>> expected_single = {
        {"RANK", "0"}, {"WORLD_SIZE", "1"}, {"LOCAL_RANK", "0"}, {"MASTER_ADDR", "127.0.0.1"}, {"MASTER_PORT", "1"}};
    CHECK(private_::distributed_execution_params_to_env(single) == expected_single);
}

void check_spmd_group_through_loop_pool() {
    // The loop's SPMD path: LoopPool queues the group with no blank actor, the pool picks the rendezvous on the
    // allocation's node, and makes one actor per GPU in offset order, with rank, world size, the GPU index as local
    // rank, and the rendezvous environment. No CUDA_VISIBLE_DEVICES (actor_pool.py 673, 704-707).
    RecordingRuntime runtime;
    const sc::ClusterResources cluster = two_gpu_cluster();
    sc::WorkerAllocator allocator(cluster);
    private_::PipelineConfig config;
    ray_utils::ActorPool pool("spmd-stage-0", 1, 1,
                              ps::stage_pool_params(config, make_stage(sc::Resources(2.0f, 2.0f, true))), runtime);
    ps::LoopPool loop_pool(pool, allocator);
    loop_pool.add_actor_to_create(group_on_n0("g1", {0, 1}));
    pool.adjust_actors();

    CHECK(pool.is_spmd());
    CHECK(runtime.picked_nodes == std::vector<std::string>({"n0"}));
    CHECK(runtime.picked_used.size() == 1 && runtime.picked_used.front().empty());
    CHECK(pool.worker_groups().size() == 1);
    CHECK(pool.worker_groups().front().actors().size() == 2);
    CHECK(runtime.envs.size() == 2);
    if (pool.worker_groups().size() == 1 && pool.worker_groups().front().actors().size() == 2) {
        const ray_utils::ActorSpec& rank0 = pool.worker_groups().front().actors()[0];
        const ray_utils::ActorSpec& rank1 = pool.worker_groups().front().actors()[1];
        CHECK(rank0.has_rank && rank0.rank == 0 && rank0.world_size == 2 && rank0.local_rank == 3);
        CHECK(rank1.has_rank && rank1.rank == 1 && rank1.world_size == 2 && rank1.local_rank == 5);
        CHECK(rank0.is_primary && !rank1.is_primary);
        CHECK(rank0.node == "n0" && rank1.node == "n0");
        CHECK(rank0.gpu_indices == std::vector<std::size_t>({3}) && rank1.gpu_indices == std::vector<std::size_t>({5}));
    }
    if (pool.worker_groups().size() == 1 && pool.worker_groups().front().actors().size() == 2) {
        const Env expected_rank0 = {{"RANK", "0"}, {"WORLD_SIZE", "2"}, {"LOCAL_RANK", "3"},
                                    {"MASTER_ADDR", "10.0.0.1"}, {"MASTER_PORT", "20101"}};
        const Env expected_rank1 = {{"RANK", "1"}, {"WORLD_SIZE", "2"}, {"LOCAL_RANK", "5"},
                                    {"MASTER_ADDR", "10.0.0.1"}, {"MASTER_PORT", "20101"}};
        const std::string& rank0_id = pool.worker_groups().front().actors()[0].worker_id;
        const std::string& rank1_id = pool.worker_groups().front().actors()[1].worker_id;
        CHECK(runtime.envs.count(rank0_id) == 1 && runtime.envs[rank0_id] == expected_rank0);
        CHECK(runtime.envs.count(rank1_id) == 1 && runtime.envs[rank1_id] == expected_rank1);
    }
    for (const std::pair<const std::string, Env>& entry : runtime.envs) {
        CHECK(entry.second.count("CUDA_VISIBLE_DEVICES") == 0);
        CHECK(entry.second.size() == 5);
    }
}

void check_non_spmd_group_unchanged() {
    // A non-SPMD group: one actor on the allocation's node with CUDA_VISIBLE_DEVICES from its GPU index, and no pick.
    RecordingRuntime runtime;
    const sc::ClusterResources cluster = two_gpu_cluster();
    sc::WorkerAllocator allocator(cluster);
    private_::PipelineConfig config;
    ray_utils::ActorPool pool("plain-stage-0", 1, 1,
                              ps::stage_pool_params(config, make_stage(sc::Resources(1.0f, 1.0f, false))), runtime);
    ps::LoopPool loop_pool(pool, allocator);
    loop_pool.add_actor_to_create(group_on_n0("g2", {1}));
    pool.adjust_actors();

    CHECK(!pool.is_spmd());
    CHECK(runtime.picked_nodes.empty());
    CHECK(pool.worker_groups().size() == 1);
    CHECK(pool.worker_groups().front().actors().size() == 1);
    CHECK(runtime.envs.size() == 1);
    if (runtime.envs.size() == 1) {
        const Env& env = runtime.envs.begin()->second;
        CHECK(env.count("CUDA_VISIBLE_DEVICES") == 1 && env.at("CUDA_VISIBLE_DEVICES") == "5");
        CHECK(env.count("RANK") == 0 && env.count("MASTER_ADDR") == 0);
    }
}

}  // namespace

int main() {
    check_pool_params_carry_shape();
    check_upstream_env_dict();
    check_spmd_group_through_loop_pool();
    check_non_spmd_group_unchanged();
    if (failures != 0) {
        std::cerr << "curator-cosmos-xenna-spmd-loop-tests: " << failures << " of " << checks << " checks failed\n";
        return 1;
    }
    std::cout << "curator-cosmos-xenna-spmd-loop-tests: " << checks << " checks passed\n";
    return 0;
}
