#include "curator/third_party/cosmos_xenna/pipelines/private/loop_pool.h"

#include <algorithm>
#include <cstddef>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/utils/approx.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

ray_utils::PoolParams stage_pool_params(const private_::PipelineConfig& config, const PipelineStageSpec& stage) {
    // actor_pool.PoolParams (line 617): the work-stealing and polling settings of the config.
    ray_utils::PoolParams pool_params;
    pool_params.enable_work_stealing = config.enable_work_stealing;
    pool_params.max_tasks_to_poll_per_chunk = config.max_tasks_to_poll_per_chunk;
    // stage.Params (specs.py 555-575): the lifetime, restart and setup-failure settings of the stage.
    pool_params.worker_max_lifetime_m = stage.spec.worker_max_lifetime_m;
    pool_params.worker_restart_interval_m = stage.spec.worker_restart_interval_m;
    pool_params.has_max_setup_failure_percentage = stage.spec.has_max_setup_failure_percentage;
    pool_params.max_setup_failure_percentage = stage.spec.max_setup_failure_percentage;
    // stage.Params.modify_cuda_visible_devices_env_var (specs.py 550-555; the same rule as specs.cc 289-293): a stage
    // that needs GPUs always sets CUDA_VISIBLE_DEVICES, a CPU stage follows clear_cuda_visible_devices_on_cpu_actors.
    pool_params.modify_cuda_visible_devices_env_var =
        utils::float_gt(stage.required_resources.gpus, 0.0) ? true : config.clear_cuda_visible_devices_on_cpu_actors;
    // actor_pool.py line 473: self._is_spmd = params.shape.is_spmd(). The stage's shape is built from required_resources
    // (Resources::to_shape keeps is_spmd), so the flag is the one the shape carries.
    pool_params.is_spmd = stage.required_resources.is_spmd;
    return pool_params;
}

LoopPool::LoopPool(ray_utils::ActorPool& pool, scheduling::WorkerAllocator& allocator)
    : pool_(pool), allocator_(allocator) {
    pool_.set_worker_group_observer(this);
}

LoopPool::~LoopPool() { pool_.set_worker_group_observer(nullptr); }

const std::string& LoopPool::name() const { return pool_.name(); }

std::size_t LoopPool::slots_per_actor() const { return pool_.slots_per_actor(); }

void LoopPool::set_num_slots_per_actor(std::size_t target) { pool_.set_num_slots_per_actor(target); }

void LoopPool::add_actor_to_create(const scheduling::WorkerGroup& worker) {
    ray_utils::WorkerGroupSpec spec;
    spec.id = worker.id;
    for (const scheduling::WorkerResources& allocation : worker.allocations) {
        spec.allocation_nodes.push_back(allocation.node);
        // resources.WorkerResources.from_internal (the GPU part): each allocated GPU's offset in its node is turned
        // into the node's GpuResources.index, which is what CUDA_VISIBLE_DEVICES names.
        std::vector<std::size_t> gpu_indices;
        for (const scheduling::GpuAllocation& gpu : allocation.gpus) {
            gpu_indices.push_back(allocator_.get_gpu_index(allocation.node, gpu.offset));
        }
        spec.allocation_gpu_indices.push_back(gpu_indices);
    }
    // A non-SPMD group has one actor; its id and node are set when the pool creates it. An SPMD group gives its
    // allocations only, and the pool makes one actor per GPU (ActorPool::add_worker_group).
    if (!pool_.is_spmd()) {
        spec.actors.push_back(ray_utils::ActorSpec());
    }
    requested_[worker.id] = worker;
    pool_.add_actor_to_create(spec);
}

void LoopPool::add_actor_to_delete(const scheduling::WorkerGroup& worker) { pool_.add_actor_to_delete(worker.id); }

void LoopPool::delete_worker_groups() { pool_.delete_worker_groups(); }

void LoopPool::update() { pool_.update(); }

void LoopPool::stop() {
    std::vector<std::string> ids;
    for (const ray_utils::WorkerGroup& group : pool_.worker_groups()) {
        ids.push_back(group.id());
    }
    for (const std::string& id : ids) {
        pool_.delete_worker_group(id);
    }
}

void LoopPool::on_worker_group_added(const ray_utils::WorkerGroupSpec& spec) {
    const std::map<std::string, scheduling::WorkerGroup>::const_iterator it = requested_.find(spec.id);
    if (it == requested_.end()) {
        throw std::logic_error("worker group " + spec.id + " was not requested through the loop pool");
    }
    allocator_.add_worker(it->second);
}

void LoopPool::on_worker_group_removed(const std::string& worker_group_id) {
    allocator_.remove_worker(worker_group_id);
}

std::vector<Task> pop_all_completed_tasks(ray_utils::ActorPool& pool) {
    // pool.pop_completed_task takes the head of completed_tasks (the oldest); reversing gives the order of
    // pop_all_deque_elements, which pops from the right.
    std::vector<Task> front_first;
    Task task;
    while (pool.pop_completed_task(&task)) {
        front_first.push_back(task);
    }
    std::reverse(front_first.begin(), front_first.end());
    return front_first;
}

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
