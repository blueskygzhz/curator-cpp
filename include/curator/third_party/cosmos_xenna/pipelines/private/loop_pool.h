#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_LOOP_POOL_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_LOOP_POOL_H

// The actor pool as the Ray-facing run_pipeline loops use it: the scheduling ActorPool (ray_utils/actor_pool.h) plus
// the calls upstream makes on the shared WorkerAllocator inside the pool. Both loops use it: the STREAMING loop
// (streaming_loop.h, streaming.py run_pipeline) and the BATCH loop (batch.h, batch.py run_pipeline).
//
// Moved here from streaming_loop.cc without changes in behaviour, so that batch.cc shares the pool/allocator
// synchronisation and the stop() composition instead of copying them.
//
// Upstream lines (streaming.py / batch.py / actor_pool.py) are cited in the .cc.

#include <map>
#include <string>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/specs.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"
#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"
#include "curator/third_party/cosmos_xenna/scheduling/allocator.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

// The actor_pool.PoolParams of one stage, as run_pipeline builds them (streaming.py line 617, batch.py lines 111-115),
// plus the stage.Params fields the pool reads (specs.py lines 555-575).
ray_utils::PoolParams stage_pool_params(const private_::PipelineConfig& config, const PipelineStageSpec& stage);

// The pool as the loops use it: the scheduling pool, plus the calls upstream makes on the shared allocator inside the
// pool. The observer is registered for the lifetime of this object.
class LoopPool : public ActorPoolInterface, private ray_utils::WorkerGroupObserver {
public:
    LoopPool(ray_utils::ActorPool& pool, scheduling::WorkerAllocator& allocator);
    ~LoopPool() override;

    LoopPool(const LoopPool&) = delete;
    LoopPool& operator=(const LoopPool&) = delete;

    // ActorPoolInterface (what the autoscaler reads and calls).
    const std::string& name() const override;
    std::size_t slots_per_actor() const override;
    void set_num_slots_per_actor(std::size_t target) override;

    // ActorPool.add_actor_to_create(worker) (actor_pool.py 630-631). The group is kept by id: the allocator needs
    // the full WorkerGroup, which the pool does not store, when the pool adds the group in update().
    void add_actor_to_create(const scheduling::WorkerGroup& worker) override;

    // ActorPool.add_actor_to_delete(worker) (actor_pool.py 627-628).
    void add_actor_to_delete(const scheduling::WorkerGroup& worker) override;

    // ActorPool.delete_worker_groups() (streaming.py line 669).
    void delete_worker_groups();
    // ActorPool.update() (streaming.py line 674).
    void update();

    // ActorPool.stop() (actor_pool.py 1496-1526). Every worker group is deleted in insertion order: the actors are
    // killed and the allocator releases the group (through the observer). The queues and the used slots are
    // already empty at the call sites, so there is nothing else to clear.
    void stop();

private:
    // ActorPool._add_worker_group: self._allocator.add_worker(worker) (actor_pool.py line 787).
    void on_worker_group_added(const ray_utils::WorkerGroupSpec& spec) override;
    // ActorPool._delete_worker_group: self._allocator.remove_worker(id) (actor_pool.py line 1108).
    void on_worker_group_removed(const std::string& worker_group_id) override;

    ray_utils::ActorPool& pool_;
    scheduling::WorkerAllocator& allocator_;
    std::map<std::string, scheduling::WorkerGroup> requested_;
};

// The completed tasks of a pool, in the order upstream's pop_all_deque_elements returns them: completed_tasks is
// popped from the right, so the last completed task comes first. Empties the pool's completed tasks.
std::vector<Task> pop_all_completed_tasks(ray_utils::ActorPool& pool);

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_LOOP_POOL_H
