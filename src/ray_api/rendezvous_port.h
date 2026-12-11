#ifndef CURATOR_RAY_API_RENDEZVOUS_PORT_H
#define CURATOR_RAY_API_RENDEZVOUS_PORT_H

// The Ray remote function behind RayActorRuntime::pick_rendezvous (ray_actor_runtime.cc). It is registered with
// RAY_REMOTE in ray_worker.cc, so the driver and the workers share it through libcurator-ray-worker.so.

#include <vector>

// Runs on the node its task is pinned to (the node:<ip> resource). It returns a TCP port that the node's OS reports as
// free and that is not in used_ports: up to 100 picks (curator::choose_rendezvous_port, the upstream retry rule of
// _get_rendevous_params_for_node). It throws std::runtime_error when no pick is free or a socket call fails, so the
// caller's Get raises and nothing is returned for the node.
long long PickRendezvousPort(std::vector<long long> used_ports);

#endif  // CURATOR_RAY_API_RENDEZVOUS_PORT_H
