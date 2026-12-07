#ifndef CURATOR_CORE_CONSTANTS_H
#define CURATOR_CORE_CONSTANTS_H

#include <string>

namespace curator {

// Port of nemo_curator/core/constants.py: Ray/Serve default ports and timeouts.

long long default_ray_port();
long long default_ray_dashboard_port();
const std::string& default_ray_temp_dir();
long long default_ray_metrics_port();
const std::string& default_ray_dashboard_host();
long long default_ray_client_server_port();
long long default_ray_autoscaler_metric_port();
long long default_ray_dashboard_metric_port();
long long default_ray_serve_haproxy_metrics_port();
long long default_ray_serve_haproxy_stats_port();
long long default_ray_min_worker_port();
long long default_ray_max_worker_port();
long long ray_cluster_start_verification_timeout();
long long default_serve_port();
long long default_serve_health_timeout_s();

}  // namespace curator

#endif  // CURATOR_CORE_CONSTANTS_H
