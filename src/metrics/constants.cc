#include "curator/metrics/constants.h"

#include <string>

namespace curator {
namespace {
const std::string metrics_path_prefix = "/tmp/nemo_curator_metrics_";
const std::string grafana_version_data = "12.0.2";
const std::string prometheus_yaml_template_data = "\nglobal:\n  scrape_interval: 10s # Set the scrape interval to every 10 seconds. Default is every 1 minute.\n  evaluation_interval: 10s # Evaluate rules every 10 seconds. The default is every 1 minute.\n  # scrape_timeout is set to the global default (10s).\n\nscrape_configs:\n# Scrape from each Ray node as defined in the service_discovery.json provided by Ray.\n- job_name: 'ray'\n  file_sd_configs: []\n";
const std::string prometheus_port_file_data = "prometheus_port.txt";
const std::string prometheus_pid_file_data = "prometheus.pid";
const std::string grafana_port_file_data = "grafana_port.txt";
const std::string grafana_pid_file_data = "grafana.pid";
const std::string grafana_ini_template_data = "\n[security]\nallow_embedding = true\n\n[auth.anonymous]\nenabled = true\norg_name = Main Org.\norg_role = Viewer\n\n[paths]\nprovisioning = {provisioning_path}\n\n[server]\nhttp_port = {grafana_web_port}\n";
const std::string grafana_dashboard_yaml_template_data = "\n\napiVersion: 1\n\nproviders:\n  - name: Ray    # Default dashboards provided by OSS Ray\n    folder: Ray\n    type: file\n    options:\n      path: {dashboards_path}\n";
const std::string grafana_datasource_yaml_template_data = "\napiVersion: 1\ndatasources:\n- access: proxy\n  isDefault: true\n  jsonData: {{}}\n  name: Prometheus\n  secureJsonData: {{}}\n  type: prometheus\n  url: {prometheus_url}\n";
const long long default_prometheus_web_port_data = 9090;
const long long default_grafana_web_port_data = 3000;
}  // namespace

std::string default_nemo_curator_metrics_path(long long uid) {
    return metrics_path_prefix + std::to_string(uid);
}

const std::string& grafana_version() {
    return grafana_version_data;
}

const std::string& prometheus_yaml_template() {
    return prometheus_yaml_template_data;
}

const std::string& prometheus_port_file() {
    return prometheus_port_file_data;
}

const std::string& prometheus_pid_file() {
    return prometheus_pid_file_data;
}

const std::string& grafana_port_file() {
    return grafana_port_file_data;
}

const std::string& grafana_pid_file() {
    return grafana_pid_file_data;
}

const std::string& grafana_ini_template() {
    return grafana_ini_template_data;
}

const std::string& grafana_dashboard_yaml_template() {
    return grafana_dashboard_yaml_template_data;
}

const std::string& grafana_datasource_yaml_template() {
    return grafana_datasource_yaml_template_data;
}

long long default_prometheus_web_port() {
    return default_prometheus_web_port_data;
}

long long default_grafana_web_port() {
    return default_grafana_web_port_data;
}

}  // namespace curator
