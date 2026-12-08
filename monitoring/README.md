# UrbanFlow — independent local monitoring lab

A standalone Linux Docker Compose lab, not an override of the team's Compose. No Kafka, Spark, HDFS, ClickHouse or team data is required. Uses the image tags previously available on the local machine. These are local test versions, not a production version recommendation.

## Run (optional; no need to run today)

From this directory:

```bash
docker compose config --quiet
docker compose up -d
docker compose ps
```

Prometheus: http://localhost:9091/targets — expect three UP targets (prometheus, node, cadvisor).
Grafana: http://localhost:3001 — initial login admin/admin; change password. Prometheus data source is provisioned. In Explore, select Prometheus and run `up`, then individual queries from `queries.promql`. Rate queries need multiple scrapes. Check labels and filesystem mountpoints on this host.

Stop: `docker compose down` (retains named volumes). Do not use `down -v` unless you intend to delete lab history. The separate project name and ports avoid the original UrbanFlow Compose by design; check ports first. This lab has its own Grafana instance, not the team's final one.

## Local-only security and limits

cAdvisor requires elevated host access in this example; it can observe other Docker workloads. Use only on your own trusted Linux Docker host, never deploy this unchanged on a shared server. Host mounts and /dev/kmsg assume standard Linux Docker; verify paths, device and cgroup compatibility. Node Exporter uses host PID and read-only root mount; host network metrics are intentionally omitted until network namespace configuration is verified. No exporter ports are published; UI ports bind to loopback. Do not expose publicly or commit passwords/tokens. Coordinate permissions, images and network with infra owner before integration.

## Integration later

Use one shared Grafana and Prometheus. Adapt the final compose/network and merge the datasource config; do not launch the lab Grafana as a second production instance. Add Kafka/Spark/ClickHouse/HDFS metrics targets only when endpoints and metric names are verified. No changes to SQL are necessary just to add Prometheus. Application metrics and exact reject rates still require a confirmed contract. This package was statically checked, not run against Docker here.

References: https://github.com/prometheus/node_exporter ; https://github.com/google/cadvisor/blob/master/docs/running.md ; https://grafana.com/docs/grafana/latest/administration/provisioning/
