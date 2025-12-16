# ScyllaDB Cluster Health Monitor

A comprehensive Python tool that monitors ScyllaDB cluster health by scraping Prometheus metrics from each node and performing intelligent health analysis.

## Features

### 🔍 Automatic Node Discovery
- Connects to ScyllaDB via CQL to automatically discover all cluster nodes
- No need to manually maintain a list of node IPs
- Supports authentication (username/password)

### 📊 Comprehensive Metrics Collection
- Scrapes Prometheus metrics from each node's `/metrics` endpoint (default port 9180)
- Parallel scraping for fast data collection
- Handles connection failures gracefully

### 🏥 Intelligent Health Analysis
The tool performs 14+ health checks across multiple categories:

| Category | What It Monitors | Why It Matters |
|----------|-----------------|----------------|
| **Node Mode** | Operation mode (NORMAL, STARTING, JOINING, etc.) | Detects nodes not in normal operation |
| **Memory** | Utilization %, dirty memory | High memory = potential OOM risk |
| **CPU** | Reactor utilization per shard | Identifies CPU bottlenecks |
| **Cache** | Hit rate (partition/row cache) | Low hit rate = more disk I/O |
| **Latency** | P99 read/write latencies | User experience indicator |
| **Compaction** | Pending tasks, backlog | Backlog = degraded read performance |
| **Hints** | Pending, dropped, errors | Dropped hints = data inconsistency risk |
| **Timeouts** | Read/write timeout counters | Indicates overload or network issues |
| **Gossip** | Live vs unreachable nodes | Cluster communication health |
| **LSA** | Log-Structured Allocator occupancy | Memory management health |
| **Read Queue** | Queued/active reads | Request backpressure indicator |
| **Commitlog** | Pending flushes, blocked requests | Write path bottleneck |
| **Transport** | Connections, shed requests | Client connection health |
| **Raft** | Group0 consensus status | Cluster coordination health |

### 📈 Cluster-Wide Aggregation
- Total operations (reads, writes, CQL operations)
- Cluster-wide memory utilization
- Aggregate cache statistics
- Compaction status across all nodes
- I/O statistics

## Installation

```bash
# Clone or download the script
git clone <repo> && cd scylladb-health-monitor

# Install dependencies
pip install -r requirements.txt

# Or install just the required driver
pip install scylla-driver
```

> **Note**: The `scylla-driver` is a fork of `cassandra-driver` optimized for ScyllaDB with shard-aware routing and other ScyllaDB-specific features.

## Usage

### Basic Usage

```bash
# Single contact point
python scylladb_health_monitor.py --scylla-contact-points 192.168.1.100

# Multiple contact points
python scylladb_health_monitor.py --scylla-contact-points 192.168.1.100,192.168.1.101,192.168.1.102
```

### With Authentication

```bash
python scylladb_health_monitor.py \
    --scylla-contact-points node1.example.com \
    --scylla-user cassandra \
    --scylla-password mysecretpassword
```

### Custom Ports

```bash
python scylladb_health_monitor.py \
    --scylla-contact-points 10.0.0.1 \
    --scylla-port 9142 \
    --scylla-prometheus-port 9280
```

### Output Formats

```bash
# Human-readable text (default)
python scylladb_health_monitor.py --scylla-contact-points localhost

# JSON output (for integration with monitoring systems)
python scylladb_health_monitor.py --scylla-contact-points localhost --output json

# Detailed report (shows all checks, not just failures)
python scylladb_health_monitor.py --scylla-contact-points localhost --detailed
```

### Continuous Monitoring

```bash
# Check every 60 seconds
python scylladb_health_monitor.py --scylla-contact-points localhost --watch 60
```

### Custom Thresholds

```bash
python scylladb_health_monitor.py --scylla-contact-points localhost \
    --memory-warning 85 \
    --memory-critical 98 \
    --cpu-warning 75 \
    --cache-warning 60
```

## Sample Output

### Text Output

```
================================================================================
SCYLLADB CLUSTER HEALTH REPORT - 2024-01-15 14:30:45
================================================================================

Overall Status: WARNING
Summary: Nodes: 3 healthy, 0 unreachable | Checks: 0 critical, 2 warnings, 40 ok

--------------------------------------------------------------------------------
HEALTH CHECKS:
--------------------------------------------------------------------------------

  Node: 192.168.1.100
    [WARNING ] compaction: Compaction: 25 pending, 2 active, backlog=15234
    [WARNING ] cache_hit_rate: Cache hit rate: 68.5% (hits=1234567, misses=567890)

  Node: 192.168.1.101
    All 14 checks passed

  Node: 192.168.1.102
    All 14 checks passed

================================================================================

================================================================================
CLUSTER METRICS SUMMARY
================================================================================

  Cluster: 3/3 nodes healthy

  Operations (total counts):
    Reads: 45,678,901 (failed: 123)
    Writes: 23,456,789 (failed: 45)
    CQL: 12,345,678 reads, 5,678,901 inserts, 2,345,678 updates, 123,456 deletes

  Memory:
    Total: 96.00 GB
    Used: 72.50 GB (75.5%)
    Free: 23.50 GB

  Cache:
    Hit Rate: 85.3%
    Size: 24.00 / 32.00 GB

  Compaction:
    Pending: 25, Active: 2
    Completed: 12,345, Failed: 0

================================================================================
```

### JSON Output

```json
{
  "timestamp": "2024-01-15T14:30:45.123456",
  "status": "WARNING",
  "summary": "Nodes: 3 healthy, 0 unreachable | Checks: 0 critical, 2 warnings, 40 ok",
  "checks": [
    {
      "name": "compaction",
      "status": "WARNING",
      "message": "Compaction: 25 pending, 2 active, backlog=15234",
      "value": 25,
      "threshold": 20,
      "node": "192.168.1.100"
    }
  ],
  "metrics_summary": {
    "cluster": {"total_nodes": 3, "healthy_nodes": 3, "failed_nodes": 0},
    "operations": {...},
    "memory": {...},
    "cache": {...},
    "compaction": {...},
    "io": {...}
  }
}
```

## Exit Codes

| Code | Status | Meaning |
|------|--------|---------|
| 0 | HEALTHY/OK | All checks passed |
| 1 | WARNING | Some checks have warnings |
| 2 | CRITICAL | Critical issues detected |
| 3 | UNKNOWN | Unable to determine status |

## Integration Examples

### Nagios/Icinga

```bash
#!/bin/bash
python /opt/monitoring/scylladb_health_monitor.py \
    --scylla-contact-points "$1" \
    --quiet \
    --output json | jq -r '.status'
exit $?
```

### Prometheus Alertmanager (via pushgateway)

```bash
# Run periodically via cron
python scylladb_health_monitor.py --scylla-contact-points node1 --output json | \
    python -c "import sys,json; d=json.load(sys.stdin); print(f'scylladb_health_status {0 if d[\"status\"]==\"HEALTHY\" else 1}')" | \
    curl --data-binary @- http://pushgateway:9091/metrics/job/scylladb_health
```

### Slack Alerts

```python
import json
import requests
import subprocess

result = subprocess.run(
    ["python", "scylladb_health_monitor.py", 
     "--scylla-contact-points", "node1,node2,node3",
     "--output", "json"],
    capture_output=True, text=True
)

health = json.loads(result.stdout)

if health["status"] != "HEALTHY":
    critical_checks = [c for c in health["checks"] if c["status"] == "CRITICAL"]
    message = {
        "text": f"⚠️ ScyllaDB Cluster Alert: {health['status']}",
        "blocks": [
            {"type": "section", "text": {"type": "mrkdwn", "text": f"*Status:* {health['status']}\n*Summary:* {health['summary']}"}}
        ]
    }
    requests.post(SLACK_WEBHOOK_URL, json=message)
```

## Key Metrics Explained

### Why These Metrics Matter

1. **Cache Hit Rate** - Low cache hit rate means more disk reads, increasing latency. Target: >80%

2. **Compaction Backlog** - High backlog means read amplification (more SSTables to scan). Can cause increased latency.

3. **Hints** - When a node is unreachable, hints are stored. Dropped hints mean potential data loss on recovery.

4. **LSA Occupancy** - The Log-Structured Allocator manages memory for memtables and caches. High occupancy can trigger memory pressure.

5. **Read/Write Timeouts** - Increasing timeout rate indicates cluster overload or network issues.

6. **Gossip Unreachable** - Indicates potential network partitions or failed nodes.

7. **Reactor Utilization** - Each Scylla shard has a reactor. High utilization (>80%) indicates CPU saturation.

### Thresholds Reference

| Metric | Warning | Critical | Notes |
|--------|---------|----------|-------|
| Memory Utilization | 80% | 95% | Of total allocated memory |
| CPU (Reactor) Utilization | 70% | 90% | Per-shard maximum |
| Cache Hit Rate | <70% | <50% | Minimum acceptable |
| Read Latency P99 | 10ms | 50ms | Microseconds from Scylla |
| Write Latency P99 | 5ms | 25ms | Microseconds from Scylla |
| Compaction Pending | 20 | 100 | Tasks waiting |
| Hints Pending | 1000 | 10000 | Per node |
| LSA Occupancy | 80% | 95% | Memory segment usage |
| Gossip Unreachable | 1 | 2 | Number of unreachable nodes |

## ScyllaDB Prometheus Metrics Reference

The tool monitors over 490 metrics exposed by ScyllaDB. Key metric prefixes:

- `scylla_cache_*` - Row/partition cache statistics
- `scylla_compaction_manager_*` - Compaction status
- `scylla_cql_*` - CQL query statistics
- `scylla_database_*` - Database-level metrics
- `scylla_gossip_*` - Gossip protocol status
- `scylla_hints_manager_*` - Hints storage and delivery
- `scylla_io_queue_*` - I/O scheduler metrics
- `scylla_lsa_*` - Log-Structured Allocator metrics
- `scylla_memory_*` - Memory allocation stats
- `scylla_reactor_*` - Seastar reactor metrics
- `scylla_storage_proxy_*` - Coordinator-level metrics
- `scylla_transport_*` - CQL transport layer

Full metrics documentation: https://knadh.github.io/scylladb-metrics/

## Troubleshooting

### Connection Issues

```bash
# Test CQL connectivity
cqlsh node1.example.com 9042 -u cassandra -p password

# Test Prometheus endpoint
curl -s http://node1.example.com:9180/metrics | head -20
```

### Common Issues

1. **"scylla-driver not installed"** - Run `pip install scylla-driver`

2. **"Connection refused on port 9180"** - Verify Prometheus is enabled in ScyllaDB config

3. **"No nodes discovered"** - Check that `system.peers` and `system.local` are accessible

4. **Timeouts** - Increase `--scrape-timeout` for slow networks

5. **Import errors with cassandra-driver** - If you have `cassandra-driver` installed, uninstall it first: `pip uninstall cassandra-driver && pip install scylla-driver`

## Contributing

Contributions welcome! Areas for improvement:

- [ ] Historical metric comparison (rate calculations)
- [ ] Alerting integrations (PagerDuty, Opsgenie)
- [ ] Grafana dashboard generation
- [ ] Per-keyspace/table metrics analysis
- [ ] Repair status monitoring

## License

MIT License - See LICENSE file for details.

## Acknowledgments

- ScyllaDB team for excellent Prometheus integration
- [knadh/scylladb-metrics](https://github.com/knadh/scylladb-metrics) for metrics documentation
