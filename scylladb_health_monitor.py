#!/usr/bin/env python3
"""
ScyllaDB Cluster Health Monitor

A comprehensive tool that:
1. Connects to a ScyllaDB cluster via CQL to discover all nodes
2. Scrapes Prometheus metrics from each node
3. Analyzes metrics to determine cluster health
4. Provides actionable insights and alerts

Author: Claude (Anthropic)
License: MIT
"""

import argparse
import sys
import time
import json
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple, Any
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
import re
import urllib.request
import urllib.error
import ssl

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================================
# DATA CLASSES
# ============================================================================

@dataclass
class PrometheusMetric:
    """Represents a single Prometheus metric with its labels and value."""
    name: str
    labels: Dict[str, str]
    value: float
    metric_type: str = "gauge"
    help_text: str = ""
    
    def label_str(self) -> str:
        """Return labels as a string for display."""
        if not self.labels:
            return ""
        return "{" + ", ".join(f'{k}="{v}"' for k, v in self.labels.items()) + "}"


@dataclass
class NodeMetrics:
    """Holds all metrics for a single ScyllaDB node."""
    host: str
    port: int
    scrape_time: datetime
    metrics: Dict[str, List[PrometheusMetric]] = field(default_factory=dict)
    scrape_duration_ms: float = 0.0
    error: Optional[str] = None
    
    def get_metric(self, name: str, labels: Optional[Dict[str, str]] = None) -> Optional[PrometheusMetric]:
        """Get a specific metric by name and optional label filter."""
        if name not in self.metrics:
            return None
        for metric in self.metrics[name]:
            if labels is None:
                return metric
            if all(metric.labels.get(k) == v for k, v in labels.items()):
                return metric
        return None
    
    def get_metric_value(self, name: str, labels: Optional[Dict[str, str]] = None, default: float = 0.0) -> float:
        """Get the value of a specific metric."""
        metric = self.get_metric(name, labels)
        return metric.value if metric else default
    
    def sum_metric(self, name: str) -> float:
        """Sum all values for a metric across all shards/labels."""
        if name not in self.metrics:
            return 0.0
        return sum(m.value for m in self.metrics[name])


@dataclass
class HealthCheck:
    """Represents a single health check result."""
    name: str
    status: str  # "OK", "WARNING", "CRITICAL"
    message: str
    value: Optional[float] = None
    threshold: Optional[float] = None
    node: Optional[str] = None


@dataclass
class ClusterHealth:
    """Overall cluster health assessment."""
    status: str  # "HEALTHY", "WARNING", "CRITICAL", "UNKNOWN"
    checks: List[HealthCheck] = field(default_factory=list)
    summary: str = ""
    timestamp: datetime = field(default_factory=datetime.now)


# ============================================================================
# PROMETHEUS SCRAPER
# ============================================================================

class PrometheusScraper:
    """Scrapes and parses Prometheus metrics from ScyllaDB nodes."""
    
    def __init__(self, timeout: int = 30):
        self.timeout = timeout
        # Create SSL context that doesn't verify certificates (for self-signed)
        self.ssl_context = ssl.create_default_context()
        self.ssl_context.check_hostname = False
        self.ssl_context.verify_mode = ssl.CERT_NONE
    
    def scrape(self, host: str, port: int = 9180) -> NodeMetrics:
        """Scrape metrics from a single node."""
        start_time = time.time()
        node_metrics = NodeMetrics(
            host=host,
            port=port,
            scrape_time=datetime.now()
        )
        
        url = f"http://{host}:{port}/metrics"
        
        try:
            request = urllib.request.Request(url)
            request.add_header('Accept', 'text/plain')
            
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                content = response.read().decode('utf-8')
            
            node_metrics.metrics = self._parse_metrics(content)
            node_metrics.scrape_duration_ms = (time.time() - start_time) * 1000
            
            logger.info(f"Successfully scraped {len(node_metrics.metrics)} metric families from {host}:{port}")
            
        except urllib.error.URLError as e:
            node_metrics.error = f"Connection error: {e.reason}"
            logger.error(f"Failed to scrape {host}:{port}: {e.reason}")
        except Exception as e:
            node_metrics.error = f"Error: {str(e)}"
            logger.error(f"Failed to scrape {host}:{port}: {e}")
        
        return node_metrics
    
    def _parse_metrics(self, content: str) -> Dict[str, List[PrometheusMetric]]:
        """Parse Prometheus text format into structured metrics."""
        metrics: Dict[str, List[PrometheusMetric]] = defaultdict(list)
        current_help = ""
        current_type = "gauge"
        
        for line in content.split('\n'):
            line = line.strip()
            
            if not line or line.startswith('#'):
                if line.startswith('# HELP'):
                    parts = line[7:].split(' ', 1)
                    current_help = parts[1] if len(parts) > 1 else ""
                elif line.startswith('# TYPE'):
                    parts = line[7:].split(' ', 1)
                    current_type = parts[1] if len(parts) > 1 else "gauge"
                continue
            
            # Parse metric line: metric_name{labels} value
            match = re.match(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\s+([+-]?[0-9]*\.?[0-9]+(?:[eE][+-]?[0-9]+)?|NaN|[+-]Inf)$', line)
            if match:
                name = match.group(1)
                labels_str = match.group(2) or ""
                value_str = match.group(3)
                
                # Parse labels
                labels = {}
                if labels_str:
                    # Remove braces and parse key-value pairs
                    labels_content = labels_str[1:-1]
                    for label_match in re.finditer(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"', labels_content):
                        labels[label_match.group(1)] = label_match.group(2)
                
                # Parse value
                try:
                    if value_str == 'NaN':
                        value = float('nan')
                    elif value_str == '+Inf':
                        value = float('inf')
                    elif value_str == '-Inf':
                        value = float('-inf')
                    else:
                        value = float(value_str)
                except ValueError:
                    continue
                
                metric = PrometheusMetric(
                    name=name,
                    labels=labels,
                    value=value,
                    metric_type=current_type,
                    help_text=current_help
                )
                metrics[name].append(metric)
        
        return dict(metrics)


# ============================================================================
# CLUSTER DISCOVERY
# ============================================================================

class ClusterDiscovery:
    """Discovers ScyllaDB cluster nodes via CQL."""
    
    def __init__(self, contact_points: List[str], port: int = 9042,
                 username: Optional[str] = None, password: Optional[str] = None):
        self.contact_points = contact_points
        self.port = port
        self.username = username
        self.password = password
        self._cluster = None
        self._session = None
    
    def discover_nodes(self) -> List[str]:
        """
        Discover all nodes in the cluster.
        Returns a list of node IP addresses.
        """
        try:
            from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
            from cassandra.auth import PlainTextAuthProvider
            from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
        except ImportError:
            logger.error("scylla-driver not installed. Install with: pip install scylla-driver")
            raise
        
        auth_provider = None
        if self.username and self.password:
            auth_provider = PlainTextAuthProvider(
                username=self.username,
                password=self.password
            )
        
        try:
            # Use ScyllaDB-optimized execution profile
            profile = ExecutionProfile(
                load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy())
            )
            
            self._cluster = Cluster(
                contact_points=self.contact_points,
                port=self.port,
                auth_provider=auth_provider,
                execution_profiles={EXEC_PROFILE_DEFAULT: profile}
            )
            self._session = self._cluster.connect()
            
            # Get all nodes from system.peers and add the connected node
            nodes = set()
            
            # Add the local node
            local_result = self._session.execute("SELECT listen_address, rpc_address FROM system.local")
            for row in local_result:
                # Prefer rpc_address, fall back to listen_address
                addr = str(row.rpc_address or row.listen_address)
                if addr and addr != '0.0.0.0':
                    nodes.add(addr)
            
            # Add peer nodes
            peers_result = self._session.execute("SELECT peer, rpc_address FROM system.peers")
            for row in peers_result:
                # Prefer rpc_address, fall back to peer address
                addr = str(row.rpc_address or row.peer)
                if addr and addr != '0.0.0.0':
                    nodes.add(addr)
            
            logger.info(f"Discovered {len(nodes)} nodes in cluster: {nodes}")
            return list(nodes)
            
        except Exception as e:
            logger.error(f"Failed to discover cluster nodes: {e}")
            raise
        finally:
            self.close()
    
    def close(self):
        """Close the cluster connection."""
        if self._session:
            self._session.shutdown()
        if self._cluster:
            self._cluster.shutdown()


# ============================================================================
# HEALTH ANALYZER
# ============================================================================

class HealthAnalyzer:
    """Analyzes ScyllaDB metrics to determine cluster health."""
    
    # Thresholds for various metrics
    THRESHOLDS = {
        # Memory thresholds (as percentage)
        'memory_utilization_warning': 80,
        'memory_utilization_critical': 95,
        
        # CPU thresholds (as percentage)
        'cpu_utilization_warning': 70,
        'cpu_utilization_critical': 90,
        
        # Cache hit rate (minimum acceptable)
        'cache_hit_rate_warning': 70,
        'cache_hit_rate_critical': 50,
        
        # Latency thresholds (in milliseconds)
        'read_latency_warning_ms': 10,
        'read_latency_critical_ms': 50,
        'write_latency_warning_ms': 5,
        'write_latency_critical_ms': 25,
        
        # Compaction backlog
        'compaction_pending_warning': 20,
        'compaction_pending_critical': 100,
        
        # Hints (number pending)
        'hints_pending_warning': 1000,
        'hints_pending_critical': 10000,
        
        # Timeouts per minute (approximate)
        'timeout_rate_warning': 10,
        'timeout_rate_critical': 100,
        
        # Queue lengths
        'read_queue_warning': 10,
        'read_queue_critical': 50,
        
        # LSA (Log-Structured Allocator) occupancy
        'lsa_occupancy_warning': 80,
        'lsa_occupancy_critical': 95,
        
        # Gossip unreachable nodes
        'gossip_unreachable_warning': 1,
        'gossip_unreachable_critical': 2,
    }
    
    def __init__(self, thresholds: Optional[Dict[str, float]] = None):
        self.thresholds = {**self.THRESHOLDS, **(thresholds or {})}
    
    def analyze_cluster(self, all_node_metrics: List[NodeMetrics]) -> ClusterHealth:
        """Perform comprehensive health analysis on all nodes."""
        all_checks: List[HealthCheck] = []
        
        # Filter out nodes with errors
        healthy_nodes = [nm for nm in all_node_metrics if nm.error is None]
        failed_nodes = [nm for nm in all_node_metrics if nm.error is not None]
        
        # Check for node scrape failures
        for node in failed_nodes:
            all_checks.append(HealthCheck(
                name="node_scrape",
                status="CRITICAL",
                message=f"Failed to scrape metrics: {node.error}",
                node=node.host
            ))
        
        # Analyze each healthy node
        for node_metrics in healthy_nodes:
            all_checks.extend(self._analyze_node(node_metrics))
        
        # Determine overall status
        critical_count = sum(1 for c in all_checks if c.status == "CRITICAL")
        warning_count = sum(1 for c in all_checks if c.status == "WARNING")
        
        if critical_count > 0:
            overall_status = "CRITICAL"
        elif warning_count > 0:
            overall_status = "WARNING"
        elif len(healthy_nodes) == 0:
            overall_status = "UNKNOWN"
        else:
            overall_status = "HEALTHY"
        
        # Build summary
        summary_parts = [
            f"Nodes: {len(healthy_nodes)} healthy, {len(failed_nodes)} unreachable",
            f"Checks: {critical_count} critical, {warning_count} warnings, {len(all_checks) - critical_count - warning_count} ok"
        ]
        
        return ClusterHealth(
            status=overall_status,
            checks=all_checks,
            summary=" | ".join(summary_parts)
        )
    
    def _analyze_node(self, nm: NodeMetrics) -> List[HealthCheck]:
        """Analyze metrics for a single node."""
        checks = []
        host = nm.host
        
        # 1. Node Operation Mode
        checks.append(self._check_node_mode(nm))
        
        # 2. Memory Analysis
        checks.extend(self._check_memory(nm))
        
        # 3. CPU Utilization
        checks.append(self._check_cpu(nm))
        
        # 4. Cache Performance
        checks.append(self._check_cache_hit_rate(nm))
        
        # 5. Read/Write Latency
        checks.extend(self._check_latencies(nm))
        
        # 6. Compaction Status
        checks.append(self._check_compaction(nm))
        
        # 7. Hints Status
        checks.append(self._check_hints(nm))
        
        # 8. Timeout Rates
        checks.extend(self._check_timeouts(nm))
        
        # 9. Gossip Status
        checks.append(self._check_gossip(nm))
        
        # 10. LSA Memory
        checks.append(self._check_lsa(nm))
        
        # 11. Read Queue
        checks.append(self._check_read_queue(nm))
        
        # 12. Commitlog Status
        checks.append(self._check_commitlog(nm))
        
        # 13. Transport Connections
        checks.append(self._check_transport(nm))
        
        # 14. Raft Status
        checks.append(self._check_raft(nm))
        
        # Set node for all checks
        for check in checks:
            check.node = host
        
        return checks
    
    def _check_node_mode(self, nm: NodeMetrics) -> HealthCheck:
        """Check node operation mode."""
        mode_value = nm.get_metric_value("scylla_node_operation_mode", default=-1)
        mode_names = {
            0: "UNKNOWN", 1: "STARTING", 2: "JOINING", 3: "NORMAL",
            4: "LEAVING", 5: "DECOMMISSIONED", 6: "DRAINING", 7: "DRAINED", 8: "MOVING"
        }
        mode_name = mode_names.get(int(mode_value), f"UNKNOWN({mode_value})")
        
        if mode_value == 3:  # NORMAL
            return HealthCheck("node_mode", "OK", f"Node is in {mode_name} mode", mode_value)
        elif mode_value in [1, 2, 8]:  # STARTING, JOINING, MOVING
            return HealthCheck("node_mode", "WARNING", f"Node is in {mode_name} mode", mode_value)
        else:
            return HealthCheck("node_mode", "CRITICAL", f"Node is in {mode_name} mode", mode_value)
    
    def _check_memory(self, nm: NodeMetrics) -> List[HealthCheck]:
        """Check memory utilization."""
        checks = []
        
        total_mem = nm.get_metric_value("scylla_memory_total_memory")
        free_mem = nm.get_metric_value("scylla_memory_free_memory")
        
        if total_mem > 0:
            used_pct = ((total_mem - free_mem) / total_mem) * 100
            
            if used_pct >= self.thresholds['memory_utilization_critical']:
                status = "CRITICAL"
            elif used_pct >= self.thresholds['memory_utilization_warning']:
                status = "WARNING"
            else:
                status = "OK"
            
            checks.append(HealthCheck(
                name="memory_utilization",
                status=status,
                message=f"Memory utilization: {used_pct:.1f}%",
                value=used_pct,
                threshold=self.thresholds['memory_utilization_warning']
            ))
        
        # Check dirty memory
        dirty_bytes = nm.get_metric_value("scylla_memory_dirty_bytes")
        if total_mem > 0 and dirty_bytes > 0:
            dirty_pct = (dirty_bytes / total_mem) * 100
            if dirty_pct > 50:
                checks.append(HealthCheck(
                    name="dirty_memory",
                    status="WARNING",
                    message=f"High dirty memory: {dirty_pct:.1f}% ({dirty_bytes / (1024**3):.2f} GB)",
                    value=dirty_pct
                ))
        
        return checks
    
    def _check_cpu(self, nm: NodeMetrics) -> HealthCheck:
        """Check CPU utilization."""
        # scylla_reactor_utilization is typically per-shard, we need to aggregate
        utilization_metrics = nm.metrics.get("scylla_reactor_utilization", [])
        
        if utilization_metrics:
            # Get the maximum utilization across all shards
            max_util = max(m.value for m in utilization_metrics) * 100  # Convert to percentage
            avg_util = (sum(m.value for m in utilization_metrics) / len(utilization_metrics)) * 100
            
            if max_util >= self.thresholds['cpu_utilization_critical']:
                status = "CRITICAL"
            elif max_util >= self.thresholds['cpu_utilization_warning']:
                status = "WARNING"
            else:
                status = "OK"
            
            return HealthCheck(
                name="cpu_utilization",
                status=status,
                message=f"CPU utilization: max={max_util:.1f}%, avg={avg_util:.1f}% ({len(utilization_metrics)} shards)",
                value=max_util,
                threshold=self.thresholds['cpu_utilization_warning']
            )
        
        return HealthCheck("cpu_utilization", "OK", "CPU utilization metrics not available")
    
    def _check_cache_hit_rate(self, nm: NodeMetrics) -> HealthCheck:
        """Check cache hit rate."""
        hits = nm.sum_metric("scylla_cache_partition_hits")
        misses = nm.sum_metric("scylla_cache_partition_misses")
        
        if hits + misses > 0:
            hit_rate = (hits / (hits + misses)) * 100
            
            if hit_rate < self.thresholds['cache_hit_rate_critical']:
                status = "CRITICAL"
            elif hit_rate < self.thresholds['cache_hit_rate_warning']:
                status = "WARNING"
            else:
                status = "OK"
            
            return HealthCheck(
                name="cache_hit_rate",
                status=status,
                message=f"Cache hit rate: {hit_rate:.1f}% (hits={hits:.0f}, misses={misses:.0f})",
                value=hit_rate,
                threshold=self.thresholds['cache_hit_rate_warning']
            )
        
        return HealthCheck("cache_hit_rate", "OK", "No cache activity yet")
    
    def _check_latencies(self, nm: NodeMetrics) -> List[HealthCheck]:
        """Check read and write latencies."""
        checks = []
        
        # Note: Latencies are typically in histogram format, we'll look at the sum/count for averages
        # For a real implementation, you'd want to look at specific percentiles
        
        # Check coordinator read latency from the summary if available
        read_latency_metrics = nm.metrics.get("scylla_storage_proxy_coordinator_read_latency", [])
        write_latency_metrics = nm.metrics.get("scylla_storage_proxy_coordinator_write_latency", [])
        
        # For demonstration, we'll use the column_family read/write latencies
        # These are histograms, so we need to interpret them properly
        
        cf_read_latency = nm.metrics.get("scylla_column_family_read_latency_summary", [])
        cf_write_latency = nm.metrics.get("scylla_column_family_write_latency_summary", [])
        
        # Look for 99th percentile latencies (quantile="0.99" or similar)
        for metric in cf_read_latency:
            if metric.labels.get("quantile") == "0.99":
                latency_ms = metric.value / 1000  # Convert from microseconds
                if latency_ms >= self.thresholds['read_latency_critical_ms']:
                    status = "CRITICAL"
                elif latency_ms >= self.thresholds['read_latency_warning_ms']:
                    status = "WARNING"
                else:
                    status = "OK"
                
                checks.append(HealthCheck(
                    name="read_latency_p99",
                    status=status,
                    message=f"P99 read latency: {latency_ms:.2f}ms",
                    value=latency_ms,
                    threshold=self.thresholds['read_latency_warning_ms']
                ))
                break
        else:
            checks.append(HealthCheck("read_latency_p99", "OK", "Read latency metrics not available"))
        
        for metric in cf_write_latency:
            if metric.labels.get("quantile") == "0.99":
                latency_ms = metric.value / 1000  # Convert from microseconds
                if latency_ms >= self.thresholds['write_latency_critical_ms']:
                    status = "CRITICAL"
                elif latency_ms >= self.thresholds['write_latency_warning_ms']:
                    status = "WARNING"
                else:
                    status = "OK"
                
                checks.append(HealthCheck(
                    name="write_latency_p99",
                    status=status,
                    message=f"P99 write latency: {latency_ms:.2f}ms",
                    value=latency_ms,
                    threshold=self.thresholds['write_latency_warning_ms']
                ))
                break
        else:
            checks.append(HealthCheck("write_latency_p99", "OK", "Write latency metrics not available"))
        
        return checks
    
    def _check_compaction(self, nm: NodeMetrics) -> HealthCheck:
        """Check compaction status."""
        pending = nm.sum_metric("scylla_compaction_manager_pending_compactions")
        active = nm.sum_metric("scylla_compaction_manager_compactions")
        backlog = nm.sum_metric("scylla_compaction_manager_backlog")
        
        if pending >= self.thresholds['compaction_pending_critical']:
            status = "CRITICAL"
        elif pending >= self.thresholds['compaction_pending_warning']:
            status = "WARNING"
        else:
            status = "OK"
        
        return HealthCheck(
            name="compaction",
            status=status,
            message=f"Compaction: {int(pending)} pending, {int(active)} active, backlog={backlog:.0f}",
            value=pending,
            threshold=self.thresholds['compaction_pending_warning']
        )
    
    def _check_hints(self, nm: NodeMetrics) -> HealthCheck:
        """Check hints status."""
        pending_sends = nm.sum_metric("scylla_hints_manager_pending_sends")
        dropped = nm.sum_metric("scylla_hints_manager_dropped")
        errors = nm.sum_metric("scylla_hints_manager_errors")
        
        if pending_sends >= self.thresholds['hints_pending_critical'] or dropped > 0:
            status = "CRITICAL"
        elif pending_sends >= self.thresholds['hints_pending_warning']:
            status = "WARNING"
        else:
            status = "OK"
        
        return HealthCheck(
            name="hints",
            status=status,
            message=f"Hints: {int(pending_sends)} pending, {int(dropped)} dropped, {int(errors)} errors",
            value=pending_sends,
            threshold=self.thresholds['hints_pending_warning']
        )
    
    def _check_timeouts(self, nm: NodeMetrics) -> List[HealthCheck]:
        """Check for timeout errors."""
        checks = []
        
        read_timeouts = nm.sum_metric("scylla_storage_proxy_coordinator_read_timeouts")
        write_timeouts = nm.sum_metric("scylla_storage_proxy_coordinator_write_timeouts")
        
        # Note: These are counters, so we can't directly determine rate without historical data
        # For a production system, you'd want to compare with previous scrapes
        
        if read_timeouts > 0:
            checks.append(HealthCheck(
                name="read_timeouts",
                status="WARNING",
                message=f"Total read timeouts: {int(read_timeouts)} (counter - check rate)",
                value=read_timeouts
            ))
        else:
            checks.append(HealthCheck(
                name="read_timeouts",
                status="OK",
                message="No read timeouts recorded"
            ))
        
        if write_timeouts > 0:
            checks.append(HealthCheck(
                name="write_timeouts",
                status="WARNING",
                message=f"Total write timeouts: {int(write_timeouts)} (counter - check rate)",
                value=write_timeouts
            ))
        else:
            checks.append(HealthCheck(
                name="write_timeouts",
                status="OK",
                message="No write timeouts recorded"
            ))
        
        return checks
    
    def _check_gossip(self, nm: NodeMetrics) -> HealthCheck:
        """Check gossip status for unreachable nodes."""
        live = nm.sum_metric("scylla_gossip_live")
        unreachable = nm.sum_metric("scylla_gossip_unreachable")
        
        if unreachable >= self.thresholds['gossip_unreachable_critical']:
            status = "CRITICAL"
        elif unreachable >= self.thresholds['gossip_unreachable_warning']:
            status = "WARNING"
        else:
            status = "OK"
        
        return HealthCheck(
            name="gossip",
            status=status,
            message=f"Gossip: {int(live)} live nodes, {int(unreachable)} unreachable",
            value=unreachable,
            threshold=self.thresholds['gossip_unreachable_warning']
        )
    
    def _check_lsa(self, nm: NodeMetrics) -> HealthCheck:
        """Check LSA (Log-Structured Allocator) memory occupancy."""
        occupancy = nm.sum_metric("scylla_lsa_occupancy")
        # Occupancy is in percentage
        
        if occupancy >= self.thresholds['lsa_occupancy_critical']:
            status = "CRITICAL"
        elif occupancy >= self.thresholds['lsa_occupancy_warning']:
            status = "WARNING"
        else:
            status = "OK"
        
        total_bytes = nm.sum_metric("scylla_lsa_total_space_bytes")
        used_bytes = nm.sum_metric("scylla_lsa_used_space_bytes")
        
        return HealthCheck(
            name="lsa_occupancy",
            status=status,
            message=f"LSA occupancy: {occupancy:.1f}% (used={used_bytes/(1024**3):.2f}GB, total={total_bytes/(1024**3):.2f}GB)",
            value=occupancy,
            threshold=self.thresholds['lsa_occupancy_warning']
        )
    
    def _check_read_queue(self, nm: NodeMetrics) -> HealthCheck:
        """Check read queue depth."""
        queued = nm.sum_metric("scylla_database_queued_reads")
        active = nm.sum_metric("scylla_database_active_reads")
        
        if queued >= self.thresholds['read_queue_critical']:
            status = "CRITICAL"
        elif queued >= self.thresholds['read_queue_warning']:
            status = "WARNING"
        else:
            status = "OK"
        
        return HealthCheck(
            name="read_queue",
            status=status,
            message=f"Reads: {int(queued)} queued, {int(active)} active",
            value=queued,
            threshold=self.thresholds['read_queue_warning']
        )
    
    def _check_commitlog(self, nm: NodeMetrics) -> HealthCheck:
        """Check commitlog status."""
        pending_allocs = nm.sum_metric("scylla_commitlog_pending_allocations")
        pending_flushes = nm.sum_metric("scylla_commitlog_pending_flushes")
        blocked_memory = nm.sum_metric("scylla_commitlog_requests_blocked_memory")
        
        if blocked_memory > 0:
            status = "CRITICAL"
            message = f"Commitlog: {int(blocked_memory)} requests blocked on memory!"
        elif pending_allocs > 10:
            status = "WARNING"
            message = f"Commitlog: {int(pending_allocs)} pending allocations"
        else:
            status = "OK"
            message = f"Commitlog: {int(pending_flushes)} pending flushes"
        
        return HealthCheck(
            name="commitlog",
            status=status,
            message=message,
            value=pending_allocs
        )
    
    def _check_transport(self, nm: NodeMetrics) -> HealthCheck:
        """Check CQL transport status."""
        current_conns = nm.sum_metric("scylla_transport_current_connections")
        requests_shed = nm.sum_metric("scylla_transport_requests_shed")
        blocked_memory = nm.sum_metric("scylla_transport_requests_blocked_memory")
        
        if requests_shed > 0 or blocked_memory > 0:
            status = "WARNING"
            message = f"Transport: {int(current_conns)} connections, {int(requests_shed)} requests shed, {int(blocked_memory)} blocked"
        else:
            status = "OK"
            message = f"Transport: {int(current_conns)} active connections"
        
        return HealthCheck(
            name="transport",
            status=status,
            message=message,
            value=current_conns
        )
    
    def _check_raft(self, nm: NodeMetrics) -> HealthCheck:
        """Check Raft group0 status."""
        raft_status = nm.get_metric_value("scylla_raft_group0_status", default=-1)
        status_names = {0: "disabled", 1: "normal", 2: "aborted"}
        status_name = status_names.get(int(raft_status), f"unknown({raft_status})")
        
        if raft_status == 1:
            status = "OK"
        elif raft_status == 0:
            status = "OK"  # Disabled is OK
        elif raft_status == 2:
            status = "CRITICAL"
        else:
            status = "WARNING"
        
        return HealthCheck(
            name="raft_status",
            status=status,
            message=f"Raft group0: {status_name}",
            value=raft_status
        )


# ============================================================================
# METRICS AGGREGATOR
# ============================================================================

class MetricsAggregator:
    """Aggregates and summarizes metrics across the cluster."""
    
    def aggregate(self, all_node_metrics: List[NodeMetrics]) -> Dict[str, Any]:
        """Aggregate key metrics across all nodes."""
        healthy_nodes = [nm for nm in all_node_metrics if nm.error is None]
        
        if not healthy_nodes:
            return {"error": "No healthy nodes to aggregate"}
        
        summary = {
            "cluster": {
                "total_nodes": len(all_node_metrics),
                "healthy_nodes": len(healthy_nodes),
                "failed_nodes": len(all_node_metrics) - len(healthy_nodes),
            },
            "operations": self._aggregate_operations(healthy_nodes),
            "latencies": self._aggregate_latencies(healthy_nodes),
            "memory": self._aggregate_memory(healthy_nodes),
            "cache": self._aggregate_cache(healthy_nodes),
            "compaction": self._aggregate_compaction(healthy_nodes),
            "io": self._aggregate_io(healthy_nodes),
        }
        
        return summary
    
    def _aggregate_operations(self, nodes: List[NodeMetrics]) -> Dict[str, float]:
        """Aggregate operation counts."""
        return {
            "total_reads": sum(nm.sum_metric("scylla_database_total_reads") for nm in nodes),
            "total_writes": sum(nm.sum_metric("scylla_database_total_writes") for nm in nodes),
            "total_reads_failed": sum(nm.sum_metric("scylla_database_total_reads_failed") for nm in nodes),
            "total_writes_failed": sum(nm.sum_metric("scylla_database_total_writes_failed") for nm in nodes),
            "cql_reads": sum(nm.sum_metric("scylla_cql_reads") for nm in nodes),
            "cql_inserts": sum(nm.sum_metric("scylla_cql_inserts") for nm in nodes),
            "cql_updates": sum(nm.sum_metric("scylla_cql_updates") for nm in nodes),
            "cql_deletes": sum(nm.sum_metric("scylla_cql_deletes") for nm in nodes),
        }
    
    def _aggregate_latencies(self, nodes: List[NodeMetrics]) -> Dict[str, str]:
        """Aggregate latency information."""
        # Note: For real latency aggregation, you'd want to merge histograms
        # This is a simplified version
        return {
            "note": "Per-node latency histograms should be analyzed individually",
            "nodes_with_latency_data": sum(
                1 for nm in nodes 
                if "scylla_storage_proxy_coordinator_read_latency" in nm.metrics
            )
        }
    
    def _aggregate_memory(self, nodes: List[NodeMetrics]) -> Dict[str, float]:
        """Aggregate memory statistics."""
        total_mem = sum(nm.sum_metric("scylla_memory_total_memory") for nm in nodes)
        free_mem = sum(nm.sum_metric("scylla_memory_free_memory") for nm in nodes)
        
        return {
            "total_memory_gb": total_mem / (1024**3),
            "free_memory_gb": free_mem / (1024**3),
            "used_memory_gb": (total_mem - free_mem) / (1024**3),
            "utilization_pct": ((total_mem - free_mem) / total_mem * 100) if total_mem > 0 else 0,
        }
    
    def _aggregate_cache(self, nodes: List[NodeMetrics]) -> Dict[str, Any]:
        """Aggregate cache statistics."""
        total_hits = sum(nm.sum_metric("scylla_cache_partition_hits") for nm in nodes)
        total_misses = sum(nm.sum_metric("scylla_cache_partition_misses") for nm in nodes)
        total_bytes = sum(nm.sum_metric("scylla_cache_bytes_total") for nm in nodes)
        used_bytes = sum(nm.sum_metric("scylla_cache_bytes_used") for nm in nodes)
        
        hit_rate = (total_hits / (total_hits + total_misses) * 100) if (total_hits + total_misses) > 0 else 0
        
        return {
            "hit_rate_pct": hit_rate,
            "total_hits": total_hits,
            "total_misses": total_misses,
            "total_size_gb": total_bytes / (1024**3),
            "used_size_gb": used_bytes / (1024**3),
        }
    
    def _aggregate_compaction(self, nodes: List[NodeMetrics]) -> Dict[str, float]:
        """Aggregate compaction statistics."""
        return {
            "pending": sum(nm.sum_metric("scylla_compaction_manager_pending_compactions") for nm in nodes),
            "active": sum(nm.sum_metric("scylla_compaction_manager_compactions") for nm in nodes),
            "completed": sum(nm.sum_metric("scylla_compaction_manager_completed_compactions") for nm in nodes),
            "failed": sum(nm.sum_metric("scylla_compaction_manager_failed_compactions") for nm in nodes),
            "total_backlog": sum(nm.sum_metric("scylla_compaction_manager_backlog") for nm in nodes),
        }
    
    def _aggregate_io(self, nodes: List[NodeMetrics]) -> Dict[str, float]:
        """Aggregate I/O statistics."""
        return {
            "total_aio_reads": sum(nm.sum_metric("scylla_reactor_aio_reads") for nm in nodes),
            "total_aio_writes": sum(nm.sum_metric("scylla_reactor_aio_writes") for nm in nodes),
            "total_aio_read_bytes": sum(nm.sum_metric("scylla_reactor_aio_bytes_read") for nm in nodes),
            "total_aio_write_bytes": sum(nm.sum_metric("scylla_reactor_aio_bytes_write") for nm in nodes),
        }


# ============================================================================
# REPORT GENERATOR
# ============================================================================

class ReportGenerator:
    """Generates human-readable and machine-readable reports."""
    
    @staticmethod
    def print_health_report(health: ClusterHealth, detailed: bool = False):
        """Print a formatted health report to stdout."""
        # Status colors (ANSI)
        colors = {
            "HEALTHY": "\033[92m",  # Green
            "OK": "\033[92m",
            "WARNING": "\033[93m",  # Yellow
            "CRITICAL": "\033[91m",  # Red
            "UNKNOWN": "\033[90m",  # Gray
        }
        reset = "\033[0m"
        
        print("\n" + "=" * 80)
        print(f"SCYLLADB CLUSTER HEALTH REPORT - {health.timestamp.strftime('%Y-%m-%d %H:%M:%S')}")
        print("=" * 80)
        
        status_color = colors.get(health.status, "")
        print(f"\nOverall Status: {status_color}{health.status}{reset}")
        print(f"Summary: {health.summary}")
        
        if health.checks:
            print("\n" + "-" * 80)
            print("HEALTH CHECKS:")
            print("-" * 80)
            
            # Group by node
            checks_by_node: Dict[str, List[HealthCheck]] = defaultdict(list)
            for check in health.checks:
                checks_by_node[check.node or "cluster"].append(check)
            
            for node, checks in sorted(checks_by_node.items()):
                print(f"\n  Node: {node}")
                
                if detailed:
                    # Show all checks
                    for check in sorted(checks, key=lambda c: (c.status != "CRITICAL", c.status != "WARNING", c.name)):
                        status_color = colors.get(check.status, "")
                        print(f"    [{status_color}{check.status:8}{reset}] {check.name}: {check.message}")
                else:
                    # Show only non-OK checks, or summarize
                    non_ok = [c for c in checks if c.status != "OK"]
                    if non_ok:
                        for check in sorted(non_ok, key=lambda c: (c.status != "CRITICAL", c.name)):
                            status_color = colors.get(check.status, "")
                            print(f"    [{status_color}{check.status:8}{reset}] {check.name}: {check.message}")
                    else:
                        print(f"    All {len(checks)} checks passed")
        
        print("\n" + "=" * 80)
    
    @staticmethod
    def print_metrics_summary(summary: Dict[str, Any]):
        """Print aggregated metrics summary."""
        print("\n" + "=" * 80)
        print("CLUSTER METRICS SUMMARY")
        print("=" * 80)
        
        if "error" in summary:
            print(f"\nError: {summary['error']}")
            return
        
        print(f"\n  Cluster: {summary['cluster']['healthy_nodes']}/{summary['cluster']['total_nodes']} nodes healthy")
        
        print("\n  Operations (total counts):")
        ops = summary['operations']
        print(f"    Reads: {ops['total_reads']:,.0f} (failed: {ops['total_reads_failed']:,.0f})")
        print(f"    Writes: {ops['total_writes']:,.0f} (failed: {ops['total_writes_failed']:,.0f})")
        print(f"    CQL: {ops['cql_reads']:,.0f} reads, {ops['cql_inserts']:,.0f} inserts, {ops['cql_updates']:,.0f} updates, {ops['cql_deletes']:,.0f} deletes")
        
        print("\n  Memory:")
        mem = summary['memory']
        print(f"    Total: {mem['total_memory_gb']:.2f} GB")
        print(f"    Used: {mem['used_memory_gb']:.2f} GB ({mem['utilization_pct']:.1f}%)")
        print(f"    Free: {mem['free_memory_gb']:.2f} GB")
        
        print("\n  Cache:")
        cache = summary['cache']
        print(f"    Hit Rate: {cache['hit_rate_pct']:.1f}%")
        print(f"    Size: {cache['used_size_gb']:.2f} / {cache['total_size_gb']:.2f} GB")
        
        print("\n  Compaction:")
        comp = summary['compaction']
        print(f"    Pending: {comp['pending']:.0f}, Active: {comp['active']:.0f}")
        print(f"    Completed: {comp['completed']:,.0f}, Failed: {comp['failed']:,.0f}")
        
        print("\n" + "=" * 80)
    
    @staticmethod
    def to_json(health: ClusterHealth, summary: Dict[str, Any]) -> str:
        """Generate JSON report."""
        report = {
            "timestamp": health.timestamp.isoformat(),
            "status": health.status,
            "summary": health.summary,
            "checks": [
                {
                    "name": c.name,
                    "status": c.status,
                    "message": c.message,
                    "value": c.value,
                    "threshold": c.threshold,
                    "node": c.node
                }
                for c in health.checks
            ],
            "metrics_summary": summary
        }
        return json.dumps(report, indent=2, default=str)


# ============================================================================
# MAIN APPLICATION
# ============================================================================

class ScyllaDBHealthMonitor:
    """Main application class that orchestrates the health monitoring."""
    
    def __init__(self, contact_points: List[str], cql_port: int = 9042,
                 prometheus_port: int = 9180, username: Optional[str] = None,
                 password: Optional[str] = None, scrape_timeout: int = 30,
                 parallel_scrapes: int = 5):
        self.contact_points = contact_points
        self.cql_port = cql_port
        self.prometheus_port = prometheus_port
        self.username = username
        self.password = password
        self.scrape_timeout = scrape_timeout
        self.parallel_scrapes = parallel_scrapes
        
        self.scraper = PrometheusScraper(timeout=scrape_timeout)
        self.analyzer = HealthAnalyzer()
        self.aggregator = MetricsAggregator()
    
    def discover_nodes(self) -> List[str]:
        """Discover all nodes in the cluster."""
        discovery = ClusterDiscovery(
            contact_points=self.contact_points,
            port=self.cql_port,
            username=self.username,
            password=self.password
        )
        return discovery.discover_nodes()
    
    def scrape_all_nodes(self, nodes: List[str]) -> List[NodeMetrics]:
        """Scrape metrics from all nodes in parallel."""
        all_metrics = []
        
        with ThreadPoolExecutor(max_workers=self.parallel_scrapes) as executor:
            future_to_node = {
                executor.submit(self.scraper.scrape, node, self.prometheus_port): node
                for node in nodes
            }
            
            for future in as_completed(future_to_node):
                node = future_to_node[future]
                try:
                    metrics = future.result()
                    all_metrics.append(metrics)
                except Exception as e:
                    logger.error(f"Error scraping node {node}: {e}")
                    all_metrics.append(NodeMetrics(
                        host=node,
                        port=self.prometheus_port,
                        scrape_time=datetime.now(),
                        error=str(e)
                    ))
        
        return all_metrics
    
    def run(self, output_format: str = "text", detailed: bool = False) -> Tuple[ClusterHealth, Dict[str, Any]]:
        """Run the full health check and return results."""
        # Step 1: Discover nodes
        logger.info(f"Discovering cluster nodes via {self.contact_points}...")
        try:
            nodes = self.discover_nodes()
        except Exception as e:
            logger.error(f"Failed to discover nodes: {e}")
            return ClusterHealth(
                status="UNKNOWN",
                summary=f"Failed to discover cluster nodes: {e}"
            ), {}
        
        if not nodes:
            return ClusterHealth(
                status="UNKNOWN",
                summary="No nodes discovered in cluster"
            ), {}
        
        # Step 2: Scrape metrics from all nodes
        logger.info(f"Scraping metrics from {len(nodes)} nodes...")
        all_metrics = self.scrape_all_nodes(nodes)
        
        # Step 3: Analyze health
        logger.info("Analyzing cluster health...")
        health = self.analyzer.analyze_cluster(all_metrics)
        
        # Step 4: Aggregate metrics
        summary = self.aggregator.aggregate(all_metrics)
        
        # Step 5: Output report
        if output_format == "json":
            print(ReportGenerator.to_json(health, summary))
        else:
            ReportGenerator.print_health_report(health, detailed=detailed)
            ReportGenerator.print_metrics_summary(summary)
        
        return health, summary


# ============================================================================
# CLI INTERFACE
# ============================================================================

def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="ScyllaDB Cluster Health Monitor - Scrapes Prometheus metrics and analyzes cluster health",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Basic usage with default ports
  %(prog)s --scylla-contact-points 192.168.1.100,192.168.1.101

  # With authentication
  %(prog)s --scylla-contact-points node1.example.com \\
           --scylla-user cassandra --scylla-password secret

  # Custom ports and JSON output
  %(prog)s --scylla-contact-points 10.0.0.1 \\
           --scylla-port 9142 --scylla-prometheus-port 9280 \\
           --output json

  # Detailed report with custom thresholds
  %(prog)s --scylla-contact-points localhost \\
           --detailed --memory-warning 85 --memory-critical 98

Health Check Categories:
  - Node Mode: Checks if nodes are in NORMAL operation mode
  - Memory: Monitors memory utilization and dirty memory
  - CPU: Tracks reactor utilization across shards
  - Cache: Monitors cache hit rates
  - Latency: Tracks P99 read/write latencies
  - Compaction: Monitors compaction backlog and pending tasks
  - Hints: Tracks hint queue and dropped hints
  - Timeouts: Monitors read/write timeout counters
  - Gossip: Checks for unreachable nodes
  - LSA: Monitors Log-Structured Allocator occupancy
  - Commitlog: Checks for blocked requests
  - Transport: Monitors CQL connections and shed requests
  - Raft: Checks Raft consensus status

For more information on ScyllaDB metrics, visit:
  https://docs.scylladb.com/stable/operating-scylla/admin-tools/monitoring/
        """
    )
    
    # Connection arguments
    conn_group = parser.add_argument_group("Connection Options")
    conn_group.add_argument(
        "--scylla-contact-points",
        required=True,
        help="Comma-separated list of ScyllaDB contact points (IP addresses or hostnames)"
    )
    conn_group.add_argument(
        "--scylla-port",
        type=int,
        default=9042,
        help="CQL port (default: 9042)"
    )
    conn_group.add_argument(
        "--scylla-prometheus-port",
        type=int,
        default=9180,
        help="Prometheus metrics port (default: 9180)"
    )
    conn_group.add_argument(
        "--scylla-user",
        help="CQL username for authentication"
    )
    conn_group.add_argument(
        "--scylla-password",
        help="CQL password for authentication"
    )
    
    # Output arguments
    output_group = parser.add_argument_group("Output Options")
    output_group.add_argument(
        "--output", "-o",
        choices=["text", "json"],
        default="text",
        help="Output format (default: text)"
    )
    output_group.add_argument(
        "--detailed", "-d",
        action="store_true",
        help="Show detailed health check results for all checks"
    )
    output_group.add_argument(
        "--quiet", "-q",
        action="store_true",
        help="Suppress informational logging"
    )
    
    # Threshold arguments
    thresh_group = parser.add_argument_group("Threshold Options (override defaults)")
    thresh_group.add_argument(
        "--memory-warning",
        type=float,
        help="Memory utilization warning threshold (default: 80%%)"
    )
    thresh_group.add_argument(
        "--memory-critical",
        type=float,
        help="Memory utilization critical threshold (default: 95%%)"
    )
    thresh_group.add_argument(
        "--cpu-warning",
        type=float,
        help="CPU utilization warning threshold (default: 70%%)"
    )
    thresh_group.add_argument(
        "--cpu-critical",
        type=float,
        help="CPU utilization critical threshold (default: 90%%)"
    )
    thresh_group.add_argument(
        "--cache-warning",
        type=float,
        help="Cache hit rate warning threshold (minimum acceptable, default: 70%%)"
    )
    thresh_group.add_argument(
        "--cache-critical",
        type=float,
        help="Cache hit rate critical threshold (minimum acceptable, default: 50%%)"
    )
    
    # Performance arguments
    perf_group = parser.add_argument_group("Performance Options")
    perf_group.add_argument(
        "--scrape-timeout",
        type=int,
        default=30,
        help="Timeout for scraping each node in seconds (default: 30)"
    )
    perf_group.add_argument(
        "--parallel-scrapes",
        type=int,
        default=5,
        help="Number of parallel scrape operations (default: 5)"
    )
    
    # Continuous monitoring
    monitor_group = parser.add_argument_group("Continuous Monitoring")
    monitor_group.add_argument(
        "--watch", "-w",
        type=int,
        metavar="SECONDS",
        help="Continuously monitor at specified interval (seconds)"
    )
    
    return parser.parse_args()


def main():
    """Main entry point."""
    args = parse_args()
    
    # Configure logging level
    if args.quiet:
        logging.getLogger().setLevel(logging.WARNING)
    
    # Parse contact points
    contact_points = [cp.strip() for cp in args.scylla_contact_points.split(",")]
    
    # Build custom thresholds
    custom_thresholds = {}
    if args.memory_warning:
        custom_thresholds['memory_utilization_warning'] = args.memory_warning
    if args.memory_critical:
        custom_thresholds['memory_utilization_critical'] = args.memory_critical
    if args.cpu_warning:
        custom_thresholds['cpu_utilization_warning'] = args.cpu_warning
    if args.cpu_critical:
        custom_thresholds['cpu_utilization_critical'] = args.cpu_critical
    if args.cache_warning:
        custom_thresholds['cache_hit_rate_warning'] = args.cache_warning
    if args.cache_critical:
        custom_thresholds['cache_hit_rate_critical'] = args.cache_critical
    
    # Create monitor
    monitor = ScyllaDBHealthMonitor(
        contact_points=contact_points,
        cql_port=args.scylla_port,
        prometheus_port=args.scylla_prometheus_port,
        username=args.scylla_user,
        password=args.scylla_password,
        scrape_timeout=args.scrape_timeout,
        parallel_scrapes=args.parallel_scrapes
    )
    
    # Override thresholds if specified
    if custom_thresholds:
        monitor.analyzer.thresholds.update(custom_thresholds)
    
    # Run monitoring
    if args.watch:
        # Continuous monitoring mode
        logger.info(f"Starting continuous monitoring (interval: {args.watch}s). Press Ctrl+C to stop.")
        try:
            while True:
                health, _ = monitor.run(output_format=args.output, detailed=args.detailed)
                time.sleep(args.watch)
                if args.output == "text":
                    print("\n" * 2)  # Add spacing between iterations
        except KeyboardInterrupt:
            print("\nMonitoring stopped.")
    else:
        # Single run
        health, _ = monitor.run(output_format=args.output, detailed=args.detailed)
        
        # Exit with appropriate code
        exit_codes = {"HEALTHY": 0, "OK": 0, "WARNING": 1, "CRITICAL": 2, "UNKNOWN": 3}
        sys.exit(exit_codes.get(health.status, 3))


if __name__ == "__main__":
    main()
