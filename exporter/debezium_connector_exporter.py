#!/usr/bin/env python3
"""
Debezium Connector Monitoring Exporter for Prometheus
- Monitors connector state (up/down/failed)
- Tracks consumer lag (per group/topic/partition)
- Supports multiple Kafka Connect instances (scalable)
"""

import os
import subprocess
import json
import time
import sys
import requests
from typing import Dict, List, Tuple, Optional
from prometheus_client import start_http_server, CollectorRegistry, Gauge, Counter, Enum
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)

# Configuration from environment
# CONNECT_HOSTS:
#   - If set: comma/space-separated list of host:port values (e.g. "connect:8083,connect-issue:8083")
#   - If empty: Connect hosts will be auto-discovered from Docker
_CONNECT_HOSTS_RAW = os.getenv("CONNECT_HOSTS", "").strip()
if _CONNECT_HOSTS_RAW:
    CONNECT_HOSTS: List[str] = [
        h.strip() for h in _CONNECT_HOSTS_RAW.replace(",", " ").split() if h.strip()
    ]
else:
    CONNECT_HOSTS: List[str] = []

# KAFKA_BOOTSTRAP_SERVERS:
#   - If set: comma/space-separated list of host:port values (e.g. "kafka:9092,kafka-issue:9092")
#   - If empty: Kafka brokers will be auto-discovered from Docker
_KAFKA_BOOTSTRAP_RAW = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "").strip()
if _KAFKA_BOOTSTRAP_RAW:
    KAFKA_BOOTSTRAP_SERVERS: List[str] = [
        b.strip() for b in _KAFKA_BOOTSTRAP_RAW.replace(",", " ").split() if b.strip()
    ]
else:
    KAFKA_BOOTSTRAP_SERVERS: List[str] = []

EXPORTER_PORT = int(os.getenv("EXPORTER_PORT", "8002"))
REFRESH_INTERVAL = int(os.getenv("REFRESH_INTERVAL", "30"))
ALERT_THRESHOLD_LAG = int(os.getenv("ALERT_THRESHOLD_LAG", "5000"))

# Docker-based discovery settings
DOCKER_CONNECT_HOST = os.getenv("DOCKER_CONNECT_HOST", "localhost")
DOCKER_CONNECT_PORT = int(os.getenv("DOCKER_CONNECT_PORT", "8083"))

DOCKER_KAFKA_HOST = os.getenv("DOCKER_KAFKA_HOST", "localhost")
DOCKER_KAFKA_PORT = int(os.getenv("DOCKER_KAFKA_PORT", "9092"))

# Prometheus Metrics
registry = CollectorRegistry()

# Connector status metrics
gauge_connector_status = Gauge(
    'debezium_connector_status',
    'Connector status (1=RUNNING, 0=FAILED/PAUSED/etc)',
    ['connect_url', 'connector_name'],
    registry=registry
)

gauge_connector_tasks = Gauge(
    'debezium_connector_tasks_count',
    'Number of tasks in connector',
    ['connect_url', 'connector_name'],
    registry=registry
)

gauge_connector_tasks_running = Gauge(
    'debezium_connector_tasks_running_count',
    'Number of running tasks in connector',
    ['connect_url', 'connector_name'],
    registry=registry
)

gauge_connector_tasks_failed = Gauge(
    'debezium_connector_tasks_failed_count',
    'Number of failed tasks in connector',
    ['connect_url', 'connector_name'],
    registry=registry
)

# Consumer lag metrics
gauge_connector_lag = Gauge(
    'debezium_connector_lag',
    'Consumer lag for connector consumer group',
    ['connect_url', 'connector_name', 'topic', 'partition'],
    registry=registry
)

gauge_connector_current_offset = Gauge(
    'debezium_connector_current_offset',
    'Current offset for connector consumer group',
    ['connect_url', 'connector_name', 'topic', 'partition'],
    registry=registry
)

gauge_connector_log_end_offset = Gauge(
    'debezium_connector_log_end_offset',
    'Log end offset for connector consumer group',
    ['connect_url', 'connector_name', 'topic', 'partition'],
    registry=registry
)

# Alert counters
counter_failures = Counter(
    'debezium_connector_failures_total',
    'Total connector failures detected',
    ['connect_url', 'connector_name'],
    registry=registry
)

counter_lag_alerts = Counter(
    'debezium_connector_high_lag_alerts_total',
    'Total high lag alerts',
    ['connect_url', 'connector_name'],
    registry=registry
)

counter_errors = Counter(
    'debezium_exporter_errors_total',
    'Total number of errors during metric collection',
    registry=registry
)

# Status gauge (0=OK, 1=WARNING, 2=CRITICAL)
enum_overall_health = Enum(
    'debezium_exporter_health',
    'Overall health status (0=OK, 1=WARNING, 2=CRITICAL)',
    states=['ok', 'warning', 'critical'],
    registry=registry
)


def discover_kafka_brokers_from_docker() -> List[str]:
    """
    Discover Kafka brokers from Docker.

    Strategy:
      - List all running containers
      - For each container, try `docker port <name> DOCKER_KAFKA_PORT`
      - For each mapping found, produce "DOCKER_KAFKA_HOST:host_port"
    """
    brokers: List[str] = []

    try:
        ps = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if ps.returncode != 0:
            log.debug(f"docker ps (Kafka discovery) failed: {ps.stderr.strip()}")
            return brokers

        for name in ps.stdout.strip().splitlines():
            name = name.strip()
            if not name:
                continue

            try:
                port_cmd = subprocess.run(
                    ["docker", "port", name, str(DOCKER_KAFKA_PORT)],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                if port_cmd.returncode != 0 or not port_cmd.stdout.strip():
                    continue

                first_line = port_cmd.stdout.strip().splitlines()[0]
                if ":" not in first_line:
                    continue
                host_port = first_line.rsplit(":", 1)[-1].strip()
                if host_port:
                    brokers.append(f"{DOCKER_KAFKA_HOST}:{host_port}")
            except Exception as e:
                log.debug(f"Failed to inspect Docker port for Kafka container {name}: {e}")
                continue

    except FileNotFoundError:
        log.debug("docker CLI not found; skipping Docker-based Kafka discovery")
    except Exception as e:
        log.debug(f"Error during Docker-based Kafka discovery: {e}")

    if brokers:
        log.info(f"Discovered {len(brokers)} Kafka broker(s) from Docker: {brokers}")
    else:
        log.info("No Kafka brokers discovered from Docker")

    return brokers


def discover_connect_hosts_from_docker() -> List[str]:
    """
    Discover Kafka Connect hosts from Docker.

    Strategy:
      - List all running containers
      - For each container, try `docker port <name> DOCKER_CONNECT_PORT`
      - For each mapping found, produce "DOCKER_CONNECT_HOST:host_port"
    """
    hosts: List[str] = []

    try:
        ps = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if ps.returncode != 0:
            log.debug(f"docker ps failed: {ps.stderr.strip()}")
            return hosts

        for name in ps.stdout.strip().splitlines():
            name = name.strip()
            if not name:
                continue

            try:
                port_cmd = subprocess.run(
                    ["docker", "port", name, str(DOCKER_CONNECT_PORT)],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                if port_cmd.returncode != 0 or not port_cmd.stdout.strip():
                    continue

                # Example output: "0.0.0.0:8083" or ":::8083"
                first_line = port_cmd.stdout.strip().splitlines()[0]
                if ":" not in first_line:
                    continue
                host_port = first_line.rsplit(":", 1)[-1].strip()
                if host_port:
                    host_str = f"{DOCKER_CONNECT_HOST}:{host_port}"
                    hosts.append(host_str)
            except Exception as e:
                log.debug(f"Failed to inspect Docker port for container {name}: {e}")
                continue

    except FileNotFoundError:
        # docker CLI not installed
        log.debug("docker CLI not found; skipping Docker-based Connect discovery")
    except Exception as e:
        log.debug(f"Error during Docker-based Connect discovery: {e}")

    if hosts:
        log.info(f"Discovered {len(hosts)} Kafka Connect instance(s) from Docker: {hosts}")
    else:
        log.info("No Kafka Connect instances discovered from Docker")

    return hosts


def parse_connect_host(host_str: str) -> Tuple[str, int]:
    """Parse 'host:port' string"""
    if ':' in host_str:
        parts = host_str.split(':')
        return parts[0], int(parts[1])
    return host_str, 8083


def get_connectors_status(connect_url: str) -> Optional[List[Dict]]:
    """
    Get all connectors and their status from Kafka Connect
    """
    try:
        # Get connector list
        resp = requests.get(f"{connect_url}/connectors", timeout=10)
        if resp.status_code != 200:
            log.warning(f"Failed to get connectors from {connect_url}: {resp.status_code}")
            return None
        
        connector_names = resp.json()
        connectors_status = []
        
        for name in connector_names:
            try:
                resp = requests.get(f"{connect_url}/connectors/{name}/status", timeout=10)
                if resp.status_code != 200:
                    log.warning(f"Failed to get status for connector {name}")
                    continue
                
                status_data = resp.json()
                connector = status_data.get('connector', {})
                tasks = status_data.get('tasks', [])
                
                failed_tasks = sum(1 for task in tasks if task.get('state') != 'RUNNING')
                
                connectors_status.append({
                    'name': name,
                    'state': connector.get('state', 'UNKNOWN'),
                    'trace': connector.get('trace', ''),
                    'tasks_total': len(tasks),
                    'tasks_running': len(tasks) - failed_tasks,
                    'tasks_failed': failed_tasks,
                    'tasks': tasks
                })
            except Exception as e:
                log.error(f"Failed to get status for connector {name}: {e}")
                counter_errors.inc()
                continue
        
        return connectors_status
    except Exception as e:
        log.error(f"Error getting connectors from {connect_url}: {e}")
        counter_errors.inc()
        return None


def get_consumer_group_lag(broker: str, group: str) -> Optional[List[Dict]]:
    """
    Get consumer lag details for a specific group from Kafka broker
    """
    try:
        cmd = [
            "kafka-consumer-groups.sh",
            "--bootstrap-server", broker,
            "--group", group,
            "--describe"
        ]
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=30
        )
        if result.returncode != 0:
            log.debug(f"Failed to describe consumer group {group} from {broker}")
            return None
        
        lags = []
        lines = result.stdout.strip().split('\n')
        
        for line in lines:
            if not line.strip() or line.startswith('GROUP'):
                continue
            
            parts = line.split()
            if len(parts) < 7:
                continue
            
            try:
                topic = parts[1]
                partition = int(parts[2])
                current_offset = int(parts[3])
                log_end_offset = int(parts[4])
                lag = int(parts[5])
                
                lags.append({
                    'topic': topic,
                    'partition': str(partition),
                    'current_offset': current_offset,
                    'log_end_offset': log_end_offset,
                    'lag': lag
                })
            except (ValueError, IndexError):
                continue
        
        return lags if lags else None
    except Exception as e:
        log.debug(f"Error getting consumer lag for group {group} from {broker}: {e}")
        return None


def collect_metrics():
    """
    Main collection loop: fetch all connectors and their metrics
    """
    log.info("Starting metric collection...")
    
    # Clear previous metrics
    gauge_connector_status.clear()
    gauge_connector_tasks.clear()
    gauge_connector_tasks_running.clear()
    gauge_connector_tasks_failed.clear()
    gauge_connector_lag.clear()
    gauge_connector_current_offset.clear()
    gauge_connector_log_end_offset.clear()
    
    # Determine Kafka brokers:
    #   1) If KAFKA_BOOTSTRAP_SERVERS env is set → use it
    #   2) Else try Docker-based discovery
    #   3) Else fall back to DOCKER_KAFKA_HOST:DOCKER_KAFKA_PORT
    if KAFKA_BOOTSTRAP_SERVERS:
        brokers = KAFKA_BOOTSTRAP_SERVERS
        log.info(f"Using Kafka bootstrap servers from environment: {brokers}")
    else:
        discovered_brokers = discover_kafka_brokers_from_docker()
        if discovered_brokers:
            brokers = discovered_brokers
        else:
            fallback_broker = f"{DOCKER_KAFKA_HOST}:{DOCKER_KAFKA_PORT}"
            brokers = [fallback_broker]
            log.warning(
                "KAFKA_BOOTSTRAP_SERVERS not set and no Kafka brokers discovered from Docker; "
                f"falling back to {fallback_broker}"
            )

    overall_health = "ok"
    failed_connectors = []
    high_lag_alerts = []

    # Determine Connect hosts:
    #   1) If CONNECT_HOSTS env is set → use it
    #   2) Else try Docker-based discovery
    #   3) Else fall back to DOCKER_CONNECT_HOST:DOCKER_CONNECT_PORT
    if CONNECT_HOSTS:
        connect_hosts = CONNECT_HOSTS
        log.info(f"Using CONNECT_HOSTS from environment: {connect_hosts}")
    else:
        discovered = discover_connect_hosts_from_docker()
        if discovered:
            connect_hosts = discovered
        else:
            fallback = f"{DOCKER_CONNECT_HOST}:{DOCKER_CONNECT_PORT}"
            connect_hosts = [fallback]
            log.warning(
                "CONNECT_HOSTS not set and no Connect instances discovered from Docker; "
                f"falling back to {fallback}"
            )
    # Collect from each Connect instance
    for connect_host_str in connect_hosts:
        connect_host_str = connect_host_str.strip()
        if not connect_host_str:
            continue

        host, port = parse_connect_host(connect_host_str)
        connect_url = f"http://{host}:{port}"
        
        log.info(f"Fetching connectors from {connect_url}...")
        connectors = get_connectors_status(connect_url)
        
        if connectors is None:
            log.error(f"Could not reach Connect at {connect_url}")
            overall_health = 'critical'
            continue
        
        for connector in connectors:
            connector_name = connector['name']
            state = connector['state']
            
            # Connector status metric (1 = RUNNING, 0 = other)
            is_running = 1 if state == 'RUNNING' else 0
            gauge_connector_status.labels(
                connect_url=connect_url,
                connector_name=connector_name
            ).set(is_running)
            
            # Task counts
            gauge_connector_tasks.labels(
                connect_url=connect_url,
                connector_name=connector_name
            ).set(connector['tasks_total'])
            
            gauge_connector_tasks_running.labels(
                connect_url=connect_url,
                connector_name=connector_name
            ).set(connector['tasks_running'])
            
            gauge_connector_tasks_failed.labels(
                connect_url=connect_url,
                connector_name=connector_name
            ).set(connector['tasks_failed'])
            
            # Alert on connector failure
            if state != 'RUNNING':
                overall_health = 'critical' if state == 'FAILED' else 'warning'
                counter_failures.labels(
                    connect_url=connect_url,
                    connector_name=connector_name
                ).inc()
                
                failed_connectors.append({
                    'connect': connect_url,
                    'name': connector_name,
                    'state': state,
                    'trace': connector['trace'][:200] if connector['trace'] else ''
                })
                
                log.warning(f"Connector {connector_name} state: {state}")
            
            # Get consumer lag for this connector
            # Try common group naming patterns
            group_names = [
                connector_name,
                f"connect-{connector_name}",
                f"sink-{connector_name}"
            ]
            
            lag_found = False
            for broker in brokers:
                for group_name in group_names:
                    lag_data = get_consumer_group_lag(broker, group_name)
                    if lag_data:
                        lag_found = True
                        for item in lag_data:
                            try:
                                gauge_connector_lag.labels(
                                    connect_url=connect_url,
                                    connector_name=connector_name,
                                    topic=item['topic'],
                                    partition=item['partition']
                                ).set(item['lag'])
                                
                                gauge_connector_current_offset.labels(
                                    connect_url=connect_url,
                                    connector_name=connector_name,
                                    topic=item['topic'],
                                    partition=item['partition']
                                ).set(item['current_offset'])
                                
                                gauge_connector_log_end_offset.labels(
                                    connect_url=connect_url,
                                    connector_name=connector_name,
                                    topic=item['topic'],
                                    partition=item['partition']
                                ).set(item['log_end_offset'])
                                
                                # Alert on high lag
                                if item['lag'] > ALERT_THRESHOLD_LAG:
                                    counter_lag_alerts.labels(
                                        connect_url=connect_url,
                                        connector_name=connector_name
                                    ).inc()
                                    
                                    high_lag_alerts.append({
                                        'connect': connect_url,
                                        'connector': connector_name,
                                        'topic': item['topic'],
                                        'partition': item['partition'],
                                        'lag': item['lag']
                                    })
                                    
                                    if overall_health != 'critical':
                                        overall_health = 'warning'
                            except Exception as e:
                                log.error(f"Error setting lag metrics: {e}")
                                counter_errors.inc()
                        break
                
                if lag_found:
                    break
    
    # Set overall health
    enum_overall_health.state(overall_health)
    
    log.info("Metric collection completed")


def main():
    log.info(f"Starting Debezium Connector Monitoring Exporter on port {EXPORTER_PORT}")
    log.info(f"Connect hosts: {CONNECT_HOSTS}")
    log.info(f"Kafka brokers: {KAFKA_BOOTSTRAP_SERVERS}")
    log.info(f"Refresh interval: {REFRESH_INTERVAL}s")
    log.info(f"Lag alert threshold: {ALERT_THRESHOLD_LAG}")
    
    # Start Prometheus HTTP server
    start_http_server(EXPORTER_PORT, registry=registry)
    log.info(f"HTTP server started on port {EXPORTER_PORT}")
    log.info(f"Metrics available at http://localhost:{EXPORTER_PORT}/metrics")
    
    # Initial collection
    collect_metrics()
    
    # Periodic collection
    try:
        while True:
            time.sleep(REFRESH_INTERVAL)
            collect_metrics()
    except KeyboardInterrupt:
        log.info("Shutting down...")
        sys.exit(0)


if __name__ == '__main__':
    main()
