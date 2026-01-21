import os
import time
import json
import logging
import requests
import schedule
import threading
from kubernetes import client, config
from kubernetes.client.rest import ApiException

# OpenTelemetry Imports
from opentelemetry import metrics, trace, _logs
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
from opentelemetry.metrics import CallbackOptions, Observation

# Configuration
CHECK_INTERVAL = int(os.getenv('CHECK_INTERVAL', '60'))
GLOBAL_METRICS_PATH = os.getenv('METRICS_PATH', '/metrics')
GLOBAL_HEALTH_PATH = os.getenv('HEALTH_PATH', '/healthz')
ANNOTATION_PREFIX = "service-reporter"
CLUSTER_NAME = os.getenv("CLUSTER_NAME", "unknown")
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://13.235.9.58:4317")

# Setup Logging (Standard)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# --- OpenTelemetry Setup ---
resource = Resource.create({
    "service.name": "cluster-service-reporter",
    "cluster.name": CLUSTER_NAME
})

# Global Cache for Status (Msg: Service -> Status)
# Key: (name, namespace), Value: (status_int, attributes_dict)
SERVICE_STATUS_CACHE = {}
CACHE_LOCK = threading.Lock()

def status_gauge_callback(options: CallbackOptions):
    """Callback to yield observations for the gauge."""
    observations = []
    with CACHE_LOCK:
        for (name, namespace), (status, base_attrs) in SERVICE_STATUS_CACHE.items():
            observations.append(Observation(status, base_attrs))
    return observations

# Metrics Provider
metric_reader = PeriodicExportingMetricReader(
    OTLPMetricExporter(endpoint=OTEL_ENDPOINT, insecure=True),
    export_interval_millis=CHECK_INTERVAL * 1000 # Align export with check roughly
)
meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
metrics.set_meter_provider(meter_provider)
meter = metrics.get_meter("cluster.service.reporter")

# Metric Instruments - Use ObservableGauge
meter.create_observable_gauge(
    "k8s_service_status",
    callbacks=[status_gauge_callback],
    description="1 if service is UP (healthy), 0 otherwise"
)

# Logs Provider (for sending scraped metrics/details as Logs)
log_exporter = OTLPLogExporter(endpoint=OTEL_ENDPOINT, insecure=True)
logger_provider = LoggerProvider(resource=resource)
logger_provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))
_logs.set_logger_provider(logger_provider)

# Create a standard Python Logger that sends to OTLP
otel_log_handler = LoggingHandler(level=logging.INFO, logger_provider=logger_provider)
otel_logger = logging.getLogger("otlp.data")
otel_logger.addHandler(otel_log_handler)
otel_logger.setLevel(logging.INFO)
otel_logger.propagate = False # Do not print these to stdout/root logger again


def get_k8s_client():
    """Load Kubernetes configuration."""
    try:
        config.load_incluster_config()
        logger.info("Loaded in-cluster Kubernetes configuration.")
    except config.ConfigException:
        try:
            config.load_kube_config()
            logger.info("Loaded local kube config.")
        except config.ConfigException:
            logger.error("Could not load Kubernetes configuration.")
            return None
    return client.CoreV1Api()

def get_service_config(service):
    annotations = service.metadata.annotations or {}
    health_path = annotations.get(f"{ANNOTATION_PREFIX}/health-path")
    if not health_path:
        health_path = annotations.get(f"{ANNOTATION_PREFIX}/path", GLOBAL_HEALTH_PATH)
    metrics_path = annotations.get(f"{ANNOTATION_PREFIX}/metrics-path")
    if not metrics_path:
        metrics_path = annotations.get(f"{ANNOTATION_PREFIX}/path", GLOBAL_METRICS_PATH)
    return health_path, metrics_path

def validate_service_health(ip, port, path):
    if not ip or not port:
        return False, "Missing IP or Port"
    try:
        url = f"http://{ip}:{port}{path}"
        response = requests.get(url, timeout=5)
        if 200 <= response.status_code < 300:
            return True, f"HTTP {response.status_code}"
        return False, f"HTTP {response.status_code}"
    except requests.RequestException as e:
        return False, f"Connection failed: {str(e)}"

def fetch_metrics(ip, port, path):
    if not ip or not port:
        return None
    try:
        url = f"http://{ip}:{port}{path}"
        response = requests.get(url, timeout=5)
        if response.status_code == 200:
            try:
                return response.json()
            except json.JSONDecodeError:
                return {"raw": response.text[:2000]} # Limit size
    except requests.RequestException:
        pass
    return None

def collect_and_report():
    logger.info("Starting collection cycle...")
    v1 = get_k8s_client()
    if not v1:
        return

    try:
        services = v1.list_service_for_all_namespaces()
        new_cache = {}
        
        for svc in services.items:
            if svc.metadata.name == "kubernetes":
                continue

            name = svc.metadata.name
            namespace = svc.metadata.namespace
            cluster_ip = svc.spec.cluster_ip
            
            health_path, metrics_path = get_service_config(svc)

            target_port = None
            if svc.spec.ports:
                for p in svc.spec.ports:
                    if p.name in ["metrics", "http", "api"] or p.port in [9090, 8080, 80]:
                        target_port = p.port
                        break
                if not target_port and svc.spec.ports:
                    target_port = svc.spec.ports[0].port

            # 1. Status Check
            endpoint_status = "DOWN"
            try:
                endpoints = v1.read_namespaced_endpoints(name, namespace)
                if endpoints.subsets:
                    for subset in endpoints.subsets:
                        if subset.addresses and len(subset.addresses) > 0:
                            endpoint_status = "UP"
                            break
            except ApiException:
                pass

            final_status = 0 # Down
            details = "No endpoints"
            
            if endpoint_status == "UP":
                is_healthy, health_details = validate_service_health(cluster_ip, target_port, health_path)
                details = health_details
                if is_healthy:
                    final_status = 1 # Up
            
            # 2. Update Local Cache for Observable Gauge
            new_cache[(name, namespace)] = (
                final_status,
                {"k8s.service.name": name, "k8s.namespace.name": namespace}
            )

            # 3. Scrape & Record OTLP Log
            scraped_data = {}
            if final_status == 1:
                scraped_data = fetch_metrics(cluster_ip, target_port, metrics_path) or {}
            
            # Emit a structured log record for this service
            otel_logger.info(
                f"Service Check: {name}.{namespace}",
                extra={
                    "service_status": "UP" if final_status == 1 else "DOWN",
                    "details": details,
                    "scraped_metrics": json.dumps(scraped_metrics), # Serialize to string
                    "k8s.service.name": name,
                    "k8s.namespace.name": namespace
                }
            )
        
        # Atomically update global cache
        with CACHE_LOCK:
            SERVICE_STATUS_CACHE.clear()
            SERVICE_STATUS_CACHE.update(new_cache)

    except ApiException as e:
        logger.error(f"K8s API Error: {e}")

def main():
    logger.info(f"OTLP Reporter started. Endpoint: {OTEL_ENDPOINT}")
    
    # Initial collection
    collect_and_report()
    
    schedule.every(CHECK_INTERVAL).seconds.do(collect_and_report)
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    main()
