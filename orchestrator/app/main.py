from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
import uvicorn
from pydantic import BaseModel
from typing import Optional, List, Dict, Any, Set, Union
import httpx
import asyncio
import json
import logging
import time
import os
import random
from iotdb.Session import Session
from iotdb.utils.IoTDBConstants import TSDataType, TSEncoding, Compressor
from sqlglot import parse_one, exp
from functools import lru_cache
import hashlib
from prometheus_client import Counter, Histogram, generate_latest, REGISTRY


logger = logging.getLogger(__name__)


try:
    from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
    KAFKA_AVAILABLE = True
except ImportError:
    logger.warning("aiokafka not available, using dummy implementation")

    class DummyAIOKafkaProducer:
        async def start(self):
            pass

        async def stop(self):
            pass

        async def send_and_wait(self, topic, message):
            pass

    class DummyAIOKafkaConsumer:
        async def start(self):
            pass

        async def stop(self):
            pass

        def __aiter__(self):
            return self

        async def __anext__(self):
            raise StopAsyncIteration

    AIOKafkaProducer = DummyAIOKafkaProducer
    AIOKafkaConsumer = DummyAIOKafkaConsumer
    KAFKA_AVAILABLE = False


IOTDB_CLOUD_HOST = os.getenv("IOTDB_CLOUD_HOST", "iotdb-cloud")
IOTDB_CLOUD_PORT = int(os.getenv("IOTDB_CLOUD_PORT", "6667"))
IOTDB_USER = os.getenv("IOTDB_USER", "root")
IOTDB_PASSWORD = os.getenv("IOTDB_PASSWORD", "root")

"""边缘节点配置（动态）
支持通过环境变量 EDGE_NODE_LIST 指定边缘列表，例如：
EDGE_NODE_LIST=edge1,edge2,edge3
可选提供每个节点的 URL：EDGE_NODE_3_URL=http://edge-agent-3:8080
未设置则默认 http://edge-agent-{idx}:8080
IoTDB 主机默认 iotdb-edge-{idx}，端口 6667。
"""
EDGE_NODE_LIST = os.getenv("EDGE_NODE_LIST", "edge1,edge2")
_edge_names = [s.strip() for s in EDGE_NODE_LIST.split(',') if s.strip()]

def _edge_index_from_name(name: str) -> int:
    try:
        import re
        m = re.search(r"(\d+)$", name.strip())
        return int(m.group(1)) if m else 0
    except Exception:
        return 0

EDGE_NODES: Dict[str, Dict[str, Any]] = {}
for _ename in _edge_names:
    idx = _edge_index_from_name(_ename)
    if idx <= 0:
        continue
    default_url = f"http://edge-agent-{idx}:8080"
    url = os.getenv(f"EDGE_NODE_{idx}_URL", default_url)
    EDGE_NODES[_ename] = {
        "url": url,
        "iotdb_host": f"iotdb-edge-{idx}",
        "iotdb_port": 6667,
    }
if not EDGE_NODES:

    EDGE_NODES = {
        "edge1": {"url": os.getenv("EDGE_NODE_1_URL", "http://edge-agent-1:8080"), "iotdb_host": "iotdb-edge-1", "iotdb_port": 6667},
        "edge2": {"url": os.getenv("EDGE_NODE_2_URL", "http://edge-agent-2:8080"), "iotdb_host": "iotdb-edge-2", "iotdb_port": 6667},
    }



try:
    EDGE_DATA_LOCALITY_STATIC = json.loads(os.getenv("EDGE_DATA_LOCALITY", "{}"))
except Exception:
    EDGE_DATA_LOCALITY_STATIC = {}
EDGE_DATA_LOCALITY = dict(EDGE_DATA_LOCALITY_STATIC)


ML_SERVICE_URL = os.getenv("ML_SERVICE_URL", "http://ml-service:8000")
try:
    ML_TIMEOUT_MS = int(os.getenv("ML_TIMEOUT_MS", "250"))
except Exception:
    ML_TIMEOUT_MS = 250
try:
    CONF_THRESHOLD = float(os.getenv("CONF_THRESHOLD", "0.12"))
except Exception:
    CONF_THRESHOLD = 0.12
try:
    CB_OPEN_SECS = int(os.getenv("CB_OPEN_SECS", "20"))
except Exception:
    CB_OPEN_SECS = 20
try:
    CANARY_PERCENT = int(os.getenv("CANARY_PERCENT", "10"))
except Exception:
    CANARY_PERCENT = 10
CANARY_MODEL_VERSION = os.getenv("CANARY_MODEL_VERSION", "canary")
BASELINE_MODEL_VERSION = os.getenv("BASELINE_MODEL_VERSION", "default")


_cb_open_until: float = 0.0

def _cb_is_open(now: float) -> bool:
    return now < _cb_open_until

def _cb_trip(now: float) -> None:
    global _cb_open_until
    _cb_open_until = now + CB_OPEN_SECS

def _cb_close() -> None:
    
    global _cb_open_until
    _cb_open_until = 0.0

async def _cb_try_recover_ml() -> bool:
    
    try:
        url = f"{ML_SERVICE_URL}/health"
        if _httpx_client is None:
            _tmp_client = httpx.AsyncClient(timeout=1.0)
            resp = await _tmp_client.get(url)
            await _tmp_client.aclose()
        else:
            resp = await _httpx_client.get(url, timeout=1.0)
        if resp.status_code == 200:
            _cb_close()
            logger.info("Circuit breaker closed after successful ML /health probe")
            return True
    except Exception:
        pass
    return False


ML_LATENCY = Histogram('ml_inference_latency_seconds', 'ML prediction latency seconds')
ML_FALLBACK_COUNTER = Counter('fallback_total', 'Fallbacks triggered', ['reason'])
MODEL_VERSION_REQUESTS = Counter('model_version_requests_total', 'Requests sent to specific model version', ['model_version'])
SCHEDULER_OVERHEAD_HIST = Histogram('scheduler_overhead_seconds', 'Estimated scheduler overhead seconds')
DECISION_SCORE_SECONDS = Histogram('decision_expected_latency_seconds', 'Composite expected latency seconds', ['plan'])
SLO_GATE_TRIGGERS = Counter('slo_gate_triggers_total', 'Times SLO gate forced baseline')


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_QUERY_TOPIC = "iotdb_queries"
KAFKA_RESULT_TOPIC = "iotdb_results"
EXPLORATION_RATE = float(os.getenv("EXPLORATION_RATE", "0.01"))
ORCH_LOG_VERBOSE = os.getenv("ORCHESTRATOR_LOG_VERBOSE", "false").lower() in ("1", "true", "yes")
FAST_PATH_SIMPLE_AGG = os.getenv("FAST_PATH_SIMPLE_AGG", "1").lower() in ("1","true","yes")
DECISION_CACHE_TTL_S = float(os.getenv("DECISION_CACHE_TTL_S", "60"))
DECISION_CACHE_MAX = int(os.getenv("DECISION_CACHE_MAX", "1024"))
try:
    SCHEDULER_OVERHEAD_MS = float(os.getenv("SCHEDULER_OVERHEAD_MS", "50"))
except Exception:
    SCHEDULER_OVERHEAD_MS = 50.0
try:
    TAIL_WEIGHT_P95 = float(os.getenv("TAIL_WEIGHT_P95", "0.6"))
except Exception:
    TAIL_WEIGHT_P95 = 0.6
try:
    TAIL_WEIGHT_P50 = float(os.getenv("TAIL_WEIGHT_P50", "0.4"))
except Exception:
    TAIL_WEIGHT_P50 = 0.4
SLO_BASELINE = os.getenv("SLO_BASELINE", "cloud")
try:
    SLO_MARGIN_MS = float(os.getenv("SLO_MARGIN_MS", "50"))
except Exception:
    SLO_MARGIN_MS = 50.0
PRE_ML_SLO_ENABLE = os.getenv("PRE_ML_SLO_ENABLE", "1").lower() in ("1","true","yes")
try:
    PRE_ML_SLO_MARGIN_MS = float(os.getenv("PRE_ML_SLO_MARGIN_MS", "20"))
except Exception:
    PRE_ML_SLO_MARGIN_MS = 20.0
try:
    PRE_ML_FORCE_CLOUD_P50_MS = float(os.getenv("PRE_ML_FORCE_CLOUD_P50_MS", "30"))
except Exception:
    PRE_ML_FORCE_CLOUD_P50_MS = 30.0


DISABLE_HYBRID = os.getenv("DISABLE_HYBRID", "0").lower() in ("1", "true", "yes")


try:
    DECISION_BUDGET_MS = int(os.getenv("DECISION_BUDGET_MS", "0"))          
except Exception:
    DECISION_BUDGET_MS = 0
BASELINE_FALLBACK_STRATEGY = os.getenv("BASELINE_FALLBACK_STRATEGY", "cloud")


try:
    _STARTUP_WARMUP_REMAINING = int(os.getenv("PRE_ML_WARMUP_REQUESTS", "20"))
except Exception:
    _STARTUP_WARMUP_REMAINING = 20
PREML_SLO_ENABLE = os.getenv("PREML_SLO_ENABLE", "1").lower() in ("1","true","yes")
try:
    PREML_SLO_P50_MAX_MS = float(os.getenv("PREML_SLO_P50_MAX_MS", "80"))
except Exception:
    PREML_SLO_P50_MAX_MS = 80.0
KAFKA_LOGGING_ENABLED = os.getenv("KAFKA_LOGGING_ENABLED", "0").lower() in ("1","true","yes")

producer: AIOKafkaProducer = None
consumer: AIOKafkaConsumer = None
cloud_session: Session = None
edge_sessions = {}                  

_iotdb_session_lock = asyncio.Lock()
FEEDBACK_CONTEXT: Dict[str, Dict[str, Any]] = {}
_feedback_buffer: List[Dict[str, Any]] = []

_EDGE_RR_IDX = 0


EDGE_RUNTIME_METRICS: Dict[str, Dict[str, Any]] = {}
try:
    EDGE_METRICS_TTL_S: float = float(os.getenv("EDGE_METRICS_TTL_S", "120"))
except Exception:
    EDGE_METRICS_TTL_S = 120.0


query_stats = {"cloud": {"count": 0, "avg_time": 0}}
for _k in EDGE_NODES.keys():
    query_stats[_k] = {"count": 0, "avg_time": 0}


from collections import deque, defaultdict
_ROLLING_LAT_S = defaultdict(lambda: deque(maxlen=200))                              

def _record_latency_sample(location: str, duration_s: float, ok: bool) -> None:
    if not location or not isinstance(duration_s, (int, float)):
        return
    if ok:
        try:
            _ROLLING_LAT_S[location].append(float(duration_s))
        except Exception:
            pass

def _percentile(sorted_vals, pct: float) -> float:
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    if n == 1:
        return float(sorted_vals[0])

    k = (pct/100.0) * (n - 1)
    f = int(k)
    c = min(f + 1, n - 1)
    if f == c:
        return float(sorted_vals[f])
    d0 = sorted_vals[f] * (c - k)
    d1 = sorted_vals[c] * (k - f)
    return float(d0 + d1)

def _p50_p95_for(location: str) -> (float, float):
    try:
        arr = list(_ROLLING_LAT_S.get(location, []))
        if not arr:
            return 0.0, 0.0
        arr.sort()
        return _percentile(arr, 50.0), _percentile(arr, 95.0)
    except Exception:
        return 0.0, 0.0

app = FastAPI()
_httpx_client: httpx.AsyncClient = None


_SQL_REGEX_CACHE: Dict[str, Any] = {}


ORCH_DISABLE_KAFKA = os.getenv("ORCH_DISABLE_KAFKA", "0").lower() in ("1", "true", "yes")
ORCH_LAZY_EDGE_CONNECT = os.getenv("ORCH_LAZY_EDGE_CONNECT", "1").lower() in ("1", "true", "yes")


FEATURE_SET = os.getenv("FEATURE_SET", "extended").strip().lower()
FEATURE_VERSION = "f_minimal_v1" if FEATURE_SET == "minimal" else os.getenv("FEATURE_VERSION", "f_extended_v1")


MINIMAL_FEATURE_NAMES: List[str] = [

    "estimated_points_scanned",
    "num_filter_conditions",

    "fraction_steps_cloud",
    "plan_tree_depth",

    "avg_cpu_utilization",
    "memory_available_mb",
    "network_latency_ms",
    "io_read_mb_s",

    "p95_latency_for_q_type",
    "p50_latency_for_q_type",
    "query_count_last_1_min_on_node",

    "q_type_pull",
    "q_type_simple_agg",
    "q_type_complex_calc",
    "domain_is_edge",
]


_CLOUD_BACKOFF_S: float = 1.0
_CLOUD_NEXT_RETRY_TS: float = 0.0
_EDGE_BACKOFF_S: Dict[str, float] = {}
_EDGE_NEXT_RETRY_TS: Dict[str, float] = {}


_DECISION_CACHE: Dict[str, Dict[str, Any]] = {}

def _now_s() -> float:
    try:
        return time.time()
    except Exception:
        return 0.0

def _norm_env_for_cache(env: Dict[str, Any]) -> Dict[str, Any]:

    keep_keys = [
        "network_bandwidth_mbps", "network_utilization"
    ]
    out = {}
    if isinstance(env, dict):
        for k in keep_keys:
            if k in env:
                out[k] = env[k]
    return out

def _mk_cache_key(sql: str, env: Dict[str, Any]) -> str:
    return json.dumps({"sql": sql.strip(), "env": _norm_env_for_cache(env or {})}, sort_keys=True, ensure_ascii=False)

def _mk_cache_key_sql_only(sql: str) -> str:
    return json.dumps({"sql": sql.strip()}, sort_keys=True, ensure_ascii=False)

def _is_simple_aggregate(sql: str) -> bool:
    key = f"SIMPLE_AGG:{sql}"
    cached = _sql_cache_get(key)
    if cached is not None:
        return bool(cached)
    try:
        import re
        s = sql.strip()

        if re.search(r"\bJOIN\b|\bUNION\b|\bSUBQUERY\b", s, flags=re.IGNORECASE):
            _sql_cache_set(key, False)
            return False

        if re.search(r"\bORDER\s+BY\b", s, flags=re.IGNORECASE):
            _sql_cache_set(key, False)
            return False

        agg_matches = re.findall(r"\b(COUNT|AVG|SUM|MIN|MAX)\s*\(", s, flags=re.IGNORECASE)
        is_simple = (len(agg_matches) == 1)
        _sql_cache_set(key, is_simple)
        return is_simple
    except Exception:
        _sql_cache_set(key, False)
        return False

def _decision_cache_get(key: str) -> Optional[str]:
    try:
        item = _DECISION_CACHE.get(key)
        if not item:
            return None
        if (_now_s() - item.get("ts", 0)) > DECISION_CACHE_TTL_S:
            _DECISION_CACHE.pop(key, None)
            return None
        return item.get("decision")
    except Exception:
        return None

def _decision_cache_set(key: str, decision: str) -> None:
    try:
        if len(_DECISION_CACHE) >= max(16, DECISION_CACHE_MAX):

            try:
                _DECISION_CACHE.pop(next(iter(_DECISION_CACHE)))
            except Exception:
                _DECISION_CACHE.clear()
        _DECISION_CACHE[key] = {"decision": decision, "ts": _now_s()}
    except Exception:
        pass

def _sql_cache_get(key: str):
    return _SQL_REGEX_CACHE.get(key)

def _sql_cache_set(key: str, value: Any):

    try:
        if len(_SQL_REGEX_CACHE) > 1024:
            _SQL_REGEX_CACHE.pop(next(iter(_SQL_REGEX_CACHE)))
    except Exception:
        pass
    _SQL_REGEX_CACHE[key] = value

def _sql_cache_split(part: str) -> List[str]:
    key = f"SPLIT:{part}"
    cached = _sql_cache_get(key)
    if cached is not None:
        return cached


    import re

    parts = [s.strip() for s in part.split(',') if s.strip()]
    res = []
    for p in parts:
        if '**' in p:


            root_path = p.replace('**', '').rstrip('.')
            if root_path:
                res.append(root_path)
        else:
            res.append(p)

    _sql_cache_set(key, res)
    return res


async def maintain_iotdb_sessions(interval_seconds: float = 30.0) -> None:
    global cloud_session, edge_sessions
    global _CLOUD_BACKOFF_S, _CLOUD_NEXT_RETRY_TS, _EDGE_BACKOFF_S, _EDGE_NEXT_RETRY_TS
    while True:
        try:

            try:
                need_reconnect_cloud = (
                    cloud_session is None or not hasattr(cloud_session, 'is_open') or not cloud_session.is_open()
                )
                if not need_reconnect_cloud:
                    try:
                        try:
                            ds = cloud_session.execute_query_statement("SHOW STORAGE GROUP")
                        except Exception:
                            ds = cloud_session.execute_query_statement("SHOW STORAGE GROUPS")

                        if hasattr(ds, 'close_operation_handle'):
                            ds.close_operation_handle()
                        elif hasattr(ds, 'close'):
                            ds.close()
                    except Exception as e:
                        logger.warning(f"Cloud IoTDB ping failed, will try reconnect: {e}")
                        need_reconnect_cloud = True
                if need_reconnect_cloud:
                    now_ts = time.time()
                    if now_ts < _CLOUD_NEXT_RETRY_TS:

                        pass
                    else:
                        try:
                            if cloud_session:
                                try:
                                    cloud_session.close()
                                except Exception:
                                    pass
                            cs = Session(IOTDB_CLOUD_HOST, IOTDB_CLOUD_PORT, IOTDB_USER, IOTDB_PASSWORD)
                            cs.open(False)
                            cloud_session = cs
                            logger.info(f"Reconnected to Cloud IoTDB at {IOTDB_CLOUD_HOST}:{IOTDB_CLOUD_PORT}")
                            _CLOUD_BACKOFF_S = 1.0
                            _CLOUD_NEXT_RETRY_TS = 0.0
                        except Exception as e:
                            logger.warning(f"Cloud IoTDB reconnect failed: {e}")

                            _CLOUD_BACKOFF_S = min(30.0, max(1.0, _CLOUD_BACKOFF_S * 2.0))
                            _CLOUD_NEXT_RETRY_TS = time.time() + _CLOUD_BACKOFF_S
            except Exception as e:
                logger.warning(f"Cloud IoTDB maintain error: {e}")


            for node_id, cfg in EDGE_NODES.items():
                try:
                    sess = edge_sessions.get(node_id)
                    need_reconnect_edge = (
                        sess is None or not hasattr(sess, 'is_open') or not sess.is_open()
                    )
                    if not need_reconnect_edge:
                        try:
                            try:
                                ds = sess.execute_query_statement("SHOW STORAGE GROUP")
                            except Exception:
                                ds = sess.execute_query_statement("SHOW STORAGE GROUPS")
                            if hasattr(ds, 'close_operation_handle'):
                                ds.close_operation_handle()
                            elif hasattr(ds, 'close'):
                                ds.close()
                        except Exception as e:
                            logger.warning(f"Edge {node_id} ping failed, will try reconnect: {e}")
                            need_reconnect_edge = True
                    if need_reconnect_edge:
                        now_ts = time.time()
                        next_ts = _EDGE_NEXT_RETRY_TS.get(node_id, 0.0)
                        if now_ts < next_ts:
                            continue
                        try:
                            if sess:
                                try:
                                    sess.close()
                                except Exception:
                                    pass
                            ns = Session(cfg["iotdb_host"], cfg["iotdb_port"], IOTDB_USER, IOTDB_PASSWORD)
                            ns.open(False)
                            edge_sessions[node_id] = ns
                            logger.info(f"Reconnected to Edge IoTDB at {cfg['iotdb_host']}:{cfg['iotdb_port']} ({node_id})")
                            _EDGE_BACKOFF_S[node_id] = 1.0
                            _EDGE_NEXT_RETRY_TS[node_id] = 0.0
                        except Exception as e:
                            logger.warning(f"Edge {node_id} reconnect failed: {e}")
                            backoff = _EDGE_BACKOFF_S.get(node_id, 1.0)
                            backoff = min(30.0, max(1.0, backoff * 2.0))
                            _EDGE_BACKOFF_S[node_id] = backoff
                            _EDGE_NEXT_RETRY_TS[node_id] = time.time() + backoff
                except Exception as e:
                    logger.warning(f"Edge {node_id} maintain error: {e}")
        except Exception as e:
            logger.warning(f"maintain_iotdb_sessions loop error: {e}")
        await asyncio.sleep(interval_seconds)


from .feature_engineering import FeatureEngineer
try:
    feature_engineer = FeatureEngineer(enable_history=True)
    logger.info("Using FeatureEngineer with history tracking")
except TypeError:
    feature_engineer = FeatureEngineer()
    logger.info("Using FeatureEngineer")

FEEDBACK_ROOT = os.getenv("FEEDBACK_ROOT", "root.ml.feedback")

PERF_LOG_ROOT = os.getenv("PERF_LOG_ROOT", "root.performance.logs.query_logs")
FEEDBACK_BUFFER_MAX = int(os.getenv("FEEDBACK_BUFFER_MAX", "200"))
FEEDBACK_FLUSH_INTERVAL_SEC = int(os.getenv("FEEDBACK_FLUSH_INTERVAL_SEC", "3"))

def _q_ident(name: str) -> str:
    return name

def ensure_feedback_schema():
    
    if not cloud_session or not hasattr(cloud_session, 'is_open') or not cloud_session.is_open():
        raise RuntimeError("Cloud session not open")
    try:

        cloud_session.execute_non_query_statement(f"CREATE DATABASE {FEEDBACK_ROOT}")
    except Exception:
        pass

    series = [
        (f"{FEEDBACK_ROOT}.latency_ms", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.rows", TSDataType.INT64, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.location", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.status", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.sql_hash", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.ml_recommended", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.plan_fp", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.feature_hash", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.sys_hash", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.explore", TSDataType.BOOLEAN, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.cost", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.energy", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.feature_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.feature_names_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.predictions_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{FEEDBACK_ROOT}.plan_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
    ]
    for path, dtype, enc, comp in series:
        try:
            cloud_session.create_time_series(path, dtype, enc, comp)
        except Exception:

            continue

def ensure_performance_log_schema():
    
    if not cloud_session or not hasattr(cloud_session, 'is_open') or not cloud_session.is_open():
        raise RuntimeError("Cloud session not open")
    try:
        cloud_session.execute_non_query_statement(f"CREATE DATABASE {PERF_LOG_ROOT}")
    except Exception:
        pass
    series = [
        (f"{PERF_LOG_ROOT}.plan_type", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.query_type", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.user_id", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),

        (f"{PERF_LOG_ROOT}.actual_latency_s", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.actual_cost", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.actual_energy", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),

        (f"{PERF_LOG_ROOT}.plan_tree_depth", TSDataType.INT32, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.fraction_steps_cloud", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.estimated_points_scanned", TSDataType.INT64, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.avg_cpu_utilization", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.min_memory_available_mb", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.network_latency_ms", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),

        (f"{PERF_LOG_ROOT}.container_cpu_limit", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.container_memory_limit_mb", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.container_network_mode", TSDataType.INT32, TSEncoding.PLAIN, Compressor.SNAPPY),

        (f"{PERF_LOG_ROOT}.static_features_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.plan_features_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.env_features_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.history_features_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.transfer_info_json", TSDataType.TEXT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.price_per_mb", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
        (f"{PERF_LOG_ROOT}.api_cost_used", TSDataType.FLOAT, TSEncoding.PLAIN, Compressor.SNAPPY),
    ]
    for path, dtype, enc, comp in series:
        try:
            cloud_session.create_time_series(path, dtype, enc, comp)
        except Exception:
            continue

def persist_performance_log(
    plan_type: str,
    query_type: str,
    user_id: str,
    actual_latency_s: float,
    actual_cost: float,
    actual_energy: float,
    plan_tree_depth: int,
    fraction_steps_cloud: float,
    estimated_points_scanned: int,
    avg_cpu_utilization: float,
    min_memory_available_mb: float,
    network_latency_ms: float,
    static_features: Dict[str, Any],
    plan_features: Dict[str, Any],
    env_features: Dict[str, Any],
    container_cpu_limit: float,
    container_memory_limit_mb: float,
    container_network_mode: int,
):
    if not cloud_session or not hasattr(cloud_session, 'is_open') or not cloud_session.is_open():
        return
    ts = int(time.time() * 1000)
    try:

            cloud_session.insert_record(
            device_id=PERF_LOG_ROOT,
            timestamp=ts,
            measurements=[
                "plan_type","query_type","user_id",
                "actual_latency_s","actual_cost","actual_energy",
                "plan_tree_depth","fraction_steps_cloud","estimated_points_scanned",
                "avg_cpu_utilization","min_memory_available_mb","network_latency_ms",
                "container_cpu_limit","container_memory_limit_mb","container_network_mode",
                    "static_features_json","plan_features_json","env_features_json",
                    "history_features_json","transfer_info_json","price_per_mb","api_cost_used",
            ],
            data_types=[
                TSDataType.TEXT, TSDataType.TEXT, TSDataType.TEXT,
                TSDataType.FLOAT, TSDataType.FLOAT, TSDataType.FLOAT,
                TSDataType.INT32, TSDataType.FLOAT, TSDataType.INT64,
                TSDataType.FLOAT, TSDataType.FLOAT, TSDataType.FLOAT,
                TSDataType.FLOAT, TSDataType.FLOAT, TSDataType.INT32,
                    TSDataType.TEXT, TSDataType.TEXT, TSDataType.TEXT,
                    TSDataType.TEXT, TSDataType.TEXT, TSDataType.FLOAT, TSDataType.FLOAT,
            ],
            values=[
                str(plan_type or ""), str(query_type or ""), str(user_id or ""),
                float(actual_latency_s), float(actual_cost), float(actual_energy),
                int(max(0, plan_tree_depth)), float(max(0.0, fraction_steps_cloud)), int(max(0, estimated_points_scanned)),
                float(avg_cpu_utilization), float(min_memory_available_mb), float(network_latency_ms),
                float(container_cpu_limit), float(container_memory_limit_mb), int(container_network_mode),
                json.dumps(static_features or {}, ensure_ascii=False),
                json.dumps(plan_features or {}, ensure_ascii=False),
                    json.dumps(env_features or {}, ensure_ascii=False),
                    json.dumps((env_features or {}).get("history_features") or {}, ensure_ascii=False),
                    json.dumps((env_features or {}).get("transfer_info") or {}, ensure_ascii=False),
                    float((env_features or {}).get("price_per_mb", -1.0)),
                    float((env_features or {}).get("api_cost_used", -1.0)),
            ],
        )
    except Exception as e:
        logger.warning(f"persist_performance_log failed: {e}")

def _flush_feedback_buffer():
    if not _feedback_buffer:
        return
    if not cloud_session or not hasattr(cloud_session, 'is_open') or not cloud_session.is_open():

        _feedback_buffer.clear()
        return
    try:

        while _feedback_buffer:
            item = _feedback_buffer.pop(0)
            cloud_session.insert_record(
                device_id=item["device_id"],
                timestamp=item["timestamp"],
                measurements=item["measurements"],
                data_types=item["data_types"],
                values=item["values"],
            )
    except Exception as e:
        logger.warning(f"_flush_feedback_buffer failed: {e}")

def _sha256_16(s: str) -> str:
    import hashlib
    return hashlib.sha256(s.encode('utf-8')).hexdigest()[:16]

def _fingerprint_plan(plan: Optional["DetailedQueryPlan"]) -> str:
    if not plan:
        return ""
    try:

        parts = [f"{s.operation}:{s.location}" for s in plan.steps]
        return _sha256_16("|".join(parts))
    except Exception:
        return ""

def _hash_list(v: Any) -> str:
    try:
        return _sha256_16(json.dumps(v, sort_keys=True, ensure_ascii=False))
    except Exception:
        return ""

def _approx_result_bytes(rows: List[List[Any]]) -> int:
    
    total = 0
    try:
        for row in (rows or []):
            try:
                for v in (row or []):
                    if v is None:
                        total += 0
                    elif isinstance(v, (int, float)):
                        total += 8
                    elif isinstance(v, bytes):
                        total += len(v)
                    elif isinstance(v, str):
                        total += len(v.encode('utf-8', errors='ignore'))
                    else:
                        total += len(str(v).encode('utf-8', errors='ignore'))
            except Exception:
                continue
    except Exception:
        return 0
    return int(max(0, total))

def _align_feature_vector(vec: List[float], feature_names: List[str]) -> List[float]:
    
    try:
        cleaned = []
        for x in (vec or []):
            try:
                cleaned.append(float(x))
            except Exception:
                cleaned.append(0.0)
        if not feature_names:
            return cleaned
        target_len = len(feature_names)
        if len(cleaned) < target_len:
            cleaned.extend([0.0] * (target_len - len(cleaned)))
        elif len(cleaned) > target_len:
            cleaned = cleaned[:target_len]
        return cleaned
    except Exception:
        return vec or []

async def get_real_scanned_points(sql: str, location: str) -> Optional[int]:
    
    explain_variants = [
        f"EXPLAIN ANALYZE {sql}",
        f"EXPLAIN {sql}",
    ]
    for ex_sql in explain_variants:
        try:
            ex = await execute_iotdb_query(ex_sql, location)
            if ex and ex.get("status") == "success":
                rows = ex.get("results") or []

                try:
                    import re
                    candidate_vals: List[int] = []
                    for row in rows:
                        for cell in (row or []):
                            s = str(cell)

                            m = re.search(r"(scanned\s*points|points\s*scanned|total\s*points)\D+(\d+)", s, flags=re.IGNORECASE)
                            if m:
                                candidate_vals.append(int(m.group(2)))
                            else:

                                if re.fullmatch(r"\d+", s or ""):
                                    try:
                                        candidate_vals.append(int(s))
                                    except Exception:
                                        pass
                    if candidate_vals:

                        return int(max(candidate_vals))
                except Exception:
                    pass
        except Exception:
            continue
    return None

def persist_feedback(sql: str, location: str, latency: float, rows: int, status: str,
                     ml_recommended: str = "", plan: Optional["DetailedQueryPlan"] = None,
                     feature_vector: Optional[List[float]] = None, system_metrics: Optional[Dict[str, Any]] = None,
                     explore: bool = False, cost: float = -1.0, energy: float = -1.0,
                     feature_names: Optional[List[str]] = None,
                     predictions: Optional[Dict[str, Dict[str, float]]] = None):
    
    if not cloud_session or not hasattr(cloud_session, 'is_open') or not cloud_session.is_open():
        logger.warning("persist_feedback skipped: cloud session not open")
        return
    timestamp = int(time.time() * 1000)
    sql_hash = _sha256_16(sql)
    try:
        device_id = FEEDBACK_ROOT                
        measurements = [
            "latency_ms",
            "rows",
            "location",
            "status",
            "sql_hash",
            "ml_recommended",
            "plan_fp",
            "feature_hash",
            "sys_hash",
            "explore",
            "cost",
            "energy",
            "feature_json",
            "feature_names_json",
            "predictions_json",
            "plan_json",
        ]
        data_types = [
            TSDataType.FLOAT,
            TSDataType.INT64,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.BOOLEAN,
            TSDataType.FLOAT,
            TSDataType.FLOAT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
            TSDataType.TEXT,
        ]
        values = [
            float(max(0.0, latency * 1000.0)),
            int(max(0, rows)),
            str(location or ""),
            str(status or ""),
            sql_hash,
            str(ml_recommended or ""),
            _fingerprint_plan(plan),
            _hash_list(feature_vector) if feature_vector is not None else "",
            _hash_list(system_metrics) if system_metrics is not None else "",
            bool(explore),
            float(cost),
            float(energy),
            json.dumps(feature_vector, ensure_ascii=False) if feature_vector is not None else "",
            json.dumps(feature_names, ensure_ascii=False) if feature_names is not None else "",
            json.dumps(predictions, ensure_ascii=False) if predictions is not None else "",
            json.dumps(plan.model_dump(), ensure_ascii=False) if plan is not None else "",
        ]

        _feedback_buffer.append({
            "device_id": device_id,
            "timestamp": timestamp,
            "measurements": measurements,
            "data_types": data_types,
            "values": values,
        })
        if len(_feedback_buffer) >= FEEDBACK_BUFFER_MAX:
            try:
                _flush_feedback_buffer()
            except Exception as fe:
                logger.warning(f"flush feedback buffer failed: {fe}")
    except Exception as e:
        logger.warning(f"persist_feedback failed: {e}")

class OrchestratorService:

    def extract_devices_and_measurements(self, sql_query: str) -> (List[str], List[str]):
        devices: List[str] = []
        measurements: List[str] = []
        try:
            parsed = parse_one(sql_query)
            for table in parsed.find_all(exp.Table):
                name = table.sql()
                if name not in devices:
                    devices.append(name)
            has_star = False
            for select_exp in parsed.find_all(exp.Select):
                for expression in select_exp.expressions:
                    if isinstance(expression, exp.Column):
                        col = expression.name
                        if col not in measurements:
                            measurements.append(col)
                    elif isinstance(expression, exp.Star):
                        has_star = True
                    else:

                        try:
                            txt = expression.sql().strip()
                            if '(' in txt and ')' in txt:
                                inner = txt[txt.find('(')+1:txt.rfind(')')].strip()
                                if inner and inner not in measurements:
                                    measurements.append(inner)
                        except Exception:
                            pass
            if has_star:
                logger.warning("SELECT * found, measurements list will be empty to indicate wildcard")
                measurements = []
        except Exception as e:
            logger.error(f"Error in extract_devices_and_measurements: {e}")

            try:
                import re
                key = f"FROM:{sql_query}"
                m_from = _sql_cache_get(key)
                if m_from is None:
                    m_from = re.search(r"\bfrom\b(.*?)(\bwhere\b|$)", sql_query, flags=re.IGNORECASE|re.DOTALL)
                    _sql_cache_set(key, m_from)
                if m_from:
                    from_part = m_from.group(1)
                    parts = _sql_cache_split(from_part)
                    for seg in parts:
                        if seg not in devices:
                            devices.append(seg)
                key2 = f"SEL:{sql_query}"
                m_sel = _sql_cache_get(key2)
                if m_sel is None:
                    m_sel = re.search(r"^\s*select\s+(.*?)\s+from\b", sql_query, flags=re.IGNORECASE|re.DOTALL)
                    _sql_cache_set(key2, m_sel)
                if m_sel:
                    sel_part = m_sel.group(1)
                    sel_parts = _sql_cache_split(sel_part)
                    for seg in sel_parts:
                        if '(' in seg and ')' in seg:
                            inner = seg[seg.find('(')+1:seg.rfind(')')].strip()
                            if inner and inner not in measurements:
                                measurements.append(inner)
                        elif seg != '*':
                            nm = seg.split()[-1]
                            if nm not in measurements:
                                measurements.append(nm)
            except Exception:
                pass
        return devices, measurements


    def infer_involved_edges(self, devices: List[str]) -> Set[str]:
        involved: Set[str] = set()

        for d in devices:
            matched = False
            for edge, prefixes in EDGE_DATA_LOCALITY.items():
                for prefix in prefixes:
                    if d.startswith(prefix):
                        involved.add(edge)
                        matched = True
                        break
                if matched:
                    break
            if matched:
                continue

            dl = d.lower()

            for known_edge in EDGE_NODES.keys():
                if known_edge in dl:
                    involved.add(known_edge)

            try:
                import re
                m = re.search(r"edge(\d+)", dl)
                if m:
                    cand = f"edge{m.group(1)}"
                    if cand in EDGE_NODES:
                        involved.add(cand)
            except Exception:
                pass
        if not involved:

            involved.update([k for k, s in edge_sessions.items() if s and hasattr(s, 'is_open') and s.is_open()])
        else:

            involved = {k for k in involved if edge_sessions.get(k) and hasattr(edge_sessions[k], 'is_open') and edge_sessions[k].is_open()}
        return involved


    def has_aggregation(self, sql_query: str) -> bool:
        try:
            parsed = parse_one(sql_query)
            if any(isinstance(expr, exp.AggFunc) for expr in parsed.find_all(exp.Func)):
                return True

            return parsed.find(exp.Group) is not None
        except Exception:
            return False

orchestrator_service = OrchestratorService()

class QueryPlanStep(BaseModel):
    operation: str
    location: str                         
    sub_query: Optional[str] = None

class DetailedQueryPlan(BaseModel):
    steps: List[QueryPlanStep]
    overall_strategy: str = ""

class QueryRequest(BaseModel):
    sql_query: str
    system_metrics: dict
    schema_version: Optional[str] = "v1"
    prediction: Optional[float] = None
    preferred_location: Optional[str] = None

    force_plan: Optional[str] = None

    detailed_predictions: Optional[Dict[str, Dict[str, float]]] = None
    recommended_plan: Optional[DetailedQueryPlan] = None                               

    @classmethod
    def model_validate(cls, value):
        obj = super().model_validate(value)

        if not getattr(obj, 'sql_query', '').strip():
            raise ValueError("sql_query required")
        sv = getattr(obj, 'schema_version', 'v1')
        if sv not in (None, '', 'v1'):
            raise ValueError(f"unsupported schema_version: {sv}")
        if not isinstance(obj.system_metrics, dict):
            raise ValueError("system_metrics must be an object")
        return obj

class QueryResult(BaseModel):
    query_id: str
    sql_query: str
    execution_location: str                       
    execution_time: float
    result_count: int
    results: List[Any]
    status: str                  
    error_message: Optional[str] = None

    ml_recommendation: Optional[str] = None
    ml_reason: Optional[str] = None
    ml_predictions: Optional[Dict[str, Dict[str, float]]] = None
    detailed_query_plan: Optional[DetailedQueryPlan] = None            

class MLServiceResponse(BaseModel):
    predictions: Dict[str, Dict[str, float]]
    recommended_plan: DetailedQueryPlan                                
    recommendation_reason: str

@app.on_event("startup")
async def startup_event():
    global producer, consumer, cloud_session, edge_sessions
    global _httpx_client


    if not ORCH_DISABLE_KAFKA:
        try:
            if KAFKA_AVAILABLE:
                producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
                await producer.start()
                logger.info("Kafka Producer started")
            else:
                producer = AIOKafkaProducer()
                await producer.start()
                logger.info("Dummy Kafka Producer started")
        except Exception as e:
            logger.warning(f"Kafka Producer init failed (non-blocking): {e}")
            producer = None
        try:
            if KAFKA_AVAILABLE:
                consumer = AIOKafkaConsumer(
                    KAFKA_RESULT_TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    group_id="orchestrator_group"
                )
                await consumer.start()
                logger.info("Kafka Consumer started")
                asyncio.create_task(consume_results())
            else:
                consumer = AIOKafkaConsumer()
                await consumer.start()
                logger.info("Dummy Kafka Consumer started")
                asyncio.create_task(consume_results())
        except Exception as e:
            logger.warning(f"Kafka Consumer init failed (non-blocking): {e}")
            consumer = None
    else:
        logger.info("Kafka init disabled by ORCH_DISABLE_KAFKA=1")


    try:
        cloud_session = Session(IOTDB_CLOUD_HOST, IOTDB_CLOUD_PORT, IOTDB_USER, IOTDB_PASSWORD)
        cloud_session.open(False)
        logger.info(f"Connected to Cloud IoTDB at {IOTDB_CLOUD_HOST}:{IOTDB_CLOUD_PORT}")

        try:
            ensure_feedback_schema()
        except Exception as ee:
            logger.warning(f"ensure_feedback_schema failed: {ee}")

        try:
            ensure_performance_log_schema()
        except Exception as ee2:
            logger.warning(f"ensure_performance_log_schema failed: {ee2}")
    except Exception as e:
        logger.error(f"Failed to connect to Cloud IoTDB: {e}")
        cloud_session = None


    if not ORCH_LAZY_EDGE_CONNECT:
        for node_id, node_info in EDGE_NODES.items():
            try:
                session = Session(node_info["iotdb_host"], node_info["iotdb_port"], IOTDB_USER, IOTDB_PASSWORD)
                session.open(False)
                edge_sessions[node_id] = session
                logger.info(f"Connected to Edge IoTDB at {node_info['iotdb_host']}:{node_info['iotdb_port']}")
            except Exception as e:
                logger.warning(f"Edge IoTDB init failed (non-blocking) for {node_id}: {e}")
                edge_sessions[node_id] = None
    else:
        logger.info("Edge IoTDB connections are deferred by ORCH_LAZY_EDGE_CONNECT=1")


    asyncio.create_task(collect_edge_metrics())

    asyncio.create_task(refresh_data_locality())

    asyncio.create_task(periodic_flush_feedback())

    try:
        interval = float(os.getenv("IOTDB_SESSION_MAINTAIN_INTERVAL", "30"))
    except Exception:
        interval = 30.0
    asyncio.create_task(maintain_iotdb_sessions(interval_seconds=interval))

    try:
        try:
            ml_timeout_s = float(os.getenv("ML_HTTP_TIMEOUT_S", "2"))
        except Exception:
            ml_timeout_s = 2.0
        _httpx_client = httpx.AsyncClient(timeout=ml_timeout_s)
    except Exception as e:
        logger.warning(f"Init httpx client failed: {e}")

@app.on_event("shutdown")
async def shutdown_event():
    global cloud_session, edge_sessions
    global _httpx_client


    if producer:
        try:
            await producer.stop()
            logger.info("Kafka Producer stopped")
        except:
            logger.warning("Failed to stop Kafka Producer")


    if consumer:
        try:
            await consumer.stop()
            logger.info("Kafka Consumer stopped")
        except:
            logger.warning("Failed to stop Kafka Consumer")


    if cloud_session:
        try:

            try:
                _flush_feedback_buffer()
            except Exception as e:
                logger.warning(f"flush on shutdown failed: {e}")
            cloud_session.close()
            logger.info("Cloud IoTDB Session closed")
        except:
            logger.warning("Failed to close Cloud IoTDB Session")


    for node_id, session in edge_sessions.items():
        if session:
            try:
                session.close()
                logger.info(f"Edge IoTDB Session {node_id} closed")
            except:
                logger.warning(f"Failed to close Edge IoTDB Session {node_id}")

    try:
        if _httpx_client:
            await _httpx_client.aclose()
    except Exception:
        pass

async def execute_iotdb_query(sql: str, location: str = "cloud") -> Dict:
    
    global cloud_session, edge_sessions
    session = None
    start_time = time.time()
    results = []
    status = "error"
    error_message = None


    async with _iotdb_session_lock:

        if location == "cloud":
            session = cloud_session
            location_name = "Cloud IoTDB"
        elif location in edge_sessions:
            session = edge_sessions[location]
            location_name = f"Edge IoTDB ({location})"
        else:
            error_message = f"Invalid location: {location}"
            logger.error(error_message)
            return {
                "status": status,
                "results": results,
                "execution_time": 0,
                "error_message": error_message
            }


        if not session or not hasattr(session, 'is_open') or not session.is_open():
            try:
                if location == "cloud":
                    cs = Session(IOTDB_CLOUD_HOST, IOTDB_CLOUD_PORT, IOTDB_USER, IOTDB_PASSWORD)
                    cs.open(False)
                    cloud_session = cs        
                    session = cloud_session
                    location_name = "Cloud IoTDB"
                    logger.info("On-demand reconnected Cloud IoTDB session")
                elif location in EDGE_NODES:
                    cfg = EDGE_NODES.get(location, {})
                    ns = Session(cfg.get("iotdb_host", ""), cfg.get("iotdb_port", 6667), IOTDB_USER, IOTDB_PASSWORD)
                    ns.open(False)
                    edge_sessions[location] = ns
                    session = ns
                    location_name = f"Edge IoTDB ({location})"
                    logger.info(f"On-demand reconnected Edge IoTDB session for {location}")
            except Exception as _e:
                error_message = f"{location_name} session is not open."
                logger.error(error_message)
                return {
                    "status": status,
                    "results": results,
                    "execution_time": 0,
                    "error_message": error_message
                }

    try:

        if ORCH_LOG_VERBOSE:
            logger.info(f"Executing IoTDB query on {location_name}: {sql}")
        session_dataset = session.execute_query_statement(sql)


        effective_limit = None
        try:
            import re as _re
            m = _re.search(r"\bLIMIT\s+(\d+)\b", sql, flags=_re.IGNORECASE)
            sql_limit = int(m.group(1)) if m else None
        except Exception:
            sql_limit = None
        try:
            env_limit = int(os.getenv("RESULT_READ_LIMIT", "100"))
        except Exception:
            env_limit = 100
        if sql_limit is not None and env_limit > 0:
            effective_limit = min(sql_limit, env_limit)
        elif sql_limit is not None:
            effective_limit = sql_limit
        elif env_limit > 0:
            effective_limit = env_limit

        def _sanitize_value(v):
            try:
                if isinstance(v, bytes):
                    return v.decode('utf-8', errors='replace')
                if isinstance(v, (list, tuple)):
                    return [_sanitize_value(x) for x in v]
                if isinstance(v, dict):
                    return {k: _sanitize_value(val) for k, val in v.items()}
                return v
            except Exception:
                return str(v)

        read_ok = False
        read_count = 0
        try:
            while session_dataset.has_next():
                row = session_dataset.next()
                try:
                    if hasattr(row, "get_fields"):
                        fields = row.get_fields() or []
                        values = [_sanitize_value(getattr(f, 'get_value', lambda: None)()) for f in fields]
                    elif hasattr(row, "get_fields_list"):
                        values = _sanitize_value(row.get_fields_list() or [])
                    else:
                        values = [_sanitize_value(str(row))]
                except Exception:
                    values = []
                results.append(values)
                read_count += 1
                if effective_limit is not None and read_count >= effective_limit:
                    break
            read_ok = True
        except Exception:
            read_ok = False


        if not read_ok:
            try:
                if hasattr(session_dataset, 'todf'):
                    df = session_dataset.todf()
                    try:

                        if hasattr(session_dataset, 'close_operation_handle'):
                            session_dataset.close_operation_handle()
                        elif hasattr(session_dataset, 'close'):
                            session_dataset.close()
                    except Exception:
                        pass
                    if df is not None:
                        try:

                            for col in list(df.columns):
                                try:
                                    df[col] = df[col].apply(_sanitize_value)
                                except Exception:
                                    pass

                            for _, r in df.iterrows():
                                results.append([_sanitize_value(r[c]) for c in df.columns])
                        except Exception:
                            pass
            except Exception:
                pass


        if hasattr(session_dataset, "close_operation_handle"):
            session_dataset.close_operation_handle()
        elif hasattr(session_dataset, "close"):
            session_dataset.close()
        execution_time = time.time() - start_time


        stats = query_stats.get(location, {"count": 0, "avg_time": 0})
        stats["count"] += 1
        stats["avg_time"] = ((stats["avg_time"] * (stats["count"] - 1)) + execution_time) / stats["count"]

        logger.info(f"IoTDB query executed successfully on {location_name}. Rows returned: {len(results)}. Time: {execution_time:.4f}s")
        status = "success"
        return {
            "status": status,
            "results": results,
            "execution_time": execution_time,
            "error_message": None
        }
    except Exception as e:
        error_message = f"Error executing IoTDB query on {location_name}: {e}"
        logger.error(error_message)
        return {
            "status": status,
            "results": results,
            "execution_time": time.time() - start_time,
            "error_message": error_message
        }

async def collect_edge_metrics():
    
    while True:
        try:
            for node_id, node_info in EDGE_NODES.items():
                try:

                    client = _httpx_client
                    created = False
                    if client is None:
                        client = httpx.AsyncClient()
                        created = True
                    try:
                        response = await client.get(f"{node_info['url']}/metrics/json", timeout=10)
                        if response.status_code == 200:
                            ctype = (response.headers.get("content-type") or "").lower()
                            metrics = {}
                            is_json = ("application/json" in ctype)
                            if is_json:
                                try:
                                    metrics = response.json()
                                except Exception:
                                    metrics = {}

                            now_ts = time.time()
                            normalized = {
                                "cpu_utilization": float(metrics.get("cpu_utilization", 0.0) or 0.0),
                                "memory_utilization": float(metrics.get("memory_utilization", 0.0) or 0.0),
                                "network_bandwidth_mbps": float(metrics.get("network_bandwidth_mbps", 0.0) or 0.0),
                                "network_latency_ms": float(metrics.get("network_latency_ms", 0.0) or 0.0),
                                "network_utilization": float(metrics.get("network_utilization", 0.0) or 0.0),

                                "io_read_mb_s": float(metrics.get("io_read_mb_s", 0.0) or 0.0),
                                "io_write_mb_s": float(metrics.get("io_write_mb_s", 0.0) or 0.0),
                                "observed_at_ts": now_ts,
                                "source": "edge_agent",
                                "unit_map": {
                                    "cpu_utilization": "%",
                                    "memory_utilization": "%",
                                    "network_bandwidth_mbps": "Mbps",
                                    "network_latency_ms": "ms",
                                    "network_utilization": "ratio",
                                    "io_read_mb_s": "MB/s",
                                    "io_write_mb_s": "MB/s",
                                },
                                "valid": bool(is_json and bool(metrics))
                            }

                            try:
                                mem_avail = metrics.get("memory_available_mb")
                                if mem_avail is None:
                                    total_mb = metrics.get("memory_total_mb")
                                    util = metrics.get("memory_utilization")
                                    if total_mb is not None and util is not None:
                                        mem_avail = float(total_mb) * max(0.0, (100.0 - float(util))) / 100.0
                                normalized["memory_available_mb"] = float(mem_avail or 0.0)
                            except Exception:
                                normalized["memory_available_mb"] = 0.0
                            EDGE_RUNTIME_METRICS[node_id] = normalized
                            if normalized["valid"]:
                                logger.info(f"Collected metrics from {node_id}: CPU {normalized['cpu_utilization']}%, Memory {normalized['memory_utilization']}%")
                            else:

                                logger.info(f"Collected metrics from {node_id}: non-JSON payload (len={len(response.text or '')})")
                        else:
                            logger.warning(f"Failed to collect metrics from {node_id}: HTTP {response.status_code}")
                    finally:
                        if created:
                            try:
                                await client.aclose()
                            except Exception:
                                pass
                except Exception as e:
                    logger.error(f"Error collecting metrics from {node_id}: {e}")
        except Exception as e:
            logger.error(f"Error in collect_edge_metrics: {e}")


        await asyncio.sleep(30)

async def refresh_data_locality(interval_seconds: int = 1200):
    
    global EDGE_DATA_LOCALITY
    while True:
        updated: Dict[str, List[str]] = {}
        try:
            for edge_name, session in edge_sessions.items():
                if not session or not hasattr(session, 'is_open') or not session.is_open():
                    continue
                try:
                    ds = session.execute_query_statement("SHOW DEVICES root.*")

                    prefixes: List[str] = []
                    try:
                        df = ds.todf()
                        if not df.empty:
                            col = df.columns[0]
                            prefixes = [str(v) for v in df[col].tolist()]
                    except Exception:
                        while ds.has_next():
                            r = ds.next()
                            first_value = None
                            if hasattr(r, 'get_fields'):
                                fs = r.get_fields() or []
                                first_value = fs[0].get_value() if fs else None
                            elif hasattr(r, 'get_fields_list'):
                                fs = r.get_fields_list() or []
                                first_value = fs[0] if fs else None
                            if first_value is not None:
                                prefixes.append(str(first_value))
                    if hasattr(ds, 'close_operation_handle'):
                        ds.close_operation_handle()
                    elif hasattr(ds, 'close'):
                        ds.close()

                    updated[edge_name] = sorted(list({p for p in prefixes if p and p.startswith('root.')}))
                except Exception as e:
                    logger.warning(f"refresh_data_locality: failed to fetch devices from {edge_name}: {e}")


            merged: Dict[str, List[str]] = {}
            all_edges = set(list(EDGE_DATA_LOCALITY_STATIC.keys()) + list(updated.keys()))
            for e in all_edges:
                static_list = EDGE_DATA_LOCALITY_STATIC.get(e, [])
                dynamic_list = updated.get(e, [])
                merged[e] = sorted(list({*static_list, *dynamic_list}))

            EDGE_DATA_LOCALITY = merged
            logger.info(f"Data locality updated: {json.dumps({k: len(v) for k, v in EDGE_DATA_LOCALITY.items()})}")
        except Exception as e:
            logger.error(f"refresh_data_locality error: {e}")

        await asyncio.sleep(interval_seconds)

async def periodic_flush_feedback():
    while True:
        try:
            _flush_feedback_buffer()
        except Exception as e:
            logger.warning(f"periodic_flush_feedback error: {e}")
        await asyncio.sleep(FEEDBACK_FLUSH_INTERVAL_SEC)

async def consume_results():
    
    if not consumer:
        logger.warning("Kafka consumer not available, skipping consume_results")
        return

    try:
        async for msg in consumer:
            result = json.loads(msg.value.decode())
            end_time = time.time()
            start_time = result.get("timestamp")

            if start_time:
                elapsed_time = end_time - start_time
                logger.info(f"Consumed result for query: {result.get('sql_query')} in {elapsed_time:.4f} seconds")
            else:
                logger.info(f"Consumed result: {result}")


            if "recommended_plan" in result:
                recommended_plan = result["recommended_plan"]
                predictions = result.get("predictions", {})
                original_query = result["sql_query"]
                query_id = result.get("query_id", f"query_{int(time.time() * 1000)}")

                logger.info(f"ML service recommendation for query '{original_query}': {recommended_plan}")
                logger.info(f"Detailed predictions: {json.dumps(predictions, indent=2)}")


                execution_location = result.get("execution_location")
                if not execution_location:

                    execution_location = recommended_plan


                    execution_location = override_based_on_current_state(
                        recommended_plan,
                        predictions,
                        result.get("system_metrics", {})
                    )

                logger.info(f"Query {query_id} will be executed on {execution_location} (recommended: {recommended_plan})")


                query_result = await execute_iotdb_query(original_query, execution_location)


                query_response = QueryResult(
                    query_id=query_id,
                    sql_query=original_query,
                    execution_location=execution_location,
                    execution_time=query_result["execution_time"],
                    result_count=len(query_result["results"]),
                    results=query_result["results"][:10] if query_result["results"] else [],
                    status=query_result["status"],
                    error_message=query_result["error_message"],
                    ml_recommendation=recommended_plan,
                    ml_reason=result.get("recommendation_reason", ""),
                    ml_predictions=predictions
                )


                if producer:
                    await producer.send_and_wait(
                        KAFKA_RESULT_TOPIC,
                        json.dumps(query_response.model_dump()).encode('utf-8')
                    )

                logger.info(f"Query {query_id} completed with status {query_result['status']} on {execution_location}")
            else:
                logger.warning("No 'recommended_plan' found in ML service result.")

    except Exception as e:
        logger.error(f"Error consuming Kafka messages: {e}")

        await asyncio.sleep(5)
        asyncio.create_task(consume_results())

def override_based_on_current_state(
    recommended_plan: str,
    predictions: Dict[str, Dict[str, float]],
    system_metrics: Dict[str, float]
) -> str:
    

    cpu_utilization = system_metrics.get("cpu_utilization", 0)
    memory_utilization = system_metrics.get("memory_utilization", 0)


    if cpu_utilization > 80 and recommended_plan.startswith("edge"):
        logger.info(f"Overriding recommendation due to high CPU load ({cpu_utilization}%)")
        return "cloud"


    if memory_utilization > 80 and recommended_plan.startswith("edge"):
        logger.info(f"Overriding recommendation due to high memory usage ({memory_utilization}%)")
        return "cloud"


    if recommended_plan == "cloud" and cpu_utilization < 30:

        available_edges = [node for node in EDGE_NODES.keys() if edge_sessions.get(node)]
        if available_edges:
            logger.info(f"Overriding recommendation due to low system load ({cpu_utilization}%)")
            return random.choice(available_edges)


    return recommended_plan

@app.get("/", response_class=HTMLResponse)
async def read_root():
    return "<h1>IoTDB ML Scheduler Orchestrator</h1>"

@app.get("/health")
async def health_check():

    components = {
        "cloud_iotdb": cloud_session is not None and hasattr(cloud_session, 'is_open') and cloud_session.is_open(),
        "edge_iotdb": {node: session is not None and hasattr(session, 'is_open') and session.is_open()
                       for node, session in edge_sessions.items()},
        "kafka_producer": producer is not None,
        "kafka_consumer": consumer is not None,
        "ml_service": False
    }


    ml_service_available = False
    ml_service_model_available = False
    try:
        if _httpx_client is None:
            _tmp_client = httpx.AsyncClient(timeout=5)
            response = await _tmp_client.get(f"{ML_SERVICE_URL}/health")
            await _tmp_client.aclose()
        else:
            response = await _httpx_client.get(f"{ML_SERVICE_URL}/health")
            ml_service_available = response.status_code == 200
            if ml_service_available:
                health_data = response.json()
                ml_service_model_available = health_data.get("model_available", False)
    except:
        ml_service_available = False
        ml_service_model_available = False

    components["ml_service"] = ml_service_available
    components["ml_model_available"] = ml_service_model_available


    edge_health = cold_start_engine.get_edge_health_status()
    components["cold_start_engine"] = {
        "available": True,
        "edge_health": edge_health,
        "last_health_check": cold_start_engine.last_health_check
    }


    core_components_healthy = all([
        components["cloud_iotdb"],
        any(components["edge_iotdb"].values()),
        components["kafka_producer"],
        components["kafka_consumer"]
    ])


    ml_or_fallback_available = components["ml_service"] or components["cold_start_engine"]["available"]

    overall_health = core_components_healthy and ml_or_fallback_available

    return {
        "status": "healthy" if overall_health else "degraded",
        "components": components,
        "cold_start_available": components["cold_start_engine"]["available"],
        "ml_service_available": ml_service_available,
        "ml_model_available": ml_service_model_available
    }

@app.get("/ready")
async def readiness_check():

    return {"ready": True}

@app.get("/metrics")
async def metrics():
    try:
        from starlette.responses import Response
        return Response(generate_latest(REGISTRY), media_type="text/plain")
    except Exception as e:
        return {"error": str(e)}

@app.get("/cold_start/status")
async def cold_start_status():
    
    edge_health = cold_start_engine.get_edge_health_status()
    return {
        "available": True,
        "edge_health": edge_health,
        "last_health_check": cold_start_engine.last_health_check,
        "health_check_interval": cold_start_engine.health_check_interval,
        "total_edges": len(edge_sessions),
        "healthy_edges": sum(1 for healthy in edge_health.values() if healthy)
    }

@app.post("/cold_start/test_decision")
async def test_cold_start_decision(sql_query: str, system_metrics: dict):
    
    try:
        decision = cold_start_engine.make_decision(sql_query, system_metrics)
        return {
            "decision": decision,
            "timestamp": time.time()
        }
    except Exception as e:
        logger.error(f"Cold start decision test failed: {e}")
        raise HTTPException(status_code=500, detail=f"Cold start decision test failed: {e}")

@app.post("/metrics/edge")
async def receive_edge_metrics(metrics: dict):
    logger.info(f"Received metrics from edge: {metrics}")
    try:
        node_id = str(metrics.get("node_id") or "").strip() or "unknown"
        now_ts = time.time()
        normalized = {
            "cpu_utilization": float(metrics.get("cpu_utilization", 0.0) or 0.0),
            "memory_utilization": float(metrics.get("memory_utilization", 0.0) or 0.0),
            "network_bandwidth_mbps": float(metrics.get("network_bandwidth_mbps", 0.0) or 0.0),
            "network_latency_ms": float(metrics.get("network_latency_ms", 0.0) or 0.0),
            "network_utilization": float(metrics.get("network_utilization", 0.0) or 0.0),
            "io_read_mb_s": float(metrics.get("io_read_mb_s", 0.0) or 0.0),
            "io_write_mb_s": float(metrics.get("io_write_mb_s", 0.0) or 0.0),
            "observed_at_ts": now_ts,
            "source": "edge_agent_push",
            "unit_map": {
                "cpu_utilization": "%",
                "memory_utilization": "%",
                "network_bandwidth_mbps": "Mbps",
                "network_latency_ms": "ms",
                "network_utilization": "ratio",
                "io_read_mb_s": "MB/s",
                "io_write_mb_s": "MB/s",
            },
            "valid": True,
        }

        try:
            mem_avail = metrics.get("memory_available_mb")
            if mem_avail is None:
                total_mb = metrics.get("memory_total_mb")
                util = metrics.get("memory_utilization")
                if total_mb is not None and util is not None:
                    mem_avail = float(total_mb) * max(0.0, (100.0 - float(util))) / 100.0
            normalized["memory_available_mb"] = float(mem_avail or 0.0)
        except Exception:
            normalized["memory_available_mb"] = 0.0
        EDGE_RUNTIME_METRICS[node_id] = normalized
        return {"status": "ok"}
    except Exception as e:
        logger.warning(f"receive_edge_metrics normalize failed: {e}")
        return {"status": "error", "error": str(e)}

    try:
        node_id = str(metrics.get("node_id") or "").strip() or None
        if node_id:
            now_ts = time.time()
            normalized = {
                "cpu_utilization": float(metrics.get("cpu_utilization", 0.0) or 0.0),
                "memory_utilization": float(metrics.get("memory_utilization", 0.0) or 0.0),
                "network_bandwidth_mbps": float(metrics.get("network_bandwidth_mbps", 0.0) or 0.0),
                "network_latency_ms": float(metrics.get("network_latency_ms", 0.0) or 0.0),
                "network_utilization": float(metrics.get("network_utilization", 0.0) or 0.0),
                "io_read_mb_s": float(metrics.get("io_read_mb_s", 0.0) or 0.0),
                "io_write_mb_s": float(metrics.get("io_write_mb_s", 0.0) or 0.0),
                "observed_at_ts": float(metrics.get("timestamp", now_ts) or now_ts),
                "source": "edge_agent_push",
                "unit_map": {
                    "cpu_utilization": "%",
                    "memory_utilization": "%",
                    "network_bandwidth_mbps": "Mbps",
                    "network_latency_ms": "ms",
                    "network_utilization": "ratio",
                    "io_read_mb_s": "MB/s",
                    "io_write_mb_s": "MB/s",
                },
                "valid": True
            }
            EDGE_RUNTIME_METRICS[node_id] = normalized
    except Exception as e:
        logger.warning(f"normalize edge push metrics failed: {e}")
    return {"status": "Metrics received successfully"}


def _edge_is_suitable(edge_id: str) -> tuple:
    
    try:
        now_ts = time.time()

        try:
            next_ts = float(_EDGE_NEXT_RETRY_TS.get(edge_id, 0.0) or 0.0)
            if now_ts < next_ts:
                return (False, f"backoff_until_{next_ts:.0f}")
        except Exception:
            pass
        m = EDGE_RUNTIME_METRICS.get(edge_id) or {}
        if not m or not bool(m.get("valid", False)):
            return (False, "no_valid_metrics")
        cpu = float(m.get("cpu_utilization", 0.0) or 0.0)
        mem = float(m.get("memory_utilization", 0.0) or 0.0)
        mem_avail = float(m.get("memory_available_mb", 0.0) or 0.0)
        net_lat = float(m.get("network_latency_ms", 0.0) or 0.0)

        try:
            max_cpu = float(os.getenv("EDGE_MAX_CPU_PCT_FOR_QUERY", "85"))
        except Exception:
            max_cpu = 85.0
        try:
            max_mem = float(os.getenv("EDGE_MAX_MEM_PCT_FOR_QUERY", "85"))
        except Exception:
            max_mem = 85.0
        try:
            min_mem_mb = float(os.getenv("EDGE_MIN_MEMORY_AVAILABLE_MB", "128"))
        except Exception:
            min_mem_mb = 128.0
        try:
            max_net_lat_ms = float(os.getenv("EDGE_MAX_NET_LAT_MS", "500"))
        except Exception:
            max_net_lat_ms = 500.0
        if cpu > max_cpu:
            return (False, f"cpu_{cpu}_gt_{max_cpu}")
        if mem > max_mem:
            return (False, f"mem_{mem}_gt_{max_mem}")
        if mem_avail < min_mem_mb:
            return (False, f"mem_avail_{mem_avail}_lt_{min_mem_mb}")
        if net_lat > max_net_lat_ms:
            return (False, f"net_lat_{net_lat}_gt_{max_net_lat_ms}")
        return (True, "ok")
    except Exception as e:
        return (False, f"error:{e}")


async def _try_cooperative_handover(query_id: str, sql: str, from_edges: list) -> bool:
    
    try:
        coop_url = os.getenv("COOP_SERVICE_URL", "").strip()
        if not coop_url:
            return False
        payload = {
            "query_id": query_id,
            "sql_query": sql,
            "from_edges": list(set(from_edges or [])),
            "target": "cloud",
        }
        client = _httpx_client
        if client is None:
            _tmp_client = httpx.AsyncClient(timeout=2.0)
            try:
                resp = await _tmp_client.post(f"{coop_url}/handover", json=payload, timeout=2.0)
                return 200 <= resp.status_code < 300
            finally:
                try:
                    await _tmp_client.aclose()
                except Exception:
                    pass
        else:
            resp = await client.post(f"{coop_url}/handover", json=payload, timeout=2.0)
            return 200 <= resp.status_code < 300
    except Exception:
        return False


async def execute_query_task(
    query_id: str,
    sql_query: str,
    execution_param: Union[str, DetailedQueryPlan],
    original_context: Dict
):
    
    final_location = "unknown"
    final_status = "error"
    final_error_message = None
    final_execution_time = 0.0
    final_results = []
    final_detailed_query_plan = None

    try:
        if isinstance(execution_param, DetailedQueryPlan):
            logger.info(f"Executing query {query_id} with detailed plan: {execution_param.overall_strategy}")
            final_detailed_query_plan = execution_param

            _handover_done = False
            try:
                _edges_in_plan = []
                for _s in execution_param.steps:
                    try:
                        if isinstance(_s.location, str) and _s.location.startswith("edge"):
                            _edges_in_plan.append(_s.location)
                    except Exception:
                        pass
                _unsuitable_edges = []
                for _e in set(_edges_in_plan):
                    ok_edge, _why = _edge_is_suitable(_e)
                    if not ok_edge:
                        _unsuitable_edges.append(_e)
                if _unsuitable_edges:
                    logger.info(f"Edges {_unsuitable_edges} unsuitable; attempting cooperative handover for {query_id}")
                    try:
                        await _try_cooperative_handover(query_id, sql_query, _unsuitable_edges)
                    except Exception as _e:
                        logger.warning(f"Cooperative handover non-fatal error: {_e}")
                    query_result = await execute_iotdb_query(sql_query, "cloud")
                    final_location = "cloud"
                    final_status = query_result.get("status")
                    final_results = query_result.get("results", [])
                    final_execution_time = float(query_result.get("execution_time") or 0.0)
                    final_error_message = query_result.get("error_message")
                    final_detailed_query_plan = None
                    _handover_done = True
            except Exception as _e:
                logger.warning(f"Suitability pre-check skipped due to error: {_e}")

            for step in (execution_param.steps if not _handover_done else []):
                logger.info(f"Executing step: {step.operation} on {step.location} with sub_query: {step.sub_query or sql_query}")
                current_sql = step.sub_query or sql_query


                if step.location == "cloud":
                    step_result = await execute_iotdb_query(current_sql, "cloud")
                elif step.location.startswith("edge"):

                    _ok_edge, _ = _edge_is_suitable(step.location)
                    if not _ok_edge:
                        try:
                            await _try_cooperative_handover(query_id, current_sql, [step.location])
                        except Exception:
                            pass
                        step_result = await execute_iotdb_query(current_sql, "cloud")
                        final_location = "cloud"
                    else:

                        if step.operation == "execute_full_query":
                            step_result = await execute_iotdb_query(current_sql, step.location)
                        elif step.operation == "partial_aggregate":

                            step_result = await execute_iotdb_query(current_sql, step.location)
                        else:
                            logger.warning(f"Unsupported operation {step.operation} for edge location in detailed plan. Falling back to cloud.")
                            step_result = await execute_iotdb_query(current_sql, "cloud")
                else:          
                    logger.warning(f"Unknown location {step.location} in detailed plan. Falling back to cloud.")
                    step_result = await execute_iotdb_query(current_sql, "cloud")


                if step_result["status"] == "error":
                    raise Exception(f"Step {step.operation} failed: {step_result['error_message']}")


                final_execution_time += step_result["execution_time"]
                if step_result["results"]:
                    final_results.extend(step_result["results"])

            final_location = execution_param.overall_strategy                     
            final_status = "success"

        else:                                            
            location = execution_param                              
            logger.info(f"Executing query {query_id} on {location}: {sql_query}")

            if location in ("edge", "hybrid"):
                if orchestrator_service.has_aggregation(sql_query):
                    logger.info("Aggregation detected; trying distributed aggregate pushdown")

                    devices, _ = orchestrator_service.extract_devices_and_measurements(sql_query)
                    edges = list(orchestrator_service.infer_involved_edges(devices))

                    try:
                        _unsuitable = [e for e in edges if not _edge_is_suitable(e)[0]]
                    except Exception:
                        _unsuitable = []
                    if not edges:
                        logger.info("No available edges inferred; fallback to cloud")
                        query_result = await execute_iotdb_query(sql_query, "cloud")
                        final_location = "cloud"
                    elif _unsuitable:
                        logger.info(f"Edges {_unsuitable} unsuitable; attempting cooperative handover for {query_id}")
                        try:
                            await _try_cooperative_handover(query_id, sql_query, _unsuitable)
                        except Exception as _e:
                            logger.warning(f"Cooperative handover non-fatal error: {_e}")
                        query_result = await execute_iotdb_query(sql_query, "cloud")
                        final_location = "cloud"
                    else:
                        query_result = await execute_distributed_aggregate(sql_query, edges, include_cloud=(location == "hybrid"))

                        if query_result.get("status") != "success":
                            logger.info("Distributed aggregate failed; fallback to cloud execution")
                            query_result = await execute_iotdb_query(sql_query, "cloud")
                            final_location = "cloud"
                        else:
                            final_location = location
                else:
                    devices, _ = orchestrator_service.extract_devices_and_measurements(sql_query)
                    edges = list(orchestrator_service.infer_involved_edges(devices))
                    try:
                        _unsuitable = [e for e in edges if not _edge_is_suitable(e)[0]]
                    except Exception:
                        _unsuitable = []
                    if not edges:
                        logger.info("No available edges inferred; fallback to cloud")
                        query_result = await execute_iotdb_query(sql_query, "cloud")
                        final_location = "cloud"
                    elif _unsuitable:
                        logger.info(f"Edges {_unsuitable} unsuitable; attempting cooperative handover for {query_id}")
                        try:
                            await _try_cooperative_handover(query_id, sql_query, _unsuitable)
                        except Exception as _e:
                            logger.warning(f"Cooperative handover non-fatal error: {_e}")
                        query_result = await execute_iotdb_query(sql_query, "cloud")
                        final_location = "cloud"
                    else:
                        query_result = await execute_distributed_query(sql_query, edges, include_cloud=(location == "hybrid"))
                        final_location = location
            else:

                query_result = await execute_iotdb_query(sql_query, location)
                final_location = location

            final_execution_time = query_result["execution_time"]
            final_results = query_result["results"]
            final_status = query_result["status"]
            final_error_message = query_result["error_message"]


        query_response = QueryResult(
            query_id=query_id,
            sql_query=sql_query,
            execution_location=final_location,
            execution_time=final_execution_time,
            result_count=len(final_results),
            results=final_results[:20] if final_results else [],
            status=final_status,
            error_message=final_error_message,
            detailed_query_plan=final_detailed_query_plan
        )


        try:

            ml_recommended = original_context.get("ml_recommended", "")
            system_metrics = original_context.get("system_metrics", {})
            predictions = original_context.get("predictions", {})
            feature_names_ctx = original_context.get("feature_names") or []


            executed_plan_name = final_detailed_query_plan.overall_strategy if final_detailed_query_plan else final_location
            all_plan_features = original_context.get("plan_feature_vectors", {})
            executed_feature_vector = all_plan_features.get(executed_plan_name)




            uses_cloud = False
            try:
                if isinstance(final_detailed_query_plan, DetailedQueryPlan):
                    uses_cloud = any(s.location == 'cloud' for s in final_detailed_query_plan.steps) or (final_detailed_query_plan.overall_strategy in ('cloud', 'hybrid'))
                else:
                    uses_cloud = (final_location in ('cloud', 'hybrid'))
            except Exception:
                uses_cloud = (final_location in ('cloud', 'hybrid'))

            try:
                CLOUD_API_COST_PER_QUERY = float(os.getenv('CLOUD_API_COST_PER_QUERY', '0'))
            except Exception:
                CLOUD_API_COST_PER_QUERY = 0.02
            api_cost = CLOUD_API_COST_PER_QUERY if uses_cloud else 0.0



            try:
                NET_COST_PER_MB = float(os.getenv('NET_COST_PER_MB', '0'))
            except Exception:
                NET_COST_PER_MB = 0.001

            approx_bytes = _approx_result_bytes(final_results)
            approx_mb = approx_bytes / (1024.0 * 1024.0)
            duration_s = float(max(0.0, final_execution_time))

            bw_mbps = float(FEEDBACK_CONTEXT.get(query_id, {}).get('system_metrics', {}).get('network_bandwidth_mbps', 0.0) or 0.0)
            net_util = float(FEEDBACK_CONTEXT.get(query_id, {}).get('system_metrics', {}).get('network_utilization', 1.0) or 1.0)
            fallback_mb = (bw_mbps * net_util * duration_s) / 8.0
            transferred_mb = approx_mb if approx_mb > 0 else fallback_mb
            network_cost = max(0.0, transferred_mb * NET_COST_PER_MB)
            transfer_info = {
                "approx_result_bytes": int(max(0, approx_bytes)),
                "approx_transferred_mb": float(max(0.0, approx_mb)),
                "fallback_transferred_mb": float(max(0.0, fallback_mb)),
                "transferred_mb_used": float(max(0.0, transferred_mb)),
                "net_cost_per_mb": float(NET_COST_PER_MB),
            }

            persist_feedback(
                sql=sql_query,
                location=final_location,
                latency=final_execution_time,
                rows=len(final_results),
                status=final_status,
                ml_recommended=ml_recommended,
                plan=final_detailed_query_plan,
                feature_vector=_align_feature_vector(executed_feature_vector or [], original_context.get("feature_names") or []),
                system_metrics=system_metrics,
                explore=bool(original_context.get("explored")),
                cost=api_cost,
                energy=network_cost,
                feature_names=original_context.get("feature_names"),
                predictions=predictions,
            )



            static_features, plan_features, env_features = {}, {}, system_metrics
            if executed_feature_vector and original_context.get("feature_names"):




                static_features = original_context.get("features_static", {})


                plan_tree_depth_from_plan = len(final_detailed_query_plan.steps) if final_detailed_query_plan else 1
                fraction_steps_cloud_from_plan = sum(1 for s in (final_detailed_query_plan.steps if final_detailed_query_plan else []) if s.location == 'cloud') / max(1, plan_tree_depth_from_plan)

                aligned_vec = _align_feature_vector(executed_feature_vector, feature_names_ctx)

                try:
                    scanned_points_real = await get_real_scanned_points(sql_query, final_location)
                except Exception:
                    scanned_points_real = None
                plan_features = {
                    "vector": aligned_vec,
                    "plan_tree_depth": plan_tree_depth_from_plan,
                    "fraction_steps_cloud": fraction_steps_cloud_from_plan,

                    "estimated_points_scanned": int(scanned_points_real if (scanned_points_real is not None) else int(system_metrics.get("estimated_points_scanned", 0) or 0))
                }


            try:
                if isinstance(env_features, dict):
                    env_features = dict(env_features)
                else:
                    env_features = {}
            except Exception:
                env_features = {}
            env_features["execution_location"] = final_location
            env_features["edge_id"] = final_location if str(final_location).startswith("edge") else "cloud"
            env_features["domain_is_edge"] = 1 if str(final_location).startswith("edge") else 0


            def _merge_edge_metrics_with_ttl(src: Dict[str, Dict[str, Any]], ttl_s: float) -> Dict[str, Any]:
                out: Dict[str, Any] = {}
                now_ts = time.time()
                for edge_name, metrics in (src or {}).items():
                    try:
                        ts_obs = float(metrics.get("observed_at_ts", 0.0) or 0.0)
                        if ts_obs <= 0 or (now_ts - ts_obs) > max(1.0, ttl_s):

                            continue
                        out[edge_name] = metrics
                    except Exception:
                        continue
                return out

            try:
                env_features["edges_metrics"] = _merge_edge_metrics_with_ttl(EDGE_RUNTIME_METRICS, EDGE_METRICS_TTL_S)
            except Exception:
                env_features["edges_metrics"] = {}


            try:
                has_edges = 1 if env_features.get("edges_metrics") else 0

                env_features["has_edges_metrics"] = has_edges
                env_features["use_for_training"] = has_edges
            except Exception:
                env_features["has_edges_metrics"] = 0
                env_features["use_for_training"] = 0

            try:
                if executed_feature_vector:
                    env_features["feature_validation"] = {
                        "feature_names_len": int(len(feature_names_ctx)),
                        "vector_len": int(len(plan_features.get("vector", []))),
                        "aligned": True
                    }
                else:
                    env_features["feature_validation"] = {
                        "feature_names_len": int(len(feature_names_ctx)),
                        "vector_len": 0,
                        "aligned": False
                    }
            except Exception:
                pass


            try:
                env_features["transfer_estimation"] = transfer_info
            except Exception:
                pass



            @lru_cache(maxsize=1)
            def get_container_specs():
                def _net_mode_to_int(mode: str) -> int:
                    m = (mode or "").strip().lower()
                    return 1 if m == 'host' else 0 if m == 'bridge' else 2

                cpu_limit = float(os.getenv('CONTAINER_CPU_LIMIT', '1.0'))
                mem_limit = float(os.getenv('CONTAINER_MEMORY_LIMIT_MB', '2048.0'))
                net_mode = _net_mode_to_int(os.getenv('CONTAINER_NETWORK_MODE', 'bridge'))
                return cpu_limit, mem_limit, net_mode

            container_cpu, container_mem, container_net = get_container_specs()

            persist_performance_log(
                plan_type=executed_plan_name,
                query_type="aggregate" if orchestrator_service.has_aggregation(sql_query) else "select",
                user_id="default",
                actual_latency_s=final_execution_time,
                 actual_cost=api_cost,
                 actual_energy=network_cost,
                plan_tree_depth=plan_features.get("plan_tree_depth", 1),
                fraction_steps_cloud=plan_features.get("fraction_steps_cloud", 0.0),
                estimated_points_scanned=plan_features.get("estimated_points_scanned", 0),
                avg_cpu_utilization=float(system_metrics.get("cpu_utilization", 0.0)),

                min_memory_available_mb=float(system_metrics.get("memory_available_mb", 0.0) or 0.0),
                network_latency_ms=float(system_metrics.get("network_latency_ms", 0.0)),
                static_features=static_features,
                plan_features=plan_features,
                env_features={**(env_features or {}),
                              "history_features_json": original_context.get("history_features_json", {}),
                              "is_simulated": int(bool(original_context.get("is_simulated", False)))},
                container_cpu_limit=container_cpu,
                container_memory_limit_mb=container_mem,
                container_network_mode=container_net,
            )
        except Exception as e:
            logger.error(f"Error during logging for query {query_id}: {e}")


        FEEDBACK_CONTEXT.pop(query_id, None)


        if producer:
            await producer.send_and_wait(
                KAFKA_RESULT_TOPIC,
                json.dumps(query_response.model_dump()).encode('utf-8')
            )

        logger.info(f"Query {query_id} completed with status {final_status} on {final_location}")



        return query_response.model_dump()

    except Exception as e:
        logger.error(f"Error executing query {query_id}: {e}")
        query_response = QueryResult(
            query_id=query_id,
            sql_query=sql_query,
            execution_location=final_location,
            execution_time=0.0,
            result_count=0,
            results=[],
            status="error",
            error_message=str(e),
            detailed_query_plan=final_detailed_query_plan
        )
        if producer:
            await producer.send_and_wait(
                KAFKA_RESULT_TOPIC,
                json.dumps(query_response.model_dump()).encode('utf-8')
            )

        return query_response.model_dump()

@app.post("/extract_features")
async def extract_features_endpoint(sql_query: str, system_metrics: dict):
    features = await feature_engineer.extract_features(sql_query, system_metrics)
    return {"features": features}

@app.get("/query_stats")
async def get_query_stats():
    
    return query_stats

@app.post("/execute_query")
async def execute_query_endpoint(sql_query: str, location: str = "cloud"):
    
    query_result = await execute_iotdb_query(sql_query, location)
    return {
        "location": location,
        "execution_time": query_result["execution_time"],
        "result_count": len(query_result["results"]),
        "results": query_result["results"][:20] if query_result["results"] else [],
        "status": query_result["status"],
        "error_message": query_result["error_message"]
    }

class ColdStartFallbackEngine:
    

    def __init__(self):
        self.edge_health_cache = {}              
        self.last_health_check = 0
        self.health_check_interval = 30               

    def get_edge_health_status(self) -> Dict[str, bool]:
        
        current_time = time.time()
        if current_time - self.last_health_check > self.health_check_interval:
            self._update_edge_health()
            self.last_health_check = current_time
        return self.edge_health_cache

    def _update_edge_health(self):
        
        for node_id, session in edge_sessions.items():
            try:

                if session and hasattr(session, 'is_open') and session.is_open():
                    self.edge_health_cache[node_id] = True

                    try:
                        try:
                            test_result = session.execute_query_statement("SHOW STORAGE GROUP")
                        except Exception:
                            test_result = session.execute_query_statement("SHOW STORAGE GROUPS")
                        if hasattr(test_result, 'close_operation_handle'):
                            test_result.close_operation_handle()
                        elif hasattr(test_result, 'close'):
                            test_result.close()
                    except Exception as ping_err:
                        logger.warning(f"Edge {node_id} ping failed but session is open; keep healthy. err={ping_err}")
                else:
                    self.edge_health_cache[node_id] = False
            except Exception as e:
                logger.warning(f"Edge {node_id} health evaluation failed: {e}")
                self.edge_health_cache[node_id] = False

    def analyze_query_complexity(self, sql_query: str) -> Dict[str, Any]:
        
        try:
            parsed = parse_one(sql_query)


            devices = []
            measurements = []
            for table in parsed.find_all(exp.Table):
                devices.append(str(table))

            for select_exp in parsed.find_all(exp.Select):
                for expression in select_exp.expressions:
                    if isinstance(expression, exp.Column):
                        measurements.append(expression.name)
                    elif isinstance(expression, exp.Star):
                        measurements = []                  


            has_aggregation = any(isinstance(expr, exp.AggFunc) for expr in parsed.find_all(exp.Func))
            has_group_by = parsed.find(exp.Group) is not None
            has_join = parsed.find(exp.Join) is not None
            has_limit = parsed.find(exp.Limit) is not None


            has_time_filter = False
            time_range_hours = 24.0          
            for where in parsed.find_all(exp.Where):
                for condition in where.find_all(exp.Binary):
                    if "time" in str(condition.left).lower():
                        has_time_filter = True

                        time_range_hours = self._extract_time_range(str(condition))
                        break


            estimated_data_points = self._estimate_data_points(
                len(devices), len(measurements) if measurements else 5, time_range_hours
            )

            return {
                "devices": devices,
                "measurements": measurements,
                "has_aggregation": has_aggregation,
                "has_group_by": has_group_by,
                "has_join": has_join,
                "has_limit": has_limit,
                "has_time_filter": has_time_filter,
                "time_range_hours": time_range_hours,
                "estimated_data_points": estimated_data_points,
                "complexity_score": self._calculate_complexity_score(
                    has_aggregation, has_group_by, has_join, len(devices), estimated_data_points
                )
            }
        except Exception as e:
            logger.warning(f"Query analysis failed: {e}")
            return {
                "devices": [],
                "measurements": [],
                "has_aggregation": False,
                "has_group_by": False,
                "has_join": False,
                "has_limit": False,
                "has_time_filter": False,
                "time_range_hours": 24.0,
                "estimated_data_points": 1000,
                "complexity_score": 0.5
            }

    def _extract_time_range(self, condition_str: str) -> float:
        
        import re

        match = re.search(r"now\(\)\s*-\s*(\d+)([dhms])", condition_str.lower())
        if match:
            value, unit = int(match.group(1)), match.group(2)
            if unit == 'd': return value * 24.0
            if unit == 'h': return float(value)
            if unit == 'm': return value / 60.0
            if unit == 's': return value / 3600.0
        return 24.0

    def _estimate_data_points(self, num_devices: int, num_measurements: int, time_range_hours: float) -> int:
        

        points_per_hour_per_sensor = 3600
        return int(num_devices * num_measurements * time_range_hours * points_per_hour_per_sensor)

    def _calculate_complexity_score(self, has_aggregation: bool, has_group_by: bool,
                                  has_join: bool, num_devices: int, estimated_points: int) -> float:
        
        score = 0.0
        if has_aggregation: score += 0.3
        if has_group_by: score += 0.2
        if has_join: score += 0.2
        if num_devices > 3: score += 0.1
        if estimated_points > 100000: score += 0.2
        return min(1.0, score)

    def get_system_load_metrics(self, system_metrics: Dict[str, Any]) -> Dict[str, float]:
        
        out = {
            "cloud_cpu": system_metrics.get("cpu_utilization", 50.0),
            "cloud_memory": system_metrics.get("memory_utilization", 50.0),
            "network_latency": system_metrics.get("network_latency_ms", 50.0),
        }

        for edge_name in EDGE_NODES.keys():
            out[f"{edge_name}_cpu_utilization"] = system_metrics.get(f"{edge_name}_cpu_utilization", 50.0)
            out[f"{edge_name}_memory_utilization"] = system_metrics.get(f"{edge_name}_memory_utilization", 50.0)
        return out

    def select_best_edge_node(self, system_metrics: Dict[str, Any]) -> Optional[str]:
        
        edge_health = self.get_edge_health_status()
        available_edges = [node for node, healthy in edge_health.items() if healthy]

        if not available_edges:
            return None


        best_edge = None
        best_score = float('inf')

        for edge in available_edges:
            cpu_util = system_metrics.get(f"{edge}_cpu_utilization", 50.0)
            memory_util = system_metrics.get(f"{edge}_memory_utilization", 50.0)

            score = cpu_util * 0.7 + memory_util * 0.3

            if score < best_score:
                best_score = score
                best_edge = edge

        return best_edge

    def make_decision(self, sql_query: str, system_metrics: Dict[str, Any]) -> Dict[str, Any]:
        
        logger.info("使用冷启动备用决策逻辑")


        query_analysis = self.analyze_query_complexity(sql_query)
        load_metrics = self.get_system_load_metrics(system_metrics)


        decision = {
            "location": "cloud",
            "reason": "默认云端执行",
            "confidence": 0.5,
            "query_analysis": query_analysis,
            "load_metrics": load_metrics
        }


        try:
            prefer_edge = os.getenv('EDGE_BIAS', '0').lower() in ('1', 'true', 'yes')
        except Exception:
            prefer_edge = False
        if prefer_edge:
            best_edge = self.select_best_edge_node(system_metrics)
            if best_edge:
                decision.update({
                    "location": best_edge,
                    "reason": "ML不可用且EDGE_BIAS启用，默认边缘执行",
                    "confidence": 0.6
                })


        if query_analysis["complexity_score"] > 0.7:
            decision.update({
                "location": "cloud",
                "reason": "复杂查询（聚合/分组/多表）优先云端执行",
                "confidence": 0.8
            })


        elif query_analysis["complexity_score"] < 0.3:
            best_edge = self.select_best_edge_node(system_metrics)
            if best_edge and load_metrics.get(f"{best_edge}_cpu_utilization", 50.0) < 70:
                decision.update({
                    "location": best_edge,
                    "reason": f"简单查询且{best_edge}负载较低，优先边缘执行",
                    "confidence": 0.7
                })


        if load_metrics["cloud_cpu"] > 90 or load_metrics["cloud_memory"] > 90:
            decision.update({
                "location": "cloud",
                "reason": "云端负载过高，强制云端执行以确保稳定性",
                "confidence": 0.9
            })


        elif load_metrics["network_latency"] > 200:
            best_edge = self.select_best_edge_node(system_metrics)
            if best_edge:
                decision.update({
                    "location": best_edge,
                    "reason": f"网络延迟过高({load_metrics['network_latency']}ms)，优先边缘执行",
                    "confidence": 0.8
                })


        elif query_analysis["estimated_data_points"] > 500000 and query_analysis["has_aggregation"]:
            decision.update({
                "location": "hybrid",
                "reason": "大数据量聚合查询，使用混合执行策略",
                "confidence": 0.6
            })

        logger.info(f"冷启动决策: {decision['location']} - {decision['reason']} (置信度: {decision['confidence']})")
        return decision


cold_start_engine = ColdStartFallbackEngine()

def determine_execution_location(sql_query: str, prediction: float, system_metrics: Dict) -> str:
    return "cloud"

@app.post("/schedule_query")
async def schedule_query(request: QueryRequest):
    try:
        start_time = time.time()
        query_id = f"query_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"

        try:
            import re
            q = request.sql_query.strip()
            simple_agg = bool(re.match(r"^\s*select\s+(count\(|avg\(|sum\(|min\(|max\()", q, flags=re.IGNORECASE))
            has_join_or_group = bool(re.search(r"\b(join|group\s+by|order\s+by)\b", q, flags=re.IGNORECASE))
            has_root_from = bool(re.search(r"\bfrom\b\s*root[\w\.*]*", q, flags=re.IGNORECASE))
            if simple_agg and has_root_from and not has_join_or_group:
                ctx_for_task = {
                    "ml_recommended": "pre_fastpath_cloud",
                    "plan_feature_vectors": {},
                    "features_static": [],
                    "system_metrics": request.system_metrics,
                    "explored": False,
                    "feature_names": [],
                    "predictions": {},
                }
                res = await execute_query_task(query_id, request.sql_query, "cloud", ctx_for_task)
                try:
                    loc_f = str(res.get("execution_location") or "")
                    lat_f = float(res.get("execution_time") or 0.0)
                    ok_f = str(res.get("status") or "") == "success"
                    _record_latency_sample(loc_f, lat_f, ok_f)
                except Exception:
                    pass
                return res
        except Exception:
            pass


        global _STARTUP_WARMUP_REMAINING
        if _STARTUP_WARMUP_REMAINING and _STARTUP_WARMUP_REMAINING > 0:
            _STARTUP_WARMUP_REMAINING -= 1
            ctx_for_task = {
                "ml_recommended": "startup_warmup_cloud",
                "plan_feature_vectors": {},
                "features_static": [],
                "system_metrics": request.system_metrics,
                "explored": False,
                "feature_names": [],
                "predictions": {},
            }
            res = await execute_query_task(query_id, request.sql_query, "cloud", ctx_for_task)
            try:
                loc_w = str(res.get("execution_location") or "")
                lat_w = float(res.get("execution_time") or 0.0)
                ok_w = str(res.get("status") or "") == "success"
                _record_latency_sample(loc_w, lat_w, ok_w)
            except Exception:
                pass
            return res



        try:
            bypass_ml = os.getenv('BYPASS_ML_WHEN_FORCED', '1').lower() in ('1','true','yes')
        except Exception:
            bypass_ml = True
        if request.force_plan and bypass_ml:

            if request.force_plan == 'edge':
                try:
                    devices_for_force, _m = orchestrator_service.extract_devices_and_measurements(request.sql_query)
                    involved_for_force = list(orchestrator_service.infer_involved_edges(devices_for_force))
                except Exception:
                    involved_for_force = []
                healthy_edges_force = []
                for en, sess in edge_sessions.items():
                    try:
                        if sess and hasattr(sess, 'is_open') and sess.is_open():
                            healthy_edges_force.append(en)
                    except Exception:
                        continue
                cand_edges = [e for e in involved_for_force if e in healthy_edges_force] or healthy_edges_force
                best_edge_force = None
                best_edge_score_force = float('inf')
                for e in cand_edges:
                    p50e, p95e = _p50_p95_for(e)
                    exp_e = (SCHEDULER_OVERHEAD_MS/1000.0) + TAIL_WEIGHT_P50*max(0.0, p50e) + TAIL_WEIGHT_P95*max(0.0, p95e)
                    if exp_e < best_edge_score_force:
                        best_edge_score_force = exp_e
                        best_edge_force = e
                exec_param = best_edge_force or 'cloud'
            else:
                exec_param = request.force_plan
            ctx_for_task = {
                "ml_recommended": f"forced_{request.force_plan}",
                "plan_feature_vectors": {},
                "features_static": [],
                "system_metrics": request.system_metrics,
                "explored": False,
                "feature_names": [],
                "predictions": {},
            }

            try:
                result_dict = await execute_query_task(query_id, request.sql_query, exec_param, ctx_for_task)

                try:
                    loc_f = str(result_dict.get("execution_location") or "")
                    lat_f = float(result_dict.get("execution_time") or 0.0)
                    ok_f = str(result_dict.get("status") or "") == "success"
                    _record_latency_sample(loc_f, lat_f, ok_f)
                except Exception:
                    pass
            except Exception as e:
                logger.error(f"execute_query_task failed (forced): {e}")
                raise
            return result_dict


        try:
            cache_key_sql = _mk_cache_key_sql_only(request.sql_query)
            cached_decision = _decision_cache_get(cache_key_sql)
        except Exception:
            cached_decision = None
        if cached_decision:
            try:

                healthy = False
                if cached_decision == 'cloud':
                    healthy = True
                elif cached_decision.startswith('edge'):
                    sess = edge_sessions.get(cached_decision)
                    healthy = bool(sess and hasattr(sess, 'is_open') and sess.is_open())
                if healthy:

                    cloud_p50, _ = _p50_p95_for('cloud')
                    p50_c, p95_c = _p50_p95_for(cached_decision)
                    expected_cached = (SCHEDULER_OVERHEAD_MS/1000.0) + TAIL_WEIGHT_P50*max(0.0, p50_c) + TAIL_WEIGHT_P95*max(0.0, p95_c)
                    if (cloud_p50 > 0 and expected_cached <= (cloud_p50 + SLO_MARGIN_MS/1000.0)) or cached_decision == 'cloud':
                        ctx_for_task = {
                            "ml_recommended": f"cache_{cached_decision}",
                            "plan_feature_vectors": {},
                            "features_static": [],
                            "system_metrics": request.system_metrics,
                            "explored": False,
                            "feature_names": [],
                            "predictions": {},
                        }
                        res = await execute_query_task(query_id, request.sql_query, cached_decision, ctx_for_task)
                        return res
            except Exception:
                pass


        static_features = []
        plan_feature_vectors: Dict[str, List[float]] = {}
        feature_names: List[str] = []


        devices, measurements = orchestrator_service.extract_devices_and_measurements(request.sql_query)
        if not devices:
            raise HTTPException(status_code=400, detail="Could not extract any device from SQL query")
        involved_edges = list(orchestrator_service.infer_involved_edges(devices))
        num_devices = len(devices)
        num_sensors = len(measurements) if measurements else 0
        num_edges = len(involved_edges)


        try:
            try:
                static_features = feature_engineer.extract_static_query_features(request.sql_query, devices, measurements)
            except TypeError:
                static_features = feature_engineer.extract_static_query_features(request.sql_query)
        except Exception as e:
            logger.error(f"Static feature extraction failed: {e}")
            static_features = []
        try:
            feature_names = feature_engineer.get_feature_names() if hasattr(feature_engineer, 'get_feature_names') else []
        except Exception:
            feature_names = []
        feature_time = time.time() - start_time


        if FAST_PATH_SIMPLE_AGG:
            try:
                parsed = parse_one(request.sql_query)

                agg_funcs = [f for f in parsed.find_all(exp.AggFunc)]
                has_complex = any(parsed.find_all(exp.Join)) or any(parsed.find_all(exp.Subquery)) or any(parsed.find_all(exp.Order))
                from_tables = list(parsed.find_all(exp.Table))
                if len(agg_funcs) == 1 and not has_complex and len(from_tables) <= 2:

                    rule_location = "cloud"
                    if involved_edges:

                        margin = float(os.getenv('EDGE_BIAS_MARGIN', '0.10'))
                        cloud_avg = float(query_stats.get('cloud', {"avg_time": 0}).get('avg_time') or 0)
                        edge_avgs = [float(query_stats.get(e, {"avg_time": 0}).get('avg_time') or 0) for e in involved_edges]
                        edge_avgs = [a for a in edge_avgs if a > 0]
                        best_edge_avg = min(edge_avgs) if edge_avgs else 0
                        if not (cloud_avg > 0 and best_edge_avg > 0 and cloud_avg <= best_edge_avg * (1.0 - margin)):

                            rule_location = "cloud"

                    ctx_for_task = {
                        "ml_recommended": f"fastpath_{rule_location}",
                        "plan_feature_vectors": {},
                        "features_static": [],
                        "system_metrics": request.system_metrics,
                        "explored": False,
                        "feature_names": [],
                        "predictions": {},
                    }
                    res = await execute_query_task(query_id, request.sql_query, rule_location, ctx_for_task)
                    return res
            except Exception:
                pass


        def _env_bool(k: str, default: str = '1') -> bool:
            try:
                return os.getenv(k, default).lower() in ('1','true','yes')
            except Exception:
                return default.lower() in ('1','true','yes')
        def _env_int(k: str, default: int) -> int:
            try:
                return int(os.getenv(k, str(default)))
            except Exception:
                return default
        def _env_str(k: str, default: str) -> str:
            try:
                return os.getenv(k, default)
            except Exception:
                return default

        HYBRID_ENABLE = _env_bool('HYBRID_ENABLE', '1')
        HYBRID_MAX_EDGES = max(1, _env_int('HYBRID_MAX_EDGES', 2))
        HYBRID_TIME_SPLIT_ENABLE = _env_bool('HYBRID_TIME_SPLIT_ENABLE', '0')
        HYBRID_TIME_SPLIT_THRESH_S = _env_int('HYBRID_TIME_SPLIT_THRESH_S', 300)
        HYBRID_TOPK_METRIC = _env_str('HYBRID_TOPK_METRIC', 'mixed')                 
        HYBRID_MAX_CANDIDATES = max(1, _env_int('HYBRID_MAX_CANDIDATES', 6))


        def is_hybrid_eligible(sql_text: str, parsed_obj, edges: List[str]) -> bool:

            if not edges:
                return False
            try:

                has_complex = any(parsed_obj.find_all(exp.Join)) or any(parsed_obj.find_all(exp.Subquery)) or any(parsed_obj.find_all(exp.Order))
                if has_complex:
                    return False

                aggs = [f for f in parsed_obj.find_all(exp.AggFunc)]
                if not aggs:
                    return False

                for f in aggs:
                    name = (getattr(f, 'name', None) or str(getattr(f, 'this', '') or '')).upper()
                    if name not in ("COUNT","SUM","MIN","MAX","AVG"):
                        return False
            except Exception:
                return False

            healthy = False
            for en in edges:
                try:
                    sess = edge_sessions.get(en)
                    if sess and hasattr(sess, 'is_open') and sess.is_open():
                        healthy = True
                        break
                except Exception:
                    continue
            if not healthy:
                return False
            return True

        def _edge_score_for_topk(e: str) -> float:

            p50, p95 = _p50_p95_for(e)
            if HYBRID_TOPK_METRIC == 'p50':
                base = max(0.0, p50)
            elif HYBRID_TOPK_METRIC == 'p95':
                base = max(0.0, p95)
            else:
                base = 0.7*max(0.0, p50) + 0.3*max(0.0, p95 if p95 > 0 else p50)
            return base if base > 0 else 1e3

        def enumerate_hybrid_candidates(sel_edges: List[str]) -> List[List[Dict[str, Any]]]:
            t0 = time.time()
            cand_steps: List[List[Dict[str, Any]]] = []
            try:

                ranked = sorted(sel_edges, key=_edge_score_for_topk)[:HYBRID_MAX_EDGES]
                targets_measures = ", ".join(measurements) if measurements else "*"

                if ranked:
                    steps_1 = []
                    steps_1.append({"operation":"partial_aggregate","location": ranked[0], "sub_query": f"SELECT {targets_measures} FROM {devices[0]}"})
                    steps_1.append({"operation":"final_aggregate","location":"cloud","sub_query": None})
                    cand_steps.append(steps_1)

                if len(ranked) >= 2:
                    steps_2 = []
                    for e in ranked[:2]:
                        steps_2.append({"operation":"partial_aggregate","location": e, "sub_query": f"SELECT {targets_measures} FROM {devices[0]}"})
                    steps_2.append({"operation":"final_aggregate","location":"cloud","sub_query": None})
                    cand_steps.append(steps_2)
            except Exception:
                pass

            if len(cand_steps) > HYBRID_MAX_CANDIDATES:
                cand_steps = cand_steps[:HYBRID_MAX_CANDIDATES]

            try:
                dt = (time.time() - t0) * 1000.0
                if dt > 1.0:
                    logger.info(f"Hybrid enumeration: edges={sel_edges} -> {len(cand_steps)} candidates in {dt:.1f}ms")
            except Exception:
                pass
            return cand_steps


        candidate_plans: Dict[str, List[Dict[str, Any]]] = {}

        candidate_plans["cloud"] = [{"operation": "execute_full_query", "location": "cloud", "sub_query": request.sql_query}]

        if involved_edges:
            candidate_plans["edge"] = [
                {"operation": "execute_full_query", "location": edge, "sub_query": request.sql_query}
                for edge in involved_edges
            ]
        else:
            candidate_plans["edge"] = [{"operation": "execute_full_query", "location": "edge1", "sub_query": request.sql_query}]

        candidate_hybrid_steps: List[Dict[str, Any]] = []
        try:
            if HYBRID_ENABLE and (not DISABLE_HYBRID):
                parsed_sql = parse_one(request.sql_query)
                if is_hybrid_eligible(request.sql_query, parsed_sql, involved_edges):

                    hyb_cands = enumerate_hybrid_candidates(involved_edges or ["edge1"])
                    best_steps = None
                    best_score = float('inf')
                    for steps in hyb_cands:

                        try:
                            score = 0.0
                            for s in steps:
                                if s.get("operation") == "partial_aggregate":
                                    e = s.get("location")
                                    p50, p95 = _p50_p95_for(e)
                                    score += (SCHEDULER_OVERHEAD_MS/1000.0) + 0.7*max(0.0, p50) + 0.3*max(0.0, p95 if p95>0 else p50)

                            score += 0.01
                        except Exception:
                            score = float('inf')
                        if score < best_score:
                            best_score = score
                            best_steps = steps
                    if best_steps:
                        candidate_hybrid_steps = best_steps
        except Exception:
            candidate_hybrid_steps = []
        if candidate_hybrid_steps:
            candidate_plans["hybrid"] = candidate_hybrid_steps


        for plan_name, steps in candidate_plans.items():
            try:
                try:
                    plan_feats = feature_engineer.extract_plan_features(steps, static_features, devices)
                except TypeError:
                    plan_feats = feature_engineer.extract_plan_features(steps)
                involved_nodes_for_env = [s.get("location", "") for s in steps]
                env_feats = feature_engineer.extract_env_features(involved_nodes_for_env, request.system_metrics)
                vec = feature_engineer.compose_feature_vector(static_features, plan_feats, env_feats)

                if FEATURE_SET == "minimal":

                    try:
                        kv = {}
                        for it in (static_features or []):
                            kv[str(it.get("name"))] = float(it.get("value", 0.0) or 0.0)
                        for it in (plan_feats or []):
                            kv[str(it.get("name"))] = float(it.get("value", 0.0) or 0.0)
                        for it in (env_feats or []):
                            kv[str(it.get("name"))] = float(it.get("value", 0.0) or 0.0)
                        vec = [float(kv.get(k, 0.0)) for k in MINIMAL_FEATURE_NAMES]
                    except Exception:
                        vec = [0.0] * len(MINIMAL_FEATURE_NAMES)
                plan_feature_vectors[plan_name] = vec
            except Exception as e:
                logger.error(f"Plan/env feature extraction failed for {plan_name}: {e}")


        try:
            if PRE_ML_SLO_ENABLE:
                cloud_p50_pre, cloud_p95_pre = _p50_p95_for('cloud')
                if cloud_p50_pre > 0 and cloud_p50_pre <= (PRE_ML_FORCE_CLOUD_P50_MS/1000.0):
                    ctx_for_task = {
                        "ml_recommended": "pre_slo_cloud",
                        "plan_feature_vectors": {},
                        "features_static": [],
                        "system_metrics": request.system_metrics,
                        "explored": False,
                        "feature_names": [],
                        "predictions": {},
                    }
                    res = await execute_query_task(query_id, request.sql_query, "cloud", ctx_for_task)
                    try:
                        loc_f = str(res.get("execution_location") or "")
                        lat_f = float(res.get("execution_time") or 0.0)
                        ok_f = str(res.get("status") or "") == "success"
                        _record_latency_sample(loc_f, lat_f, ok_f)
                    except Exception:
                        pass
                    return res

                healthy_edges_pre = []
                for en, sess in edge_sessions.items():
                    try:
                        if sess and hasattr(sess, 'is_open') and sess.is_open():
                            healthy_edges_pre.append(en)
                    except Exception:
                        continue
                involved_for_pre = list(orchestrator_service.infer_involved_edges(devices)) or healthy_edges_pre
                if cloud_p50_pre > 0 and involved_for_pre:
                    best_e_score = float('inf')
                    for e in involved_for_pre:
                        p50e, p95e = _p50_p95_for(e)
                        exp_e = (SCHEDULER_OVERHEAD_MS/1000.0) + TAIL_WEIGHT_P50*max(0.0, p50e) + TAIL_WEIGHT_P95*max(0.0, p95e)
                        if exp_e < best_e_score:
                            best_e_score = exp_e
                    if best_e_score >= (cloud_p50_pre + PRE_ML_SLO_MARGIN_MS/1000.0):
                        ctx_for_task = {
                            "ml_recommended": "pre_slo_cloud_margin",
                            "plan_feature_vectors": {},
                            "features_static": [],
                            "system_metrics": request.system_metrics,
                            "explored": False,
                            "feature_names": [],
                            "predictions": {},
                        }
                        res = await execute_query_task(query_id, request.sql_query, "cloud", ctx_for_task)
                        try:
                            loc_f = str(res.get("execution_location") or "")
                            lat_f = float(res.get("execution_time") or 0.0)
                            ok_f = str(res.get("status") or "") == "success"
                            _record_latency_sample(loc_f, lat_f, ok_f)
                        except Exception:
                            pass
                        return res
        except Exception:
            pass


        ml_start_time = time.time()

        try:
            _cand_edges = involved_edges
        except Exception:
            _cand_edges = []
        ml_request_body = {
            "sql_query": request.sql_query,
            "device_id": devices[0],
            "measurements": measurements or [],
            "plans": ["cloud", "edge", "hybrid"],
            "system_metrics": request.system_metrics,
            "num_devices": num_devices,
            "num_sensors": num_sensors,
            "num_edges": num_edges,

            "plan_feature_vectors": plan_feature_vectors,
            "feature_names": (MINIMAL_FEATURE_NAMES if FEATURE_SET == "minimal" else feature_names),
            "meta": {"involved_edges": _cand_edges},
            "feature_version": FEATURE_VERSION if FEATURE_SET == "minimal" else None,
        }
        if ORCH_LOG_VERBOSE:
            logger.info(f"ML Request Body: {json.dumps(ml_request_body, ensure_ascii=False)}")


        now_ts = time.time()
        if _cb_is_open(now_ts):

            recovered = await _cb_try_recover_ml()
            if not recovered:
                raise httpx.RequestError("circuit_open", request=None)


        timeout_s = max(0.05, ML_TIMEOUT_MS / 1000.0)

        selected_model_version = BASELINE_MODEL_VERSION
        try:
            _hash_src = (request.sql_query or "")
            hv = int(hashlib.md5(_hash_src.encode('utf-8')).hexdigest(), 16) % 100
            if 0 <= CANARY_PERCENT <= 100 and hv < CANARY_PERCENT:
                selected_model_version = CANARY_MODEL_VERSION
        except Exception:
            selected_model_version = BASELINE_MODEL_VERSION
        if selected_model_version and selected_model_version != "default":
            ml_request_body["model_version"] = selected_model_version
        try:
            if _httpx_client is None:
                _tmp_client = httpx.AsyncClient()
                ml_response = await _tmp_client.post(f"{ML_SERVICE_URL}/predict", json=ml_request_body, timeout=timeout_s)
                ml_response.raise_for_status()
                ml_result = ml_response.json()
                await _tmp_client.aclose()
            else:

                ml_response = await _httpx_client.post(f"{ML_SERVICE_URL}/predict", json=ml_request_body, timeout=timeout_s)
                ml_response.raise_for_status()
                ml_result = ml_response.json()
            ml_time = time.time() - ml_start_time
            try:
                ML_LATENCY.observe(ml_time)
                MODEL_VERSION_REQUESTS.labels(model_version=selected_model_version or "default").inc()
            except Exception:
                pass
        except (httpx.ReadTimeout, httpx.ConnectTimeout):
            _cb_trip(time.time())
            try:
                ML_FALLBACK_COUNTER.labels(reason="TIMEOUT").inc()
            except Exception:
                pass
            raise


        try:
            ml_service_response = MLServiceResponse(**ml_result)
            recommended_plan_obj = ml_service_response.recommended_plan
            predictions = ml_service_response.predictions
            recommendation_reason = ml_service_response.recommendation_reason
            if FEATURE_SET == "minimal":
                fv = str(getattr(ml_service_response, 'feature_version', '') or '')
                if fv and fv != FEATURE_VERSION:
                    raise ValueError(f"feature_version mismatch: expected {FEATURE_VERSION}, got {fv}")
        except Exception as e:
            logger.warning(f"Lenient parse ML response due to: {e}")
            predictions = ml_result.get("predictions", {})
            rp = ml_result.get("recommended_plan", {})
            try:
                recommended_plan_obj = DetailedQueryPlan(**rp)
            except Exception:

                recommended_plan_obj = DetailedQueryPlan(steps=[QueryPlanStep(operation="execute_full_query", location="cloud", sub_query=request.sql_query)], overall_strategy="cloud")
            recommendation_reason = ml_result.get("recommendation_reason", "")

            logger.info(f"ML service returned recommendations: {recommended_plan_obj.overall_strategy} ({recommendation_reason})")
        if ORCH_LOG_VERBOSE:
            logger.info(f"Detailed predictions: {json.dumps(predictions, indent=2)}")
            logger.info(f"Detailed Query Plan: {json.dumps(recommended_plan_obj.model_dump(), indent=2, ensure_ascii=False)}")


        fallback_reason: str = ""
        try:
            chosen_conf = None
            if isinstance(ml_result, dict):
                chosen_conf = ml_result.get("chosen_plan_confidence")
            if chosen_conf is not None and isinstance(chosen_conf, (int, float)):
                if float(chosen_conf) < float(CONF_THRESHOLD):

                    recommended_plan_obj = DetailedQueryPlan(steps=[QueryPlanStep(operation="execute_full_query", location="cloud", sub_query=request.sql_query)], overall_strategy="cloud")
                    recommendation_reason = f"low_confidence<{CONF_THRESHOLD}"
                    try:
                        ML_FALLBACK_COUNTER.labels(reason="LOW_CONF").inc()
                    except Exception:
                        pass
                    fallback_reason = "LOW_CONF"
        except Exception:
            pass


        try:

            try:
                devices_for_edges, _mm = orchestrator_service.extract_devices_and_measurements(request.sql_query)
                _involved = list(orchestrator_service.infer_involved_edges(devices_for_edges))
            except Exception:
                _involved = []
            healthy_edges = []
            for ename, sess in edge_sessions.items():
                try:
                    if sess and hasattr(sess, 'is_open') and sess.is_open():
                        healthy_edges.append(ename)
                except Exception:
                    continue
            candidate_plans_latency = ['cloud'] + [e for e in _involved if e in healthy_edges]
            scores: Dict[str, float] = {}
            overhead_s = SCHEDULER_OVERHEAD_MS/1000.0
            cloud_p50, cloud_p95 = _p50_p95_for('cloud')
            for plan_name in candidate_plans_latency:
                p50, p95 = _p50_p95_for(plan_name)

                if p50 <= 0 and cloud_p50 > 0:
                    p50 = cloud_p50
                if p95 <= 0 and cloud_p95 > 0:
                    p95 = cloud_p95
                if p50 <= 0 and p95 <= 0:
                    p50, p95 = 0.2, 0.3
                exp_sec = overhead_s + TAIL_WEIGHT_P50*max(0.0, p50) + TAIL_WEIGHT_P95*max(0.0, p95)
                scores[plan_name] = exp_sec
                try:
                    DECISION_SCORE_SECONDS.labels(plan=plan_name).observe(exp_sec)
                except Exception:
                    pass

            best_plan = min(scores, key=lambda k: scores[k]) if scores else recommended_plan_obj.overall_strategy

            slo_forced = False
            margin_s = SLO_MARGIN_MS/1000.0
            if cloud_p50 > 0 and scores.get(best_plan, 0.0) > (cloud_p50 + margin_s):
                best_plan = 'cloud'
                slo_forced = True
                try:
                    SLO_GATE_TRIGGERS.inc()
                except Exception:
                    pass

            try:
                _decision_cache_set(cache_key_sql, best_plan)
            except Exception:
                pass
        except Exception:
            best_plan = recommended_plan_obj.overall_strategy
            slo_forced = False



        execution_location_str = (request.force_plan or best_plan or recommended_plan_obj.overall_strategy)
        import random as _rd
        explored = False
        biased_override = False
        if (not slo_forced) and (_rd.random() < EXPLORATION_RATE):

            try:
                cloud_p50_e, _cp95 = _p50_p95_for('cloud')
            except Exception:
                cloud_p50_e = 0.0
            if cloud_p50_e > 0:
                cand = _rd.choice(["cloud", "edge", "hybrid"])        
                try:
                    p50_e, p95_e = _p50_p95_for(cand)
                    exp_e = (SCHEDULER_OVERHEAD_MS/1000.0) + TAIL_WEIGHT_P50*max(0.0, p50_e) + TAIL_WEIGHT_P95*max(0.0, p95_e)
                    if exp_e <= cloud_p50_e + (SLO_MARGIN_MS/1000.0):
                        execution_location_str = cand
                        explored = True
                except Exception:
                    pass


        try:
            prefer_edge = os.getenv('EDGE_BIAS', '1').lower() in ('1','true','yes')
        except Exception:
            prefer_edge = True
        if prefer_edge and (not request.force_plan) and (not explored) and (not slo_forced) and (execution_location_str != 'cloud'):
            try:

                devices, _measurements = orchestrator_service.extract_devices_and_measurements(request.sql_query)
                involved_edges = list(orchestrator_service.infer_involved_edges(devices))
            except Exception:
                involved_edges = []

            healthy_edges = []
            for ename, sess in edge_sessions.items():
                try:
                    if sess and hasattr(sess, 'is_open') and sess.is_open():
                        healthy_edges.append(ename)
                except Exception:
                    continue
            candidate_edges = [e for e in involved_edges if e in healthy_edges] if involved_edges else healthy_edges
            if candidate_edges:

                try:
                    margin = float(os.getenv('EDGE_BIAS_MARGIN', '0.10'))
                except Exception:
                    margin = 0.10
                try:
                    cloud_stat = query_stats.get('cloud', {"count": 0, "avg_time": 0.0})
                    cloud_avg = float(cloud_stat.get('avg_time') or 0.0)
                except Exception:
                    cloud_avg = 0.0

                try:
                    best_edge = None
                    best_edge_score = float('inf')

                    for e in candidate_edges:
                        p50_e, p95_e = _p50_p95_for(e)
                        exp_e = (SCHEDULER_OVERHEAD_MS/1000.0) + TAIL_WEIGHT_P50*max(0.0, p50_e) + TAIL_WEIGHT_P95*max(0.0, p95_e)
                        if exp_e < best_edge_score:
                            best_edge_score = exp_e
                            best_edge = e
                except Exception:
                    best_edge = None
                    best_edge_score = float('inf')
                cloud_p50_cur, _cloud_p95_cur = _p50_p95_for('cloud')

                if cloud_p50_cur > 0 and (cloud_p50_cur + (SLO_MARGIN_MS/1000.0)) <= best_edge_score:
                    logger.info("Skip EDGE_BIAS due to SLO/score comparison; keep cloud")
                elif best_edge:
                    execution_location_str = best_edge
                    biased_override = True
        else:

            try:
                pref_delta = float(os.getenv("EDGE_PREF_DELTA", "0.0"))
            except Exception:
                pref_delta = 0.0
            if pref_delta > 0 and isinstance(predictions, dict) and (not request.force_plan) and (not explored):
                try:
                    keys = list(predictions.keys())
                    edge_keys = [k for k in keys if isinstance(k, str) and k.startswith('edge')]
                    if edge_keys and execution_location_str == 'cloud':
                        def _score_from_pred(p):
                            try:
                                return float(getattr(p, 'score', p.get('score')))
                            except Exception:
                                return float('inf')
                        cloud_score = _score_from_pred(predictions.get('cloud', {}))
                        best_edge = None
                        best_edge_score = float('inf')
                        for k in edge_keys:
                            s = _score_from_pred(predictions.get(k, {}))
                            if s < best_edge_score:
                                best_edge_score = s
                                best_edge = k
                        if cloud_score <= best_edge_score * (1.0 + pref_delta):
                            execution_location_str = best_edge or 'edge'
                            biased_override = True
                except Exception:
                    pass


            message = {
                "query_id": query_id,
                "sql_query": request.sql_query,
            "features_static": static_features,
            "plan_feature_vectors": plan_feature_vectors,
                "system_metrics": request.system_metrics,
                "predictions": predictions,
                "recommended_plan": recommended_plan_obj.model_dump(),
                "recommendation_reason": recommendation_reason,
                "execution_location": execution_location_str,
                "timestamp": time.time(),
                "meta": {
                    "devices": devices,
                    "measurements": measurements,
                    "num_devices": num_devices,
                    "num_sensors": num_sensors,
                    "num_edges": num_edges,
                    "involved_edges": involved_edges,
            },
            "explored": explored,
            "fallback_reason": fallback_reason,
            "chosen_plan_confidence": (float(chosen_conf) if isinstance(chosen_conf, (int, float)) else None),
            "model_version": ml_request_body.get("model_version")
            }
            if KAFKA_LOGGING_ENABLED and producer:
                kafka_start = time.time()
                await producer.send_and_wait(KAFKA_QUERY_TOPIC, json.dumps(message).encode('utf-8'))
                kafka_time = time.time() - kafka_start


        exec_param: Union[str, DetailedQueryPlan]

        if explored or request.force_plan or biased_override or (execution_location_str != recommended_plan_obj.overall_strategy):
            exec_param = execution_location_str                                         
        else:
            exec_param = recommended_plan_obj


        FEEDBACK_CONTEXT[query_id] = {
            "ml_recommended": recommended_plan_obj.overall_strategy,
            "plan": recommended_plan_obj,
            "plan_feature_vectors": plan_feature_vectors,
            "features_static": static_features,
            "system_metrics": request.system_metrics,
            "explored": explored,
            "feature_names": feature_names,
            "predictions": predictions,
        }

        ctx_for_task = FEEDBACK_CONTEXT.get(query_id, {})
        if fallback_reason:
            try:
                ctx_for_task["fallback_reason"] = fallback_reason
            except Exception:
                pass

        result_dict = await execute_query_task(query_id, request.sql_query, exec_param, ctx_for_task)
        total_time = time.time() - start_time
        if isinstance(result_dict, dict):
            try:
                total_sched = (feature_time + ml_time)
                timings_payload = {

                    "feature_extraction": float(feature_time),
                    "ml_prediction": float(ml_time),
                    "total": float(total_sched),

                    "feature_extraction_ms": int(round(feature_time * 1000)),
                    "ml_prediction_ms": int(round(ml_time * 1000)),
                    "scheduler_total_ms": int(round(total_sched * 1000)),
                }
                result_dict["timings"] = {**(result_dict.get("timings") or {}), **timings_payload}
            except Exception:
                pass
        logger.info(f"Query {query_id} processed in {total_time:.4f}s (Feature: {feature_time:.4f}s, ML: {ml_time:.4f}s): {request.sql_query}")
        try:
            loc = str(result_dict.get("execution_location") or "")
            lat = float(result_dict.get("execution_time") or 0.0)
            ok = str(result_dict.get("status") or "") == "success"
            _record_latency_sample(loc, lat, ok)
        except Exception:
            pass
        return result_dict
    except (httpx.RequestError, httpx.HTTPStatusError) as e:
        logger.error(f"Error calling ML service: {e}")

        logger.info("ML服务不可用，启动冷启动备用决策逻辑")


        cold_start_decision = cold_start_engine.make_decision(request.sql_query, request.system_metrics)
        execution_location = cold_start_decision["location"]


        if execution_location == "hybrid":

            devices, measurements = orchestrator_service.extract_devices_and_measurements(request.sql_query)
            involved_edges = list(orchestrator_service.infer_involved_edges(devices))

            hybrid_steps = []
            for edge in (involved_edges or ["edge1"]):
                hybrid_steps.append(QueryPlanStep(
                    operation="partial_aggregate",
                    location=edge,
                    sub_query=request.sql_query
                ))
            hybrid_steps.append(QueryPlanStep(
                operation="final_aggregate",
                location="cloud",
                sub_query=None
            ))

            fallback_plan = DetailedQueryPlan(
                steps=hybrid_steps,
                overall_strategy="hybrid"
            )
        else:

            fallback_plan = DetailedQueryPlan(
                steps=[QueryPlanStep(
                    operation="execute_full_query",
                    location=execution_location,
                    sub_query=request.sql_query
                )],
                overall_strategy=execution_location
            )


        ctx_for_task = {
            "ml_recommended": f"cold_start_{execution_location}",
            "plan": fallback_plan,
            "plan_feature_vectors": {},
            "features_static": [],
            "system_metrics": request.system_metrics,
            "explored": False,
            "feature_names": [],
            "predictions": {},
            "cold_start_decision": cold_start_decision
        }


        result_dict = await execute_query_task(query_id, request.sql_query, fallback_plan, ctx_for_task)
        try:
            _record_latency_sample(execution_location, float(result_dict.get("execution_time") or 0.0), bool(result_dict.get("status") == "success"))
        except Exception:
            pass
        return result_dict
    except Exception as e:
        logger.error(f"Error scheduling query: {e}")
        raise HTTPException(status_code=500, detail=f"Error scheduling query: {e}")


async def execute_distributed_query(sql: str, edges: List[str], include_cloud: bool = False) -> Dict:
    start_time = time.time()
    tasks = [execute_iotdb_query(sql, e) for e in edges]
    if include_cloud:
        tasks.append(execute_iotdb_query(sql, "cloud"))
    results = await asyncio.gather(*tasks, return_exceptions=True)

    merged: List[Any] = []
    ok = False
    errs: List[str] = []
    for r in results:
        if isinstance(r, dict) and r.get("status") == "success":
            ok = True
            merged.extend(r.get("results", []))
        elif isinstance(r, Exception):
            errs.append(str(r))
        else:
            try:
                errs.append(json.dumps(r))
            except Exception:
                errs.append(str(r))
    total = time.time() - start_time
    return {
        "status": "success" if ok else "error",
        "results": merged if ok else [],
        "execution_time": total,
        "error_message": None if ok else "; ".join(errs) if errs else "no successful sub-query"
    }


async def execute_distributed_aggregate(sql: str, edges: List[str], include_cloud: bool = False) -> Dict:
    import re
    start_time = time.time()
    try:
        parsed = parse_one(sql)

        agg_func = None
        agg_col = None
        for f in parsed.find_all(exp.Func):
            if isinstance(f, exp.AggFunc):
                agg_func = f.name.upper() if hasattr(f, 'name') else str(f.this).upper()

                try:
                    arg = list(f.args.values())[0]
                    if isinstance(arg, exp.Column):
                        agg_col = arg.name
                    else:
                        agg_col = str(arg)
                except Exception:
                    agg_col = None
                break
        if not agg_func or not agg_col:
            return {"status": "error", "results": [], "execution_time": 0.0, "error_message": "unsupported aggregate query"}

        sql_upper = sql.upper()

        m_from = re.search(r"\bFROM\b(.*?)(\bWHERE\b|$)", sql, flags=re.IGNORECASE | re.DOTALL)
        from_part = m_from.group(1).strip() if m_from else ""
        m_where = re.search(r"\bWHERE\b(.*)$", sql, flags=re.IGNORECASE | re.DOTALL)
        where_part = (" WHERE " + m_where.group(1).strip()) if m_where else ""



        raw_sources = [s.strip() for s in from_part.split(',') if s.strip()]
        expanded_sources: Dict[str, List[str]] = {}
        for src in raw_sources:
            if src.endswith('.*'):

                prefix = src[:-2]
                for edge, prefixes in EDGE_DATA_LOCALITY.items():
                    for p in prefixes:
                        if p.startswith(prefix):
                            expanded_sources.setdefault(edge, []).append(p)
            else:

                assigned = False
                for edge, prefixes in EDGE_DATA_LOCALITY.items():
                    for p in prefixes:
                        if src.startswith(p):
                            expanded_sources.setdefault(edge, []).append(src)
                            assigned = True
                            break
                    if assigned:
                        break
                if not assigned:

                    if edges:
                        expanded_sources.setdefault(edges[0], []).append(src)


        sub_sqls = []
        if agg_func == 'AVG':

            for e in edges:
                if e not in expanded_sources:
                    continue
                edge_sources = expanded_sources[e]
                edge_from = ', '.join(edge_sources)
                partial_select = f"SELECT SUM({agg_col}) AS _sum_, COUNT({agg_col}) AS _cnt_ FROM {edge_from}{where_part}"
                sub_sqls.append((e, partial_select))
            if include_cloud:
                edge_from = ', '.join(sum(expanded_sources.values(), [])) or from_part
                sub_sqls.append(("cloud", f"SELECT SUM({agg_col}) AS _sum_, COUNT({agg_col}) AS _cnt_ FROM {edge_from}{where_part}"))

            tasks = [execute_iotdb_query(q, loc) for (loc, q) in sub_sqls]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            total_sum = 0.0
            total_cnt = 0.0
            errs = []
            ok = False
            for r in results:
                if isinstance(r, dict) and r.get("status") == "success" and r.get("results"):
                    ok = True
                    try:
                        row = r["results"][0]
                        if not row or len(row) < 2:
                            errs.append("Invalid row format")
                            continue


                        try:
                            s_val_raw = row[0]
                            c_val_raw = row[1]


                            if s_val_raw is None or c_val_raw is None:
                                errs.append("None value in aggregation result")
                                continue

                            s_val = float(str(s_val_raw).strip())
                            c_val = float(str(c_val_raw).strip())

                            total_sum += s_val
                            total_cnt += c_val
                        except (ValueError, TypeError, AttributeError) as conv_err:
                            errs.append(f"Value conversion error: {conv_err}, row[0]={row[0]!r}, row[1]={row[1]!r}")
                    except Exception as ee:
                        errs.append(str(ee))
                elif isinstance(r, Exception):
                    errs.append(str(r))
                else:
                    try:
                        errs.append(json.dumps(r))
                    except Exception:
                        errs.append(str(r))

            total = time.time() - start_time
            if not ok or total_cnt <= 0:
                return {"status": "error", "results": [], "execution_time": total, "error_message": "; ".join(errs) if errs else "no partial results"}
            final_avg = total_sum / total_cnt
            return {"status": "success", "results": [[final_avg]], "execution_time": total, "error_message": None}

        elif agg_func in ('SUM', 'COUNT'):
            func = agg_func
            tasks = []
            for e in edges:
                if e not in expanded_sources:
                    continue
                edge_sources = expanded_sources[e]
                edge_from = ', '.join(edge_sources)
                partial_select = f"SELECT {func}({agg_col}) AS _v_ FROM {edge_from}{where_part}"
                tasks.append(execute_iotdb_query(partial_select, e))
            if include_cloud:
                edge_from = ', '.join(sum(expanded_sources.values(), [])) or from_part
                tasks.append(execute_iotdb_query(f"SELECT {func}({agg_col}) AS _v_ FROM {edge_from}{where_part}", "cloud"))
            results = await asyncio.gather(*tasks, return_exceptions=True)
            total_val = 0.0
            ok = False
            errs = []
            for r in results:
                if isinstance(r, dict) and r.get("status") == "success" and r.get("results"):
                    ok = True
                    try:
                        row = r["results"][0]
                        if not row or len(row) < 1:
                            errs.append("Invalid row format")
                            continue

                        v_raw = row[0]
                        if v_raw is None:
                            errs.append("None value in aggregation result")
                            continue

                        v = float(str(v_raw).strip())
                        total_val += v
                    except Exception as ee:
                        errs.append(str(ee))
                elif isinstance(r, Exception):
                    errs.append(str(r))
            total = time.time() - start_time
            if not ok:
                return {"status": "error", "results": [], "execution_time": total, "error_message": "; ".join(errs) if errs else "no partial results"}
            return {"status": "success", "results": [[total_val]], "execution_time": total, "error_message": None}

        elif agg_func in ('MIN', 'MAX'):
            func = agg_func
            tasks = []
            for e in edges:
                if e not in expanded_sources:
                    continue
                edge_sources = expanded_sources[e]
                edge_from = ', '.join(edge_sources)
                partial_select = f"SELECT {func}({agg_col}) AS _v_ FROM {edge_from}{where_part}"
                tasks.append(execute_iotdb_query(partial_select, e))
            if include_cloud:
                edge_from = ', '.join(sum(expanded_sources.values(), [])) or from_part
                tasks.append(execute_iotdb_query(f"SELECT {func}({agg_col}) AS _v_ FROM {edge_from}{where_part}", "cloud"))
            results = await asyncio.gather(*tasks, return_exceptions=True)
            values = []
            errs = []
            ok = False
            for r in results:
                if isinstance(r, dict) and r.get("status") == "success" and r.get("results"):
                    ok = True
                    try:
                        row = r["results"][0]
                        if not row or len(row) < 1:
                            errs.append("Invalid row format")
                            continue

                        v_raw = row[0]
                        if v_raw is None:
                            errs.append("None value in aggregation result")
                            continue

                        v = float(str(v_raw).strip())
                        values.append(v)
                    except Exception as ee:
                        errs.append(str(ee))
                elif isinstance(r, Exception):
                    errs.append(str(r))
            total = time.time() - start_time
            if not ok or not values:
                return {"status": "error", "results": [], "execution_time": total, "error_message": "; ".join(errs) if errs else "no partial results"}
            final_val = min(values) if func == 'MIN' else max(values)
            return {"status": "success", "results": [[final_val]], "execution_time": total, "error_message": None}

        else:
            return {"status": "error", "results": [], "execution_time": 0.0, "error_message": f"unsupported aggregate: {agg_func}"}
    except Exception as e:
        return {"status": "error", "results": [], "execution_time": time.time() - start_time, "error_message": str(e)}

def custom_decision_logic(predictions: Dict[str, Dict[str, float]], system_metrics: Dict[str, float]) -> str:
    return "cloud"

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)