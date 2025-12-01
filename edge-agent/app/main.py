import asyncio
import aiohttp
from aiohttp import web
import json
import logging
from prometheus_client import Counter, Gauge, generate_latest, REGISTRY
import time
import os
from pathlib import Path
from typing import Optional, Tuple, List
from iotdb.Session import Session
from iotdb.utils.IoTDBConstants import TSDataType, TSEncoding, Compressor


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


TASK_COUNTER = Counter('agent_tasks_total', 'Total tasks executed', ['status'])
CPU_GAUGE = Gauge('edge_cpu_usage', 'Edge CPU usage percent')
MEMORY_GAUGE = Gauge('edge_memory_avail', 'Available memory in MB')


class EdgeAgent:
    def __init__(self, iotdb_host: str, iotdb_port: int, iotdb_user: str, iotdb_password: str, node_id: str):
        self.iotdb_host = iotdb_host
        self.iotdb_port = iotdb_port
        self.iotdb_user = iotdb_user
        self.iotdb_password = iotdb_password
        self.node_id = node_id
        self.iotdb_session = None                 
        self.http_session = None                   
        self.metrics = {
            'cpu_usage': 0.0,
            'memory_avail': 0.0
        }

        self.cache_dir = Path(os.getenv('EDGE_MODEL_CACHE_DIR', 'edge-agent/app/cache/models')).resolve()
        try:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        except Exception:
            pass
        try:
            self.model_ttl_days = int(os.getenv('EDGE_MODEL_TTL_DAYS', '7'))
        except Exception:
            self.model_ttl_days = 7
        self._local_model = None
        self._local_scaler = None
        self._local_feature_meta = None

    async def connect(self):
        self.http_session = aiohttp.ClientSession()
        while True:
            try:
                self.iotdb_session = Session(self.iotdb_host, self.iotdb_port, self.iotdb_user, self.iotdb_password)
                self.iotdb_session.open(False)
                logger.info(f"EdgeAgent {self.node_id} successfully connected to IoTDB at {self.iotdb_host}:{self.iotdb_port}")
                break
            except Exception as e:
                logger.error(f"EdgeAgent {self.node_id} failed to connect to IoTDB: {e}. Retrying in 5 seconds...")
                self.iotdb_session = None
                await asyncio.sleep(5)

    async def close(self):
        if self.http_session:
            await self.http_session.close()
        if self.iotdb_session and self.iotdb_session.is_open():
            self.iotdb_session.close()
            logger.info(f"EdgeAgent {self.node_id} IoTDB session closed.")

    async def collect_metrics(self):
        
        try:
            import psutil

            cpu_util = float(psutil.cpu_percent(interval=None))

            mem = psutil.virtual_memory()
            mem_avail_mb = float(mem.available) / (1024.0 * 1024.0)


            net_io1 = psutil.net_io_counters()
            await asyncio.sleep(0.2)
            net_io2 = psutil.net_io_counters()
            rx_bytes = max(0, net_io2.bytes_recv - net_io1.bytes_recv)
            tx_bytes = max(0, net_io2.bytes_sent - net_io1.bytes_sent)
            rx_mb_s = float(rx_bytes) / (1024.0 * 1024.0) / 0.2
            tx_mb_s = float(tx_bytes) / (1024.0 * 1024.0) / 0.2
            try:
                bw_mbps_nominal = float(os.getenv('EDGE_BW_MBPS', '0') or 0)
            except Exception:
                bw_mbps_nominal = 0.0

            net_util = 0.0
            if bw_mbps_nominal > 0:
                net_util = ((rx_mb_s + tx_mb_s) * 8.0) / bw_mbps_nominal
            net_util = float(max(0.0, min(1.0, net_util)))

            disk1 = psutil.disk_io_counters()
            await asyncio.sleep(0.2)
            disk2 = psutil.disk_io_counters()
            r_mb_s = float(max(0, disk2.read_bytes - disk1.read_bytes)) / (1024.0 * 1024.0) / 0.2
            w_mb_s = float(max(0, disk2.write_bytes - disk1.write_bytes)) / (1024.0 * 1024.0) / 0.2

            self.metrics['cpu_usage'] = cpu_util
            self.metrics['memory_avail'] = mem_avail_mb
            self.metrics['io_read_mb_s'] = r_mb_s
            self.metrics['io_write_mb_s'] = w_mb_s
            self.metrics['network_bandwidth_mbps'] = bw_mbps_nominal
            self.metrics['network_utilization'] = net_util

            self.metrics['network_latency_ms'] = 0.0
        except Exception as e:
            logger.warning(f"psutil metrics collection failed: {e}")

        CPU_GAUGE.set(self.metrics['cpu_usage'])
        MEMORY_GAUGE.set(self.metrics['memory_avail'])


        if self.http_session:
            try:
                await self.http_session.post(
                    f"{ORCHESTRATOR_URL}/metrics/edge",
                    json={
                        'node_id': self.node_id,
                        'cpu_utilization': self.metrics.get('cpu_usage', 0.0),
                        'memory_utilization': 100.0 - (self.metrics.get('memory_avail', 0.0) / max(1.0, psutil.virtual_memory().total / (1024.0 * 1024.0)) * 100.0),
                        'network_bandwidth_mbps': self.metrics.get('network_bandwidth_mbps', 0.0),
                        'network_latency_ms': self.metrics.get('network_latency_ms', 0.0),
                        'network_utilization': self.metrics.get('network_utilization', 0.0),
                        'io_read_mb_s': self.metrics.get('io_read_mb_s', 0.0),
                        'io_write_mb_s': self.metrics.get('io_write_mb_s', 0.0),
                        'timestamp': time.time()
                    }
                )
            except Exception as e:
                logger.warning(f"Failed to report metrics: {str(e)}")

    async def execute_task(self, task: dict) -> dict:
        
        task_id = task.get('task_id', 'unknown')
        sql = task.get('sql', '')

        logger.info(f"Executing task {task_id}: {sql}")
        start_time = time.time()

        try:
            if not self.iotdb_session or not self.iotdb_session.is_open():
                logger.warning(f"IoTDB session not open for {self.node_id}. Attempting to reconnect...")
                await self.connect()
                if not self.iotdb_session or not self.iotdb_session.is_open():
                    raise Exception("Failed to reconnect to IoTDB")




            if sql.strip().upper().startswith("SELECT"):
                logger.info(f"Executing IoTDB query: {sql}")
                ds = self.iotdb_session.execute_query_statement(sql)
                rows = 0

                result_preview = []
                try:
                    while ds.has_next():
                        row = ds.next()
                        rows += 1
                        if len(result_preview) < 5:
                            try:
                                if hasattr(row, 'get_fields'):
                                    vals = [f.get_value() for f in (row.get_fields() or [])]
                                elif hasattr(row, 'get_fields_list'):
                                    vals = row.get_fields_list() or []
                                else:
                                    vals = [str(row)]
                            except Exception:
                                vals = []
                            result_preview.append(vals)
                finally:
                    try:
                        if hasattr(ds, 'close_operation_handle'):
                            ds.close_operation_handle()
                        elif hasattr(ds, 'close'):
                            ds.close()
                    except Exception:
                        pass
                result = {"rows": rows, "preview": result_preview}
            elif sql.strip().upper().startswith("INSERT") or sql.strip().upper().startswith("CREATE") or sql.strip().upper().startswith("DELETE") or sql.strip().upper().startswith("ALTER"):
                logger.info(f"Executing IoTDB non-query: {sql}")
                self.iotdb_session.execute_non_query_statement(sql)
                result = {"message": f"Executed non-query on {self.node_id}"}
            else:
                raise ValueError(f"Unsupported SQL operation: {sql}")

            execution_time = time.time() - start_time

            TASK_COUNTER.labels(status='success').inc()
            logger.info(f"Task {task_id} completed in {execution_time:.2f}s")

            return {
                'task_id': task_id,
                'status': 'completed',
                'result': result,
                'metrics': {
                    'execution_time': execution_time,
                    'result_size': len(str(result))
                }
            }

        except Exception as e:
            TASK_COUNTER.labels(status='error').inc()
            logger.error(f"Task {task_id} failed: {str(e)}")
            raise


    def _cache_paths(self) -> Tuple[Path, Path, Path]:
        return (
            self.cache_dir / 'model.pkl',
            self.cache_dir / 'scaler.pkl',
            self.cache_dir / 'feature_names.json',
        )

    def _is_cache_fresh(self) -> bool:
        model_p, _scaler_p, _meta_p = self._cache_paths()
        if not model_p.exists():
            return False
        try:
            ttl_secs = max(1, int(self.model_ttl_days)) * 86400
            mtime = model_p.stat().st_mtime
            return (time.time() - mtime) <= ttl_secs
        except Exception:
            return False

    def _load_local_cache(self) -> None:
        model_p, scaler_p, meta_p = self._cache_paths()
        try:

            try:
                import joblib                
            except Exception:
                joblib = None                
            if joblib is not None and model_p.exists():
                self._local_model = joblib.load(str(model_p))
            if joblib is not None and scaler_p.exists():
                self._local_scaler = joblib.load(str(scaler_p))
            if meta_p.exists():
                with open(meta_p, 'r', encoding='utf-8') as f:
                    self._local_feature_meta = json.load(f)
        except Exception as e:
            logger.warning(f"Failed to load local model cache: {e}")

    async def refresh_model_cache_periodically(self):
        
        backoff = 5
        max_backoff = 300
        while True:
            try:
                self._load_local_cache()
                backoff = 5
            except Exception as e:
                logger.info(f"refresh_model_cache failed: {e}, backoff {backoff}s")
                backoff = min(max_backoff, backoff * 2)
            finally:
                await asyncio.sleep(backoff)

    def local_predict(self, feature_names: List[str], feature_vector: List[float]) -> Optional[List[float]]:
        
        try:
            if self._local_model is None:
                return None
            names = list(feature_names or [])
            values = list(feature_vector or [])

            if isinstance(self._local_feature_meta, dict):
                all_feats = self._local_feature_meta.get('all_features') or (
                    (self._local_feature_meta.get('numeric_features') or []) + (self._local_feature_meta.get('categorical_features') or [])
                )
                if not all_feats:
                    all_feats = names
            else:
                all_feats = names
            pos = {n: i for i, n in enumerate(names)}
            aligned = []
            for n in all_feats:
                i = pos.get(n, -1)
                v = float(values[i]) if (i >= 0 and i < len(values)) else 0.0
                aligned.append(v)
            X = [aligned]
            if self._local_scaler is not None:
                try:
                    X = self._local_scaler.transform(X).tolist()
                except Exception:
                    pass
            preds = self._local_model.predict(X)
            if hasattr(preds, 'shape') and len(getattr(preds, 'shape', [])) == 2:
                out = preds[0].tolist()
            else:
                out = list(preds)
            return out[:3] + [0.0] * (3 - len(out))
        except Exception as e:
            logger.info(f"local_predict failed: {e}")
            return None



agent = None
ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://orchestrator:8000")


async def handle_task_request(request):
    
    try:
        task = await request.json()
        result = await agent.execute_task(task)

        return web.json_response(result)
    except Exception as e:
        return web.json_response(
            {'status': 'error', 'error': str(e)},
            status=500
        )


async def metrics_handler(request):
    
    return web.Response(
        text=generate_latest(REGISTRY).decode('utf-8'),
        content_type='text/plain'
    )

async def metrics_json_handler(request):
    
    try:
        data = {
            'cpu_utilization': float(agent.metrics.get('cpu_usage', 0.0)),

            'memory_utilization': 0.0,
            'memory_available_mb': float(agent.metrics.get('memory_avail', 0.0)),
            'network_bandwidth_mbps': float(agent.metrics.get('network_bandwidth_mbps', 0.0)),
            'network_latency_ms': float(agent.metrics.get('network_latency_ms', 0.0)),
            'network_utilization': float(agent.metrics.get('network_utilization', 0.0)),
            'io_read_mb_s': float(agent.metrics.get('io_read_mb_s', 0.0)),
            'io_write_mb_s': float(agent.metrics.get('io_write_mb_s', 0.0)),
            'node_id': agent.node_id,
            'observed_at_ts': time.time(),
            'source': 'edge_agent'
        }
        return web.json_response(data)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500)


async def health_handler(request):
    
    cache_info = {}
    try:
        model_p, scaler_p, meta_p = agent._cache_paths() if agent else (None, None, None)
        cache_info = {
            'local_model_cached': bool(agent and model_p and model_p.exists()),
            'cache_fresh': bool(agent and agent._is_cache_fresh()),
        }
    except Exception:
        cache_info = {'local_model_cached': False, 'cache_fresh': False}
    return web.json_response({
        'status': 'healthy',
        'node_id': agent.node_id if agent else 'unknown',
        'model_cache': cache_info
    })


async def start_background_tasks(app):
    

    app['connect_task'] = asyncio.create_task(agent.connect())


    async def collect_metrics_periodically():
        while True:
            await agent.collect_metrics()
            await asyncio.sleep(5)           

    app['metrics_task'] = asyncio.create_task(collect_metrics_periodically())

    app['model_cache_task'] = asyncio.create_task(agent.refresh_model_cache_periodically())


async def cleanup_background_tasks(app):
    
    if 'metrics_task' in app:
        app['metrics_task'].cancel()
    if 'connect_task' in app:
        app['connect_task'].cancel()
    if 'model_cache_task' in app:
        app['model_cache_task'].cancel()
    await agent.close()


async def create_app():
    
    app = web.Application()


    iotdb_host = os.getenv('IOTDB_EDGE_HOST', 'iotdb-edge-1')
    iotdb_port = int(os.getenv('IOTDB_EDGE_PORT', '6667'))
    iotdb_user = os.getenv('IOTDB_EDGE_USER', 'root')
    iotdb_password = os.getenv('IOTDB_EDGE_PASSWORD', 'root')
    node_id = os.getenv('NODE_ID', 'edge-1')


    global agent
    agent = EdgeAgent(iotdb_host, iotdb_port, iotdb_user, iotdb_password, node_id)


    app.router.add_post('/task', handle_task_request)
    app.router.add_get('/metrics', metrics_handler)
    app.router.add_get('/metrics/json', metrics_json_handler)
    app.router.add_get('/health', health_handler)


    app.on_startup.append(start_background_tasks)
    app.on_cleanup.append(cleanup_background_tasks)

    return app


if __name__ == '__main__':
    web.run_app(create_app(), host='0.0.0.0', port=8080)