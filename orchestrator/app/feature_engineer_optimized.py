

import time
import re
from typing import List, Dict, Any, Optional, Tuple, Set
from collections import deque, defaultdict
from datetime import datetime, timedelta
import sqlglot
import sqlglot.expressions as exp
import logging
import os
import numpy as np
import threading
import json
import hashlib
from functools import lru_cache

logger = logging.getLogger(__name__)


AVG_SENSORS_PER_DEVICE = 5
AVG_POINTS_PER_HOUR_PER_SENSOR = 3600
DEVICE_WILDCARD_MULTIPLIER = 10


HISTORY_WINDOW_SIZE = 200          
NODE_HISTORY_WINDOW_MINUTES = 10           
QUERY_TYPE_HISTORY_DAYS = 14          


CACHE_SIZE = 1000           
ENABLE_FEATURE_CACHE = True          
BATCH_UPDATE_SIZE = 10          


CLOUD_TRANSFER_COST_PER_MB = float(os.getenv('CLOUD_TRANSFER_COST_PER_MB', '0.0005'))
EDGE_TRANSFER_COST_PER_MB = float(os.getenv('EDGE_TRANSFER_COST_PER_MB', '0.0002'))
CLOUD_COMPUTE_COST_UNIT = float(os.getenv('CLOUD_COMPUTE_COST_UNIT', '0.002'))
EDGE_COMPUTE_COST_UNIT = float(os.getenv('EDGE_COMPUTE_COST_UNIT', '0.001'))
POWER_COEFF_CLOUD = float(os.getenv('POWER_COEFF_CLOUD', '0.8'))
POWER_COEFF_EDGE = float(os.getenv('POWER_COEFF_EDGE', '0.5'))


class OptimizedQueryHistoryTracker:
    

    def __init__(self, window_size: int = HISTORY_WINDOW_SIZE):
        self.window_size = window_size
        self.lock = threading.RLock()


        self.node_queries = defaultdict(deque)
        self.node_recent_latencies = defaultdict(lambda: deque(maxlen=20))         


        self.query_type_history = defaultdict(deque)


        self.global_query_history = deque(maxlen=window_size)


        self.time_window_stats = defaultdict(lambda: defaultdict(lambda: deque(maxlen=50)))


        self._node_stats_cache = {}
        self._query_type_stats_cache = {}
        self._cache_timestamp = {}
        self._cache_ttl = 5.0            


        self._batch_buffer = []
        self._last_batch_update = time.time()


        self.concurrent_queries = defaultdict(int)                   


        self.query_patterns = defaultdict(lambda: {'count': 0, 'total_latency': 0.0})

    def record_query(self, query_info: Dict[str, Any], batch: bool = False):
        
        if batch:
            self._batch_buffer.append(query_info)
            if len(self._batch_buffer) >= BATCH_UPDATE_SIZE or               time.time() - self._last_batch_update > 1.0:
                self._flush_batch()
            return

        self._record_single_query(query_info)

    def _record_single_query(self, query_info: Dict[str, Any]):
        
        with self.lock:
            timestamp = query_info.get('timestamp', time.time())
            node = query_info.get('node', 'unknown')
            query_type = query_info.get('query_type', 'unknown')
            latency = query_info.get('latency', 0.0)
            cpu = query_info.get('cpu_utilization', 0.0)
            memory = query_info.get('memory_available', 0.0)


            self.node_queries[node].append((timestamp, latency, cpu, memory))
            self.node_recent_latencies[node].append(latency)


            cutoff_time = timestamp - (NODE_HISTORY_WINDOW_MINUTES * 60)
            while self.node_queries[node] and self.node_queries[node][0][0] < cutoff_time:
                self.node_queries[node].popleft()


            self.query_type_history[query_type].append((timestamp, latency))


            type_cutoff = timestamp - (QUERY_TYPE_HISTORY_DAYS * 24 * 3600)
            while self.query_type_history[query_type] and                  self.query_type_history[query_type][0][0] < type_cutoff:
                self.query_type_history[query_type].popleft()


            dt = datetime.fromtimestamp(timestamp)
            hour = dt.hour
            day_of_week = dt.weekday()
            self.time_window_stats[hour][day_of_week].append(latency)


            self.global_query_history.append(query_info)


            pattern_key = f"{query_type}_{node}"
            self.query_patterns[pattern_key]['count'] += 1
            self.query_patterns[pattern_key]['total_latency'] += latency


            self._invalidate_cache(node, query_type)

    def _flush_batch(self):
        
        with self.lock:
            for query_info in self._batch_buffer:
                self._record_single_query(query_info)
            self._batch_buffer.clear()
            self._last_batch_update = time.time()

    def _invalidate_cache(self, node: str, query_type: str):
        
        if node in self._node_stats_cache:
            del self._node_stats_cache[node]
        if query_type in self._query_type_stats_cache:
            del self._query_type_stats_cache[query_type]

    def _is_cache_valid(self, cache_key: str) -> bool:
        
        if cache_key not in self._cache_timestamp:
            return False
        return time.time() - self._cache_timestamp[cache_key] < self._cache_ttl

    def get_node_history_features(self, node: str, current_time: Optional[float] = None) -> Dict[str, float]:
        

        if ENABLE_FEATURE_CACHE and node in self._node_stats_cache and           self._is_cache_valid(f"node_{node}"):
            return self._node_stats_cache[node].copy()

        with self.lock:
            if current_time is None:
                current_time = time.time()

            features = {
                'avg_latency_last_5_queries_on_node': 0.0,
                'max_latency_last_5_queries_on_node': 0.0,
                'min_latency_last_5_queries_on_node': 0.0,
                'query_count_last_1_min_on_node': 0.0,
                'query_count_last_5_min_on_node': 0.0,
                'query_count_last_10_min_on_node': 0.0,
                'avg_cpu_last_1_min_on_node': 0.0,
                'avg_memory_last_1_min_on_node': 0.0,
                'node_load_trend': 0.0,
                'node_load_volatility': 0.0,
                'node_saturation_score': 0.0,
            }


            if node in self.node_recent_latencies and self.node_recent_latencies[node]:
                recent_latencies = list(self.node_recent_latencies[node])[-10:]
                features['avg_latency_last_5_queries_on_node'] = np.mean(recent_latencies[-5:])
                features['max_latency_last_5_queries_on_node'] = np.max(recent_latencies)
                features['min_latency_last_5_queries_on_node'] = np.min(recent_latencies)


                if len(recent_latencies) > 2:
                    features['node_load_volatility'] = np.std(recent_latencies)


            if node in self.node_queries:
                one_min_ago = current_time - 60
                five_min_ago = current_time - 300
                ten_min_ago = current_time - 600

                queries_1min = [q for q in self.node_queries[node] if q[0] > one_min_ago]
                queries_5min = [q for q in self.node_queries[node] if q[0] > five_min_ago]
                queries_10min = [q for q in self.node_queries[node] if q[0] > ten_min_ago]

                features['query_count_last_1_min_on_node'] = float(len(queries_1min))
                features['query_count_last_5_min_on_node'] = float(len(queries_5min))
                features['query_count_last_10_min_on_node'] = float(len(queries_10min))

                if queries_1min:
                    features['avg_cpu_last_1_min_on_node'] = np.mean([q[2] for q in queries_1min])
                    features['avg_memory_last_1_min_on_node'] = np.mean([q[3] for q in queries_1min])


                    query_rate = len(queries_1min) / 60.0         
                    cpu_usage = features['avg_cpu_last_1_min_on_node'] / 100.0
                    features['node_saturation_score'] = min(query_rate * cpu_usage, 1.0)


                if len(queries_5min) > 4:
                    mid_point = current_time - 150          
                    recent = [q[1] for q in queries_5min if q[0] > mid_point]
                    previous = [q[1] for q in queries_5min if q[0] <= mid_point]

                    if recent and previous:

                        recent_avg = np.mean(recent)
                        previous_avg = np.mean(previous)
                        baseline = max(previous_avg, 0.001)
                        features['node_load_trend'] = (recent_avg - previous_avg) / baseline


            if ENABLE_FEATURE_CACHE:
                self._node_stats_cache[node] = features.copy()
                self._cache_timestamp[f"node_{node}"] = current_time

            return features

    def get_query_type_performance_features(self, query_type: str) -> Dict[str, float]:
        

        if ENABLE_FEATURE_CACHE and query_type in self._query_type_stats_cache and           self._is_cache_valid(f"qtype_{query_type}"):
            return self._query_type_stats_cache[query_type].copy()

        with self.lock:
            features = {
                f'avg_latency_for_q_type_{query_type}': 0.0,
                f'p50_latency_for_q_type_{query_type}': 0.0,
                f'p95_latency_for_q_type_{query_type}': 0.0,
                f'p99_latency_for_q_type_{query_type}': 0.0,
                f'std_latency_for_q_type_{query_type}': 0.0,
                f'cv_latency_for_q_type_{query_type}': 0.0,
            }

            if query_type in self.query_type_history and self.query_type_history[query_type]:
                latencies = [l for _, l in self.query_type_history[query_type]]

                if latencies:
                    mean_latency = np.mean(latencies)
                    std_latency = np.std(latencies)

                    features[f'avg_latency_for_q_type_{query_type}'] = mean_latency
                    features[f'p50_latency_for_q_type_{query_type}'] = np.percentile(latencies, 50)
                    features[f'p95_latency_for_q_type_{query_type}'] = np.percentile(latencies, 95)
                    features[f'p99_latency_for_q_type_{query_type}'] = np.percentile(latencies, 99)
                    features[f'std_latency_for_q_type_{query_type}'] = std_latency


                    if mean_latency > 0:
                        features[f'cv_latency_for_q_type_{query_type}'] = std_latency / mean_latency


            if ENABLE_FEATURE_CACHE:
                self._query_type_stats_cache[query_type] = features.copy()
                self._cache_timestamp[f"qtype_{query_type}"] = time.time()

            return features

    def get_temporal_features(self, timestamp: Optional[float] = None) -> Dict[str, float]:
        
        if timestamp is None:
            timestamp = time.time()

        dt = datetime.fromtimestamp(timestamp)

        features = {
            'hour_of_day': float(dt.hour),
            'day_of_week': float(dt.weekday()),
            'day_of_month': float(dt.day),
            'is_weekend': 1.0 if dt.weekday() >= 5 else 0.0,
            'is_business_hours': 1.0 if 9 <= dt.hour < 18 else 0.0,
            'is_peak_hours': 1.0 if dt.hour in [10, 11, 14, 15, 16] else 0.0,
            'is_night': 1.0 if dt.hour < 6 or dt.hour >= 22 else 0.0,
            'hour_sin': np.sin(2 * np.pi * dt.hour / 24),
            'hour_cos': np.cos(2 * np.pi * dt.hour / 24),
            'day_sin': np.sin(2 * np.pi * dt.weekday() / 7),
            'day_cos': np.cos(2 * np.pi * dt.weekday() / 7),
        }


        with self.lock:
            hour = dt.hour
            day_of_week = dt.weekday()

            if hour in self.time_window_stats and day_of_week in self.time_window_stats[hour]:
                historical_latencies = list(self.time_window_stats[hour][day_of_week])
                if historical_latencies:
                    features['historical_avg_latency_same_hour_day'] = np.mean(historical_latencies[-30:])
                    features['historical_std_latency_same_hour_day'] = np.std(historical_latencies[-30:])      
                else:
                    features['historical_avg_latency_same_hour_day'] = 0.0
                    features['historical_std_latency_same_hour_day'] = 0.0
            else:
                features['historical_avg_latency_same_hour_day'] = 0.0
                features['historical_std_latency_same_hour_day'] = 0.0

        return features

    def get_resource_competition_features(self, node: str, current_time: Optional[float] = None) -> Dict[str, float]:
        
        if current_time is None:
            current_time = time.time()

        features = {
            'concurrent_queries_on_node': 0.0,
            'avg_query_interval_1min': 0.0,
            'query_burst_score': 0.0,
        }

        with self.lock:

            features['concurrent_queries_on_node'] = float(self.concurrent_queries.get(node, 0))


            if node in self.node_queries:
                one_min_ago = current_time - 60
                recent_queries = [q[0] for q in self.node_queries[node] if q[0] > one_min_ago]

                if len(recent_queries) > 1:
                    intervals = [recent_queries[i] - recent_queries[i-1]
                               for i in range(1, len(recent_queries))]
                    features['avg_query_interval_1min'] = np.mean(intervals)


                    if len(intervals) > 2:
                        features['query_burst_score'] = np.std(intervals)

        return features

    def get_query_similarity_features(self, query_type: str, node: str) -> Dict[str, float]:
        
        pattern_key = f"{query_type}_{node}"

        features = {
            'similar_query_count': 0.0,
            'similar_query_avg_latency': 0.0,
        }

        with self.lock:
            if pattern_key in self.query_patterns:
                pattern_stats = self.query_patterns[pattern_key]
                features['similar_query_count'] = float(pattern_stats['count'])
                if pattern_stats['count'] > 0:
                    features['similar_query_avg_latency'] = (
                        pattern_stats['total_latency'] / pattern_stats['count']
                    )

        return features


class OptimizedFeatureEngineer:
    

    def __init__(self, enable_history: bool = True):
        self.enable_history = enable_history
        self.history_tracker = OptimizedQueryHistoryTracker() if enable_history else None


        self._sql_parse_cache = {}


        self.feature_names = self._build_feature_names()


        self.feature_stats = defaultdict(lambda: {'min': float('inf'), 'max': float('-inf'),
                                                   'sum': 0.0, 'count': 0})

    def _build_feature_names(self) -> List[str]:
        
        base_features = [

            'q_type_pull', 'q_type_simple_agg', 'q_type_complex_calc',
            'num_measurements', 'time_range_hours', 'num_filter_conditions',
            'has_group_by', 'has_limit', 'has_wildcard_path',

            'plan_tree_depth', 'plan_node_count', 'estimated_points_scanned',
            'estimated_transfer_mb', 'fraction_steps_cloud', 'fraction_steps_edge',
            'parallel_tasks', 'has_udf_ops',

            'avg_cpu_utilization', 'min_memory_available_mb', 'network_latency_ms',
            'network_bandwidth_mbps', 'iotdb_active_connections', 'iotdb_compaction_ongoing',
            'container_cpu_limit', 'container_memory_limit_mb', 'container_network_mode',

            'scan_density', 'query_complexity', 'load_pressure'
        ]

        if self.enable_history:

            history_features = [

                'avg_latency_last_5_queries_on_node', 'max_latency_last_5_queries_on_node',
                'min_latency_last_5_queries_on_node',
                'query_count_last_1_min_on_node', 'query_count_last_5_min_on_node',
                'query_count_last_10_min_on_node',
                'avg_cpu_last_1_min_on_node', 'avg_memory_last_1_min_on_node',
                'node_load_trend', 'node_load_volatility', 'node_saturation_score',

                'avg_latency_for_q_type', 'p50_latency_for_q_type',
                'p95_latency_for_q_type', 'p99_latency_for_q_type',
                'std_latency_for_q_type', 'cv_latency_for_q_type',

                'hour_of_day', 'day_of_week', 'day_of_month',
                'is_weekend', 'is_business_hours', 'is_peak_hours', 'is_night',
                'hour_sin', 'hour_cos', 'day_sin', 'day_cos',
                'historical_avg_latency_same_hour_day', 'historical_std_latency_same_hour_day',

                'concurrent_queries_on_node', 'avg_query_interval_1min', 'query_burst_score',

                'similar_query_count', 'similar_query_avg_latency',

                'time_load_interaction', 'node_query_complexity_interaction',
                'cpu_memory_interaction', 'saturation_complexity_interaction',
                'volatility_trend_interaction'
            ]
            base_features.extend(history_features)


        base_features.extend(['heuristic_cost', 'heuristic_energy'])

        return base_features

    def get_feature_names(self) -> List[str]:
        return self.feature_names

    @lru_cache(maxsize=CACHE_SIZE)
    def _parse_sql_cached(self, sql: str):
        
        try:
            return sqlglot.parse_one(sql, read='mysql')
        except Exception as e:
            logger.warning(f"SQL parse failed: {e}")
            return None

    def extract_static_query_features(self, sql: str, devices: List[str],
                                     measurements: List[str]) -> Dict[str, float]:
        
        features = {
            'q_type_pull': 0.0, 'q_type_simple_agg': 0.0, 'q_type_complex_calc': 0.0,
            'num_measurements': 0.0, 'time_range_hours': 0.0, 'num_filter_conditions': 0.0,
            'has_group_by': 0.0, 'has_limit': 0.0, 'has_wildcard_path': 0.0
        }


        parsed_sql = self._parse_sql_cached(sql)

        if parsed_sql is None:

            features['num_measurements'] = float(len(measurements) if measurements else AVG_SENSORS_PER_DEVICE)
            features['has_wildcard_path'] = 1.0 if any('*' in d for d in devices) else 0.0


            sql_upper = sql.upper()
            if 'GROUP BY' in sql_upper:
                features['q_type_complex_calc'] = 1.0
                features['has_group_by'] = 1.0
            elif any(kw in sql_upper for kw in ['AVG', 'SUM', 'COUNT', 'MAX', 'MIN']):
                features['q_type_simple_agg'] = 1.0
            else:
                features['q_type_pull'] = 1.0

            return features


        has_agg = self._sql_has_aggregation(parsed_sql)
        has_group_by = self._sql_has_group_by(parsed_sql)
        features['q_type_pull'] = 1.0 if not has_agg else 0.0
        features['q_type_simple_agg'] = 1.0 if has_agg and not has_group_by else 0.0
        features['q_type_complex_calc'] = 1.0 if has_group_by else 0.0


        features['num_measurements'] = float(len(measurements) if measurements else AVG_SENSORS_PER_DEVICE)
        features['time_range_hours'] = self._sql_get_time_range_hours(parsed_sql)
        features['num_filter_conditions'] = self._sql_get_filter_count(parsed_sql)
        features['has_group_by'] = 1.0 if has_group_by else 0.0
        features['has_limit'] = 1.0 if parsed_sql.find(exp.Limit) is not None else 0.0
        features['has_wildcard_path'] = 1.0 if any('*' in d for d in devices) else 0.0

        return features

    def extract_plan_features(self, steps: List[Dict[str, Any]], static_features: Dict[str, float],
                             devices: List[str]) -> Dict[str, float]:
        
        features = {name: 0.0 for name in [
            'plan_tree_depth', 'plan_node_count', 'estimated_points_scanned',
            'estimated_transfer_mb', 'fraction_steps_cloud', 'fraction_steps_edge',
            'parallel_tasks', 'has_udf_ops'
        ]}

        num_steps = len(steps)
        if num_steps == 0:
            return features

        features['plan_tree_depth'] = float(num_steps)
        features['plan_node_count'] = float(num_steps)


        points_scanned = self._estimate_points_scanned(static_features, devices)
        features['estimated_points_scanned'] = points_scanned
        features['estimated_transfer_mb'] = points_scanned * 16 / (1024 * 1024)


        cloud_steps = sum(1 for s in steps if s.get("location") == "cloud")
        features['fraction_steps_cloud'] = cloud_steps / num_steps
        features['fraction_steps_edge'] = (num_steps - cloud_steps) / num_steps


        edge_locations = {s.get("location") for s in steps if "edge" in s.get("location", "")}
        features['parallel_tasks'] = float(len(edge_locations)) if edge_locations else 1.0
        features['has_udf_ops'] = 0.0

        return features

    def extract_env_features(self, involved_nodes: List[str], system_metrics: Dict[str, Any]) -> Dict[str, float]:
        
        features = {
            'avg_cpu_utilization': 0.0, 'min_memory_available_mb': 0.0,
            'network_latency_ms': 0.0, 'network_bandwidth_mbps': 0.0,
            'iotdb_active_connections': 0.0, 'iotdb_compaction_ongoing': 0.0,
            'container_cpu_limit': 0.0, 'container_memory_limit_mb': 0.0,
            'container_network_mode': 0.0
        }

        if not involved_nodes:
            return features

        node_cpus = [float(system_metrics.get(f"{node}_cpu_utilization",
                                              system_metrics.get("cpu_utilization", 0.0)))
                     for node in involved_nodes]
        node_mems = [float(system_metrics.get(f"{node}_memory_available_mb",
                                              system_metrics.get("memory_available_mb", 0.0)))
                     for node in involved_nodes]

        features['avg_cpu_utilization'] = np.mean(node_cpus) if node_cpus else 0.0
        features['min_memory_available_mb'] = np.min(node_mems) if node_mems else 0.0

        features['network_latency_ms'] = float(system_metrics.get('network_latency_ms', 50.0))
        features['network_bandwidth_mbps'] = float(system_metrics.get('network_bandwidth_mbps', 100.0))
        features['iotdb_active_connections'] = float(system_metrics.get('iotdb_active_connections', 10.0))
        features['iotdb_compaction_ongoing'] = float(system_metrics.get('iotdb_compaction_ongoing', 0.0))
        features['container_cpu_limit'] = float(system_metrics.get('container_cpu_limit', 1.0))
        features['container_memory_limit_mb'] = float(system_metrics.get('container_memory_limit_mb', 2048.0))
        features['container_network_mode'] = float(system_metrics.get('container_network_mode', 0.0))

        return features

    def extract_history_features(self, node: str, query_type: str,
                                timestamp: Optional[float] = None) -> Dict[str, float]:
        
        if not self.enable_history or not self.history_tracker:
            return {}

        features = {}


        node_features = self.history_tracker.get_node_history_features(node, timestamp)
        features.update(node_features)


        type_features = self.history_tracker.get_query_type_performance_features(query_type)

        for key, value in type_features.items():
            simplified_key = key.replace(f'_{query_type}', '')
            features[simplified_key] = value


        temporal_features = self.history_tracker.get_temporal_features(timestamp)
        features.update(temporal_features)


        competition_features = self.history_tracker.get_resource_competition_features(node, timestamp)
        features.update(competition_features)


        similarity_features = self.history_tracker.get_query_similarity_features(query_type, node)
        features.update(similarity_features)

        return features

    def extract_interaction_features(self, static_feats: Dict, plan_feats: Dict,
                                    env_feats: Dict, history_feats: Dict) -> Dict[str, float]:
        
        features = {}


        time_range = max(static_feats.get('time_range_hours', 1.0), 0.001)
        features['scan_density'] = plan_feats.get('estimated_points_scanned', 0) / time_range
        features['query_complexity'] = (static_feats.get('num_measurements', 0) *
                                       (static_feats.get('num_filter_conditions', 0) + 1))
        features['load_pressure'] = (env_feats.get('avg_cpu_utilization', 0) *
                                    plan_feats.get('estimated_points_scanned', 0))

        if self.enable_history and history_feats:

            features['time_load_interaction'] = (history_feats.get('hour_of_day', 0) *
                                                env_feats.get('avg_cpu_utilization', 0))


            features['node_query_complexity_interaction'] = (
                history_feats.get('query_count_last_1_min_on_node', 0) * features['query_complexity']
            )


            cpu = env_feats.get('avg_cpu_utilization', 0)
            memory = env_feats.get('min_memory_available_mb', 0)
            features['cpu_memory_interaction'] = cpu * (10000 - memory) / 10000.0       


            saturation = history_feats.get('node_saturation_score', 0)
            features['saturation_complexity_interaction'] = saturation * features['query_complexity']


            volatility = history_feats.get('node_load_volatility', 0)
            trend = history_feats.get('node_load_trend', 0)
            features['volatility_trend_interaction'] = volatility * abs(trend)

        return features

    def compose_feature_vector(self, static_feats: Dict, plan_feats: Dict, env_feats: Dict,
                              history_feats: Optional[Dict] = None) -> List[float]:
        
        all_features = {**static_feats, **plan_feats, **env_feats}

        if self.enable_history and history_feats:
            all_features.update(history_feats)
            interaction_feats = self.extract_interaction_features(
                static_feats, plan_feats, env_feats, history_feats
            )
            all_features.update(interaction_feats)
        else:

            basic_interaction = {
                'scan_density': plan_feats.get('estimated_points_scanned', 0) /
                               max(static_feats.get('time_range_hours', 1.0), 0.001),
                'query_complexity': static_feats.get('num_measurements', 0) *
                                  (static_feats.get('num_filter_conditions', 0) + 1),
                'load_pressure': env_feats.get('avg_cpu_utilization', 0) *
                               plan_feats.get('estimated_points_scanned', 0)
            }
            all_features.update(basic_interaction)


        est_mb = float(plan_feats.get('estimated_transfer_mb', 0.0))
        frac_cloud = float(plan_feats.get('fraction_steps_cloud', 0.0))
        frac_edge = float(plan_feats.get('fraction_steps_edge', 0.0))
        cpu = float(env_feats.get('avg_cpu_utilization', 0.0))

        transfer_cost_cloud = est_mb * CLOUD_TRANSFER_COST_PER_MB * frac_cloud
        transfer_cost_edge = est_mb * EDGE_TRANSFER_COST_PER_MB * frac_edge
        compute_cost_cloud = (cpu / 100.0) * CLOUD_COMPUTE_COST_UNIT * frac_cloud
        compute_cost_edge = (cpu / 100.0) * EDGE_COMPUTE_COST_UNIT * frac_edge
        all_features['heuristic_cost'] = transfer_cost_cloud + transfer_cost_edge + compute_cost_cloud + compute_cost_edge

        energy_cloud = (cpu / 100.0) * POWER_COEFF_CLOUD * frac_cloud + est_mb * 1e-4 * frac_cloud
        energy_edge = (cpu / 100.0) * POWER_COEFF_EDGE * frac_edge + est_mb * 5e-5 * frac_edge
        all_features['heuristic_energy'] = energy_cloud + energy_edge


        feature_vector = []
        for name in self.feature_names:
            value = all_features.get(name, 0.0)
            feature_vector.append(value)


            self._update_feature_stats(name, value)

        return feature_vector

    def _update_feature_stats(self, feature_name: str, value: float):
        
        stats = self.feature_stats[feature_name]
        stats['min'] = min(stats['min'], value)
        stats['max'] = max(stats['max'], value)
        stats['sum'] += value
        stats['count'] += 1

    def detect_anomalies(self, feature_vector: List[float], threshold: float = 3.0) -> List[int]:
        
        anomalies = []
        for idx, (name, value) in enumerate(zip(self.feature_names, feature_vector)):
            stats = self.feature_stats[name]
            if stats['count'] < 10:           
                continue

            mean = stats['sum'] / stats['count']

            if abs(value - mean) > threshold * abs(mean) and mean != 0:
                anomalies.append(idx)

        return anomalies

    def record_query_execution(self, query_info: Dict[str, Any], batch: bool = False):
        
        if self.enable_history and self.history_tracker:
            self.history_tracker.record_query(query_info, batch=batch)

    def get_query_type_from_features(self, static_features: Dict[str, float]) -> str:
        
        if static_features.get('q_type_complex_calc', 0) > 0:
            return 'complex_calc'
        elif static_features.get('q_type_simple_agg', 0) > 0:
            return 'simple_agg'
        else:
            return 'pull'


    def _sql_has_aggregation(self, parsed: sqlglot.exp) -> bool:
        return any(isinstance(node, exp.AggFunc) for node in parsed.find_all(exp.Func))

    def _sql_has_group_by(self, parsed: sqlglot.exp) -> bool:
        return parsed.find(exp.Group) is not None

    def _sql_get_filter_count(self, parsed: sqlglot.exp) -> float:
        where_clause = parsed.find(exp.Where)
        if not where_clause:
            return 0.0
        return float(len(list(where_clause.find_all(exp.And))) +
                    len(list(where_clause.find_all(exp.Or))) + 1)

    def _sql_get_time_range_hours(self, parsed: sqlglot.exp) -> float:
        text = str(parsed.find(exp.Where)).lower() if parsed.find(exp.Where) else ""
        match = re.search(r"now\(\)\s*-\s*(\d+)([dhms])", text)
        if match:
            value, unit = int(match.group(1)), match.group(2)
            if unit == 'd': return value * 24.0
            if unit == 'h': return float(value)
            if unit == 'm': return value / 60.0
            if unit == 's': return value / 3600.0
        return 24.0

    def _estimate_points_scanned(self, static_features: Dict[str, float], devices: List[str]) -> float:
        num_devices = float(len(devices) if devices else 1)
        num_sensors = static_features.get('num_measurements', AVG_SENSORS_PER_DEVICE)
        time_range_h = static_features.get('time_range_hours', 1.0)

        if static_features.get('has_wildcard_path', 0.0) > 0:
            num_devices *= DEVICE_WILDCARD_MULTIPLIER

        points = num_devices * num_sensors * time_range_h * AVG_POINTS_PER_HOUR_PER_SENSOR
        return float(max(1.0, points))

    def save_history_state(self, filepath: str):
        
        if self.enable_history and self.history_tracker:

            if self.history_tracker._batch_buffer:
                self.history_tracker._flush_batch()

            state = {
                'node_queries': {k: list(v) for k, v in self.history_tracker.node_queries.items()},
                'node_recent_latencies': {k: list(v) for k, v in self.history_tracker.node_recent_latencies.items()},
                'query_type_history': {k: list(v) for k, v in self.history_tracker.query_type_history.items()},
                'global_query_history': list(self.history_tracker.global_query_history),
                'query_patterns': dict(self.history_tracker.query_patterns),
                'feature_stats': dict(self.feature_stats),
                'time_window_stats': {
                    str(h): {str(d): list(v) for d, v in days.items()}
                    for h, days in self.history_tracker.time_window_stats.items()
                }
            }
            with open(filepath, 'w') as f:
                json.dump(state, f, indent=2)
            logger.info(f"Saved history state to {filepath}")

    def load_history_state(self, filepath: str):
        
        if self.enable_history and self.history_tracker:
            try:
                with open(filepath, 'r') as f:
                    state = json.load(f)


                for k, v in state.get('node_queries', {}).items():
                    self.history_tracker.node_queries[k] = deque(v, maxlen=HISTORY_WINDOW_SIZE)

                for k, v in state.get('node_recent_latencies', {}).items():
                    self.history_tracker.node_recent_latencies[k] = deque(v, maxlen=20)

                for k, v in state.get('query_type_history', {}).items():
                    self.history_tracker.query_type_history[k] = deque(v)

                self.history_tracker.global_query_history = deque(
                    state.get('global_query_history', []), maxlen=HISTORY_WINDOW_SIZE
                )

                self.history_tracker.query_patterns = defaultdict(
                    lambda: {'count': 0, 'total_latency': 0.0},
                    state.get('query_patterns', {})
                )

                self.feature_stats = defaultdict(
                    lambda: {'min': float('inf'), 'max': float('-inf'), 'sum': 0.0, 'count': 0},
                    state.get('feature_stats', {})
                )


                for h, days in state.get('time_window_stats', {}).items():
                    for d, latencies in days.items():
                        self.history_tracker.time_window_stats[int(h)][int(d)] = deque(latencies, maxlen=50)

                logger.info(f"Successfully loaded history state from {filepath}")
            except Exception as e:
                logger.error(f"Failed to load history state: {e}")

