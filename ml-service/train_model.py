import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split, StratifiedKFold, KFold
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, r2_score
import joblib
import json
from typing import List, Tuple
import time
import warnings
import logging
import os
from iotdb.Session import Session
import shutil


try:
    import lightgbm as lgb
    LGBM_AVAILABLE = True
except ImportError:
    LGBM_AVAILABLE = False
try:
    import optuna
    OPTUNA_AVAILABLE = True
except ImportError:
    optuna = None
    OPTUNA_AVAILABLE = False


warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)





class TrainingConfig:
    MAX_LOG_EXAMPLES = int(os.getenv('MAX_LOG_EXAMPLES', '10000'))
    OPTUNA_TRIALS = int(os.getenv('OPTUNA_TRIALS', '30'))
    TEST_SET_SIZE = float(os.getenv('TEST_SET_SIZE', '0.2'))
    EARLY_STOPPING_ROUNDS = int(os.getenv('EARLY_STOPPING_ROUNDS', '80'))
    TARGET_DOMAIN = os.getenv('TARGET_DOMAIN', 'edge').strip().lower()
    SAMPLE_WEIGHT_POSITIVE = float(os.getenv('SAMPLE_WEIGHT_POSITIVE', '2.5'))
    SAMPLE_WEIGHT_NEGATIVE = float(os.getenv('SAMPLE_WEIGHT_NEGATIVE', '1.0'))

    INCREMENTAL_ENABLE = os.getenv('INCREMENTAL_ENABLE', '0').lower() in ('1','true','yes')
    INCREMENTAL_MAX_ROUNDS = int(os.getenv('INCREMENTAL_MAX_ROUNDS', '100'))
    INCREMENTAL_VAL_SPLIT = float(os.getenv('INCREMENTAL_VAL_SPLIT', '0.1'))

    CV_FOLDS = int(os.getenv('CV_FOLDS', '3'))

    TUNE_SUBSAMPLE = int(os.getenv('TUNE_SUBSAMPLE', '0'))  
    OPTUNA_TIMEOUT_S = int(os.getenv('OPTUNA_TIMEOUT_S', '0'))  
    N_ESTIMATORS_MIN = int(os.getenv('N_ESTIMATORS_MIN', '200'))
    N_ESTIMATORS_MAX = int(os.getenv('N_ESTIMATORS_MAX', '800'))
    LGBM_N_JOBS = int(os.getenv('LGBM_N_JOBS', '-1'))
    PRUNER_STARTUP_TRIALS = int(os.getenv('PRUNER_STARTUP_TRIALS', '3'))
    PRUNER_WARMUP_STEPS = int(os.getenv('PRUNER_WARMUP_STEPS', '1'))
    FAST_TRAIN = os.getenv('FAST_TRAIN', '0').lower() in ('1','true','yes')
    LOG_EVAL_PERIOD = int(os.getenv('LOG_EVAL_PERIOD', '50'))
    OPTUNA_VERBOSE = os.getenv('OPTUNA_VERBOSE', '0').lower() in ('1','true','yes')

    OPTUNA_TIMEOUT_S = int(os.getenv('OPTUNA_TIMEOUT_S', '600'))

    TUNE_SUBSAMPLE = int(os.getenv('TUNE_SUBSAMPLE', '8000'))
    
    BALANCE_EDGE_CLOUD = os.getenv('BALANCE_EDGE_CLOUD', '1').lower() in ('1','true','yes')
    EDGE_CLOUD_MAX_PER_CLASS = int(os.getenv('EDGE_CLOUD_MAX_PER_CLASS', '4000'))
    UPSAMPLE_QUERY_TYPE_MIN = int(os.getenv('UPSAMPLE_QUERY_TYPE_MIN', '500'))
    UPSAMPLE_DEVICE_MIN = int(os.getenv('UPSAMPLE_DEVICE_MIN', '200'))
    UPSAMPLE_LIMIT_FACTOR = float(os.getenv('UPSAMPLE_LIMIT_FACTOR', '1.3'))
   
    QUANTILE_ENABLE = os.getenv('QUANTILE_ENABLE', '0').lower() in ('1','true','yes')
    QUANTILE_ALPHA = float(os.getenv('QUANTILE_ALPHA', '0.9'))
    MONOTONE_ENABLE = os.getenv('MONOTONE_ENABLE', '0').lower() in ('1','true','yes')
  



def build_feature_lists() -> Tuple[List[str], List[str]]:
    """定义数值特征和分类特征列表 - 增强版包含历史特征"""
    numeric_features = [
        'num_measurements', 'time_range_hours', 'num_filter_conditions',
        'plan_tree_depth', 'plan_node_count', 'estimated_points_scanned', 'estimated_transfer_mb',
        'fraction_steps_cloud', 'fraction_steps_edge', 'parallel_tasks',
        'avg_cpu_utilization', 'min_memory_available_mb', 'network_latency_ms', 'network_bandwidth_mbps',
        'iotdb_active_connections', 'container_cpu_limit', 'container_memory_limit_mb',
        'scan_density', 'query_complexity', 'load_pressure',
        'avg_latency_last_5_queries_on_node', 'max_latency_last_5_queries_on_node',
        'query_count_last_1_min_on_node', 'query_count_last_5_min_on_node',
        'avg_cpu_last_1_min_on_node', 'avg_memory_last_1_min_on_node',
        'node_load_trend',
        'avg_latency_for_q_type', 'p50_latency_for_q_type',
        'p95_latency_for_q_type', 'std_latency_for_q_type',
        'hour_of_day', 'day_of_week',
        'hour_sin', 'hour_cos', 'day_sin', 'day_cos',
        'historical_avg_latency_same_hour_day',
        'time_load_interaction', 'node_query_complexity_interaction'
    ]
    categorical_features = [
        'q_type_pull', 'q_type_simple_agg', 'q_type_complex_calc',
        'has_group_by', 'has_limit', 'has_wildcard_path', 'has_udf_ops',
        'iotdb_compaction_ongoing', 'container_network_mode', 'domain_is_edge',
        'edge_id',
        'is_weekend', 'is_business_hours'
    ]
    return numeric_features, categorical_features


def _connect_iotdb_for_training() -> Session:
    try:
        iotdb_host = os.getenv('IOTDB_HOST', 'iotdb-cloud')
        iotdb_port = int(os.getenv('IOTDB_PORT', '6667'))
        session = Session(iotdb_host, iotdb_port, 'root', 'root')
        session.open(False)
        logger.info(f"Training connected to IoTDB at {iotdb_host}:{iotdb_port}")
        return session
    except Exception as e:
        logger.error(f"IoTDB connection failed for training: {e}")
        return None

def fetch_performance_logs(session: Session, max_examples: int) -> pd.DataFrame:
    perf_root = os.getenv('PERF_LOG_ROOT', 'root.performance.logs.query_logs')
    log_days = int(os.getenv('PERF_LOG_DAYS', '10'))
    query_columns = ["actual_latency_s", "actual_cost", "actual_energy", 
                    "static_features_json", "plan_features_json", "env_features_json",
                    "history_features_json", "timestamp", "node", "query_type"]
    sql = f"SELECT * FROM {perf_root} WHERE time > now() - {log_days}d ORDER BY time DESC LIMIT {max_examples}"
    def _normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
        if df is None or df.empty: return df
        rename_map = {col: str(col).split('.')[-1].strip('"') for col in list(df.columns)}
        df = df.rename(columns=rename_map)
        for jc in ["static_features_json", "plan_features_json", "env_features_json", "history_features_json"]:
            if jc in df.columns: 
                df[jc] = df[jc].apply(lambda v: v.decode('utf-8') if isinstance(v, (bytes, bytearray)) else v)
        return df
    try:
        ds = session.execute_query_statement(sql)
        df = ds.todf()
        try:
            if hasattr(ds, 'close_operation_handle'): ds.close_operation_handle()
            elif hasattr(ds, 'close'): ds.close()
        except Exception: pass
        if df is None or df.empty:
            logger.warning("No performance logs found in the specified time range.")
            return pd.DataFrame()
        df = _normalize_columns(df)
        return df
    except Exception as e:
        logger.error(f"Failed to fetch performance logs: {e}")
        return pd.DataFrame()


def transform_logs_to_features(df: pd.DataFrame, numeric_features: List[str], categorical_features: List[str]) -> Tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    if df.empty: return pd.DataFrame(), pd.DataFrame(), pd.Series()
    y = df[['actual_latency_s', 'actual_cost', 'actual_energy']].astype(float)
    y.columns = ['latency', 'cost', 'energy']
    def safe_json_loads(s):
        try: return json.loads(s) if isinstance(s, str) else {}
        except (json.JSONDecodeError, TypeError): return {}

    static_df = pd.json_normalize(df['static_features_json'].fillna('{}').apply(safe_json_loads))
    plan_df = pd.json_normalize(df['plan_features_json'].fillna('{}').apply(safe_json_loads))
    env_df = pd.json_normalize(df['env_features_json'].fillna('{}').apply(safe_json_loads))
    
    history_df = pd.DataFrame()
    if 'history_features_json' in df.columns:
        history_df = pd.json_normalize(df['history_features_json'].fillna('{}').apply(safe_json_loads))
    
    X = pd.concat([static_df, plan_df, env_df, history_df], axis=1)

    X['scan_density'] = X.get('estimated_points_scanned', 0) / (X['time_range_hours'].replace(0, 1) if 'time_range_hours' in X.columns else 1)
    X['query_complexity'] = X.get('num_measurements', 0) * (X.get('num_filter_conditions', 0) + 1)
    X['load_pressure'] = X.get('avg_cpu_utilization', 0) * X.get('estimated_points_scanned', 0)
    
    if 'hour_of_day' in X.columns:
        X['time_load_interaction'] = X.get('hour_of_day', 0) * X.get('avg_cpu_utilization', 0)
        X['node_query_complexity_interaction'] = X.get('query_count_last_1_min_on_node', 0) * X['query_complexity']
    
    for col in numeric_features + categorical_features:
        if col not in X.columns:
            X[col] = 0 if col in numeric_features else 'missing'

    for col in numeric_features:
        X[col] = pd.to_numeric(X[col], errors='coerce').fillna(0)
    for col in categorical_features:
        X[col] = X[col].astype(str).fillna('missing').astype('category')

    def _is_edge(v: str) -> bool:
        s = str(v).strip().lower()
        return s in ("edge", "1", "true", "yes")
    domain_label = X['domain_is_edge'].astype(str).apply(lambda v: 'edge' if _is_edge(v) else 'cloud')

    try:
        if len(X) > 1000:
            df_all = X.copy()
            df_all['__label__'] = domain_label.values
            df_all['__latency__'] = y['latency'].values
            df_all['__cost__'] = y['cost'].values
            df_all['__energy__'] = y['energy'].values
            q_type_cols = [c for c in df_all.columns if str(c).startswith('q_type_')]
            device_col = 'device_id' if 'device_id' in df_all.columns else None
            if TrainingConfig.BALANCE_EDGE_CLOUD:
                parts = []
                for cls in ('edge', 'cloud'):
                    sub = df_all[df_all['__label__'] == cls]
                    if len(sub) > TrainingConfig.EDGE_CLOUD_MAX_PER_CLASS:
                        parts.append(sub.sample(TrainingConfig.EDGE_CLOUD_MAX_PER_CLASS, random_state=42))
                    else:
                        parts.append(sub)
                df_all = pd.concat(parts, axis=0)
            if q_type_cols:
                for qc in q_type_cols:
                    try:
                        pos = df_all[df_all[qc].astype(str) == '1']
                        if 0 < len(pos) < TrainingConfig.UPSAMPLE_QUERY_TYPE_MIN:
                            need = min(
                                int(TrainingConfig.UPSAMPLE_QUERY_TYPE_MIN - len(pos)),
                                int(len(pos) * max(0.0, (TrainingConfig.UPSAMPLE_LIMIT_FACTOR - 1.0)))
                            )
                            if need > 0 and len(pos) > 0:
                                df_all = pd.concat([df_all, pos.sample(need, replace=True, random_state=42)], axis=0)
                    except Exception:
                        continue
            if device_col and device_col in df_all.columns:
                vc = df_all[device_col].value_counts()
                rare_devices = [d for d, cnt in vc.items() if 0 < cnt < TrainingConfig.UPSAMPLE_DEVICE_MIN]
                for d in rare_devices:
                    sub = df_all[df_all[device_col] == d]
                    need = min(
                        int(TrainingConfig.UPSAMPLE_DEVICE_MIN - len(sub)),
                        int(len(sub) * max(0.0, (TrainingConfig.UPSAMPLE_LIMIT_FACTOR - 1.0)))
                    )
                    if need > 0 and len(sub) > 0:
                        df_all = pd.concat([df_all, sub.sample(need, replace=True, random_state=42)], axis=0)
            y = df_all[['__latency__', '__cost__', '__energy__']].rename(columns={
                '__latency__': 'latency', '__cost__': 'cost', '__energy__': 'energy'
            }).astype(float)
            X = df_all.drop(columns=['__label__', '__latency__', '__cost__', '__energy__'], errors='ignore')
            domain_label = df_all['__label__']
            for col in numeric_features:
                if col in X.columns:
                    X[col] = pd.to_numeric(X[col], errors='coerce').fillna(0)
            for col in categorical_features:
                if col in X.columns:
                    X[col] = X[col].astype(str).fillna('missing').astype('category')
    except Exception:
        pass

    logger.info(f"Successfully transformed {len(df)} logs into features.")
    return X[numeric_features + categorical_features], y, domain_label

class MultiTargetLGBM:
    def __init__(self, models: List): self.models = models
    def predict(self, X: pd.DataFrame) -> np.ndarray:
        preds = [m.predict(X) for m in self.models]
        return np.vstack(preds).T

def _objective_optuna_cv(trial, X_train_full, y_train_full, sample_weight_full, stratify_labels_full):
    if TrainingConfig.TUNE_SUBSAMPLE and TrainingConfig.TUNE_SUBSAMPLE > 0:
        import numpy as _np
        n = min(TrainingConfig.TUNE_SUBSAMPLE, len(X_train_full))
        idx = _np.random.RandomState(42).choice(len(X_train_full), size=n, replace=False)
        Xf = X_train_full.iloc[idx]
        yf = y_train_full[idx]
        wf = sample_weight_full[idx]
        sf = stratify_labels_full[idx]
    else:
        Xf, yf, wf, sf = X_train_full, y_train_full, sample_weight_full, stratify_labels_full
    try:
        y0 = np.asarray(yf[:, 0], dtype=np.float64)
    except Exception:
        return float(1e12)
    valid_rows = np.isfinite(y0)
    if not bool(valid_rows.all()):
        try:
            Xf = Xf.iloc[valid_rows]
            yf = yf[valid_rows]
            wf = wf[valid_rows]
            sf = sf[valid_rows]
            y0 = y0[valid_rows]
        except Exception:
            return float(1e12)
    if len(Xf) < max(2, min(TrainingConfig.CV_FOLDS, len(Xf))):
        return float(1e12)
    objective = "quantile" if TrainingConfig.QUANTILE_ENABLE else "regression_l1"
    metric = "quantile" if TrainingConfig.QUANTILE_ENABLE else "l1"
    params = {
        "objective": objective, "metric": metric, "random_state": 42,
        "n_jobs": TrainingConfig.LGBM_N_JOBS, "verbosity": -1,
        "alpha": (TrainingConfig.QUANTILE_ALPHA if TrainingConfig.QUANTILE_ENABLE else None),
        "n_estimators": trial.suggest_int("n_estimators", max(200, TrainingConfig.N_ESTIMATORS_MIN), min(900, TrainingConfig.N_ESTIMATORS_MAX)),
        "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.1, log=True),
        "max_depth": trial.suggest_int("max_depth", 4, 10),
        "num_leaves": trial.suggest_int("num_leaves", 24, 96),
        "subsample": trial.suggest_float("subsample", 0.7, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.6, 1.0),
        "reg_alpha": trial.suggest_float("reg_alpha", 1e-8, 5.0, log=True),
        "reg_lambda": trial.suggest_float("reg_lambda", 1e-8, 5.0, log=True),
    }
    if TrainingConfig.MONOTONE_ENABLE:
        try:
            pos_names = {
                'estimated_points_scanned','io_read_mb_s','avg_cpu_utilization',
                'query_count_last_1_min_on_node','network_latency_ms','plan_tree_depth'
            }
            params["monotone_constraints"] = [1 if c in pos_names else 0 for c in Xf.columns]
        except Exception:
            pass
    try:
        import numpy as _np
        labels = _np.asarray(sf)
        unique, counts = _np.unique(labels, return_counts=True)
        can_stratify = (len(unique) >= 2) and (counts.min() >= max(2, min(TrainingConfig.CV_FOLDS, len(Xf))))
    except Exception:
        can_stratify = False
    if can_stratify:
        cv = StratifiedKFold(n_splits=min(TrainingConfig.CV_FOLDS, counts.min()), shuffle=True, random_state=42)
    else:
        n_splits_eff = max(2, min(TrainingConfig.CV_FOLDS, len(Xf)))
        cv = KFold(n_splits=n_splits_eff, shuffle=True, random_state=42)
    fold_errors = []
    y_target = y0

    for _fold_idx, (train_index, val_index) in enumerate(cv.split(Xf, sf)):
        X_train, X_val = Xf.iloc[train_index], Xf.iloc[val_index]
        y_train, y_val = y_target[train_index], y_target[val_index]
        weight_train = wf[train_index]
        cat_feats = [c for c in Xf.columns if str(Xf[c].dtype) == 'category']
        model = lgb.LGBMRegressor(**{k: v for k, v in params.items() if v is not None})
        model.fit(
            X_train, y_train, eval_set=[(X_val, y_val)], eval_metric=metric,
            callbacks=[
                lgb.early_stopping(TrainingConfig.EARLY_STOPPING_ROUNDS, verbose=False),
                lgb.log_evaluation(period=max(1, TrainingConfig.LOG_EVAL_PERIOD))
            ],
            sample_weight=weight_train, categorical_feature=cat_feats
        )
        preds = model.predict(X_val)
        if (not np.isfinite(preds).all()) or (not np.isfinite(y_val).all()):
            fold_errors.append(float(1e12))
        else:
            err = float(np.mean((preds - y_val) ** 2))
            if not np.isfinite(err):
                err = float(1e12)
            fold_errors.append(err)
        try:
            trial.report(float(fold_errors[-1]), step=_fold_idx)
            if trial.should_prune():
                raise optuna.TrialPruned()
        except Exception:
            pass
    mean_err = float(np.mean(fold_errors)) if len(fold_errors) > 0 else float(1e12)
    if not np.isfinite(mean_err):
        mean_err = float(1e12)
    return mean_err


def _train_final_model(X_train_full, y_train_full, best_params, sample_weight_full):
    models = []
    final_params = best_params.copy()
    X_train, X_val, y_train, y_val, sw_train, _ = train_test_split(
        X_train_full, y_train_full, sample_weight_full, test_size=0.1, random_state=42
    )
    cat_feats = [c for c in X_train_full.columns if str(X_train_full[c].dtype) == 'category']
    for t in range(y_train_full.shape[1]):
        logger.info(f"[Final] Training best model for target {t + 1}/{y_train_full.shape[1]}...")
        if TrainingConfig.QUANTILE_ENABLE:
            final_params["objective"] = "quantile"
            final_params["metric"] = "quantile"
            final_params["alpha"] = TrainingConfig.QUANTILE_ALPHA
        else:
            final_params["objective"] = "regression_l1"
            final_params["metric"] = "l1"
            final_params.pop("alpha", None)
        reg = lgb.LGBMRegressor(random_state=42, n_jobs=TrainingConfig.LGBM_N_JOBS, verbosity=-1, **final_params)
        reg.fit(
            X_train, y_train[:, t], eval_set=[(X_val, y_val[:, t])], eval_metric=final_params.get('metric', 'l1'),
            callbacks=[
                lgb.early_stopping(TrainingConfig.EARLY_STOPPING_ROUNDS, verbose=False),
                lgb.log_evaluation(period=max(1, TrainingConfig.LOG_EVAL_PERIOD))
            ],
            sample_weight=sw_train, categorical_feature=cat_feats
        )
        models.append(reg)
    return MultiTargetLGBM(models)


def _incremental_refit(base_model: MultiTargetLGBM, X_full: pd.DataFrame, y_full: np.ndarray, sample_weight_full: np.ndarray) -> MultiTargetLGBM:
    if not TrainingConfig.INCREMENTAL_ENABLE:
        return base_model
    try:
        X_train, X_val, y_train, y_val, sw_train, _ = train_test_split(
            X_full, y_full, sample_weight_full, test_size=TrainingConfig.INCREMENTAL_VAL_SPLIT, random_state=42
        )
        models = []
        for t, old_reg in enumerate(base_model.models):
            params = getattr(old_reg, 'get_params', lambda: {})().copy()
            for k in ('n_jobs', 'verbosity', 'random_state'):
                params.pop(k, None)
            params['n_estimators'] = min(int(params.get('n_estimators', 500)) + TrainingConfig.INCREMENTAL_MAX_ROUNDS, 3000)
            params['learning_rate'] = float(params.get('learning_rate', 0.05))
            new_reg = lgb.LGBMRegressor(random_state=42, n_jobs=-1, verbosity=-1, **params)
            try:
                new_reg.fit(
                    X_train, y_train[:, t], eval_set=[(X_val, y_val[:, t])], eval_metric='l2',
                    callbacks=[lgb.early_stopping(TrainingConfig.EARLY_STOPPING_ROUNDS, verbose=False)],
                    sample_weight=sw_train, categorical_feature='auto', init_model=old_reg
                )
            except TypeError:
                new_reg.fit(
                    X_train, y_train[:, t], eval_set=[(X_val, y_val[:, t])], eval_metric='l2',
                    callbacks=[lgb.early_stopping(TrainingConfig.EARLY_STOPPING_ROUNDS, verbose=False)],
                    sample_weight=sw_train, categorical_feature='auto'
                )
            models.append(new_reg)
        return MultiTargetLGBM(models)
    except Exception as e:
        logger.warning(f"Incremental refit failed, using base model: {e}")
        return base_model


def train_model():
    logger.info("--- Starting Model Training Pipeline ---")
    session = _connect_iotdb_for_training()
    if not session: raise RuntimeError("Could not connect to IoTDB.")
    raw_df = fetch_performance_logs(session, TrainingConfig.MAX_LOG_EXAMPLES)
    session.close()
    if raw_df.empty:
        raise RuntimeError("No training data found.")

    numeric_features, categorical_features = build_feature_lists()
    X, y, stratify_labels = transform_logs_to_features(raw_df, numeric_features, categorical_features)

    logger.info("Applying log transformation to target variables (y).")
   
    try:
        neg_cnt = int((y < 0).sum().sum())
    except Exception:
        neg_cnt = 0
    if neg_cnt > 0:
        logger.warning(f"Found {neg_cnt} negative targets; clipped to 0 before log1p.")
    y_clipped = y.clip(lower=0.0)
    y_transformed = np.log1p(y_clipped)
    try:
        non_finite_mask = ~np.isfinite(y_transformed.values)
        non_finite_cnt = int(non_finite_mask.sum())
    except Exception:
        non_finite_cnt = 0
    if non_finite_cnt > 0:
        logger.warning(f"Found {non_finite_cnt} non-finite log-transformed targets; replacing with 0.")
        y_transformed = pd.DataFrame(
            np.nan_to_num(y_transformed.values, nan=0.0, posinf=0.0, neginf=0.0),
            columns=y.columns,
            index=y.index,
        )

    def get_weight(loc_code):
       
        try:
            s = str(loc_code).strip().lower()
            is_edge = s in ('edge', '1', 'true', 'yes')
        except Exception:
            is_edge = False
        loc = 'edge' if is_edge else 'cloud'
        if TrainingConfig.TARGET_DOMAIN == 'edge' and loc == 'edge': return TrainingConfig.SAMPLE_WEIGHT_POSITIVE
        if TrainingConfig.TARGET_DOMAIN == 'cloud' and loc == 'cloud': return TrainingConfig.SAMPLE_WEIGHT_POSITIVE
        return TrainingConfig.SAMPLE_WEIGHT_NEGATIVE
    sample_weight = stratify_labels.apply(get_weight).to_numpy()
    
    logger.info("Splitting data into training and test sets...")
    X_train, X_test, y_train, y_test, sample_weight_train, _, stratify_labels_train, _ = train_test_split(
        X, y_transformed, sample_weight, stratify_labels,
        test_size=TrainingConfig.TEST_SET_SIZE, random_state=42, stratify=stratify_labels
    )
    
    logger.info("Scaling numeric features using StandardScaler...")
    scaler = StandardScaler()
    X_train_num_scaled = scaler.fit_transform(X_train[numeric_features])
    X_test_num_scaled = scaler.transform(X_test[numeric_features])

    
    X_train_processed = pd.concat([
        pd.DataFrame(X_train_num_scaled, index=X_train.index, columns=numeric_features),
        X_train[categorical_features]
    ], axis=1)
    X_test_processed = pd.concat([
        pd.DataFrame(X_test_num_scaled, index=X_test.index, columns=numeric_features),
        X_test[categorical_features]
    ], axis=1)

    logger.info(f"Data split: Train={X_train.shape[0]}, Test={X_test.shape[0]}")
    logger.info(f"Training with {len(numeric_features)} numeric and {len(categorical_features)} categorical features.")

    if TrainingConfig.FAST_TRAIN:
        logger.info("FAST_TRAIN enabled: skipping Optuna and training with default parameters.")
        best_params = {
            "n_estimators": max(TrainingConfig.N_ESTIMATORS_MIN, min(400, TrainingConfig.N_ESTIMATORS_MAX)),
            "learning_rate": 0.05,
            "max_depth": 8,
            "num_leaves": 63,
            "subsample": 0.8,
            "colsample_bytree": 0.8,
            "reg_alpha": 1e-6,
            "reg_lambda": 1e-6,
        }
        final_model = _train_final_model(X_train_processed, y_train.values, best_params, sample_weight_train)
    elif LGBM_AVAILABLE and OPTUNA_AVAILABLE:
        logger.info("Training model with Bayesian optimization (Optuna) and Stratified Cross-Validation...")
        pruner = optuna.pruners.MedianPruner(
            n_startup_trials=max(0, TrainingConfig.PRUNER_STARTUP_TRIALS),
            n_warmup_steps=max(0, TrainingConfig.PRUNER_WARMUP_STEPS)
        )
        study = optuna.create_study(direction="minimize", pruner=pruner)
        study.optimize(
            lambda trial: _objective_optuna_cv(trial, X_train_processed, y_train.values, sample_weight_train, stratify_labels_train.values),
            n_trials=TrainingConfig.OPTUNA_TRIALS,
            timeout=max(60, TrainingConfig.OPTUNA_TIMEOUT_S),
            gc_after_trial=True,
        )
       
        try:
            best_params = study.best_params
        except Exception:
            logger.warning("Optuna returned no best_params; falling back to defaults")
            best_params = {
                "n_estimators": max(TrainingConfig.N_ESTIMATORS_MIN, min(400, TrainingConfig.N_ESTIMATORS_MAX)),
                "learning_rate": 0.05,
                "max_depth": 8,
                "num_leaves": 63,
                "subsample": 0.8,
                "colsample_bytree": 0.8,
                "reg_alpha": 1e-6,
                "reg_lambda": 1e-6,
            }
        try:
            logger.info(f"Optuna found best params: {study.best_params}, with best CV MSE: {study.best_value:.6f}")
        except Exception:
            pass
        final_model = _train_final_model(X_train_processed, y_train.values, best_params, sample_weight_train)
        
        final_model = _incremental_refit(final_model, X_train_processed, y_train.values, sample_weight_train)
    else:
        raise RuntimeError("LightGBM and Optuna must be available for this script or enable FAST_TRAIN=1.")

    logger.info("Evaluating final model on the test set...")
    pred_test_transformed = final_model.predict(X_test_processed)
    pred_test = np.expm1(pred_test_transformed)
    y_test_original = np.expm1(y_test.values)

    metrics = {
        "mse": float(np.mean((pred_test - y_test_original) ** 2)),
        "mae": float(mean_absolute_error(y_test_original, pred_test)),
        "r2": float(r2_score(y_test_original, pred_test))
    }
    logger.info(f"Final Test Metrics: {metrics}")

    logger.info("Saving model artifacts...")
    os.makedirs('models', exist_ok=True)
    ts = int(time.time())
    joblib.dump(final_model, f'models/model_{ts}.pkl')
    joblib.dump(scaler, f'models/scaler_{ts}.pkl')
    shutil.copyfile(f'models/model_{ts}.pkl', 'models/model.pkl')
    shutil.copyfile(f'models/scaler_{ts}.pkl', 'models/scaler.pkl')
    feat_payload = {
        'numeric_features': numeric_features, 'categorical_features': categorical_features,
        'targets': ['latency', 'cost', 'energy'], 'model_type': 'LightGBM', 'version': ts,
    }
    with open(f'models/feature_names_{ts}.json', 'w') as f: json.dump(feat_payload, f, indent=2)
    with open('models/feature_names.json', 'w') as f: json.dump(feat_payload, f, indent=2)

    logger.info("--- Model Training Pipeline Finished Successfully! ---")
    return final_model


if __name__ == "__main__":
    train_model()