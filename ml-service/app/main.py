import numpy as np
import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse as _DefaultResponse
from pydantic import BaseModel, validator
from typing import List, Dict, Optional, Any, Literal
import logging
from prometheus_client import Counter, Histogram, generate_latest, REGISTRY
import os
import joblib
import json
import time
import random
import asyncio
import importlib
import traceback
from iotdb.Session import Session
from iotdb.utils.IoTDBConstants import TSDataType, TSEncoding, Compressor
from .feature_pipeline import get_pipeline
from .calibration import PerEdgeCalibratorStore


logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


PREDICTION_COUNTER = Counter('model_predictions_total', 'Total predictions', ['model_version', 'plan', 'status'])
PREDICTION_LATENCY = Histogram('prediction_latency_seconds', 'Prediction latency', ['plan'])

SCHEMA_MISMATCH_TOTAL = Counter('schema_mismatch_total', 'Requests failed schema validation')
PIPELINE_WARNINGS_TOTAL = Counter('feature_pipeline_warnings_total', 'Requests with pipeline warnings', ['type'])


class RequestMeta(BaseModel):
    
    involved_edges: Optional[List[str]] = []

class PredictionRequest(BaseModel):
    sql_query: str
    system_metrics: Dict[str, float]
    plan_feature_vectors: Dict[str, List[float]]         
    feature_names: List[str]         
    meta: Optional[RequestMeta] = None
    feature_version: Optional[str] = None
    model_version: Optional[str] = None

class PlanMetrics(BaseModel):
    latency: float
    cost: float
    energy: float
    score: float        

class QueryPlanStep(BaseModel):
    operation: str
    location: str                                                 
    sub_query: Optional[str] = None

class DetailedQueryPlan(BaseModel):
    steps: List[QueryPlanStep]
    overall_strategy: str = ""

class PredictionResponse(BaseModel):
    predictions: Dict[str, PlanMetrics]
    recommended_plan: DetailedQueryPlan
    recommendation_reason: str
    feature_version: Optional[str] = None
    chosen_plan_confidence: Optional[float] = None
    model_version: Optional[str] = None


class ModelManager:
    
    def __init__(self):
        self.model = None
        self.scaler = None
        self.selector = None           
        self.all_feature_names = []             
        self.selected_feature_names = []             
        self.numeric_feature_names = []                  
        self.categorical_feature_names = []               
        self.target_names = ["latency", "cost", "energy"]
        self.model_version = "unloaded"

        self.edge_classifier = None              
        self.per_node_models: Dict[str, Any] = {}                                                  

    def load_model(self):
        

        models_dir = os.getenv("MODELS_DIR", "/app/models")
        default_model_path = os.path.join(models_dir, "model.pkl")
        default_scaler_path = os.path.join(models_dir, "scaler.pkl")
        model_path = os.getenv("MODEL_PATH", default_model_path)
        scaler_path = os.getenv("SCALER_PATH", default_scaler_path)
        selector_path = os.getenv("SELECTOR_PATH", "/app/models/feature_selector.pkl")
        feature_names_path = os.getenv("FEATURE_NAMES_PATH", "/app/models/feature_names.json")
        edge_clf_path = os.getenv("EDGE_CLASSIFIER_PATH", "/app/models/edge_classifier.pkl")
        node_models_dir = os.getenv("NODE_MODELS_DIR", "/app/models")

        try:

            try:
                candidates = []
                if os.path.isdir(models_dir):
                    for fn in os.listdir(models_dir):
                        if fn.startswith("model_") and fn.endswith(".pkl"):
                            ts = int(fn.split("_")[-1].split(".")[0])
                            candidates.append((ts, os.path.join(models_dir, fn)))
                if candidates:
                    candidates.sort(reverse=True)
                    model_path = candidates[0][1]

                    scaler_candidate = os.path.join(models_dir, f"scaler_{candidates[0][0]}.pkl")
                    if os.path.exists(scaler_candidate):
                        scaler_path = scaler_candidate
            except Exception:
                pass

            if not os.path.exists(model_path):
                raise FileNotFoundError(f"Model file not found at {model_path}")

            try:
                self.model = joblib.load(model_path)
            except Exception:

                import sys, types
                try:
                    import train_model as _tm
                    if '__main__' not in sys.modules:
                        sys.modules['__main__'] = types.ModuleType('__main__')
                    setattr(sys.modules['__main__'], 'MultiTargetLGBM', getattr(_tm, 'MultiTargetLGBM', object))
                    self.model = joblib.load(model_path)
                except Exception:
                    raise

            self.model_version = os.path.basename(model_path).replace(".pkl", "")
            try:
                feature_names_path = os.getenv("FEATURE_NAMES_PATH", "/app/models/feature_names.json")
                if os.path.exists(feature_names_path):
                    with open(feature_names_path, 'r') as _f:
                        _names = json.load(_f)
                        _ver = _names.get('version')
                        if _ver:
                            self.model_version = f"model_{_ver}"
            except Exception:
                pass
            logger.info(f"Successfully loaded model version {self.model_version}")

            if os.path.exists(scaler_path):
                self.scaler = joblib.load(scaler_path)
                logger.info("Scaler loaded successfully.")
            else:
                self.scaler = None
                logger.warning("Scaler not found. Inference will use raw features.")

            if os.path.exists(selector_path):
                _sel = joblib.load(selector_path)

                if isinstance(_sel, dict) and 'selected_feature_names' in _sel:
                    self.selector = None
                    self.selected_feature_names = _sel['selected_feature_names']
                    logger.info("Feature selector names loaded successfully.")
                else:
                    self.selector = _sel
                    logger.info("Feature selector loaded successfully.")
            else:
                self.selector = None
                logger.warning("Feature selector not found. All features will be used.")

            if os.path.exists(feature_names_path):
                with open(feature_names_path, 'r') as f:
                    names_data = json.load(f)

                    all_feats = names_data.get('all_features')
                    if not all_feats:
                        num_feats = names_data.get('numeric_features') or []
                        cat_feats = names_data.get('categorical_features') or []
                        all_feats = list(num_feats) + list(cat_feats)
                    self.all_feature_names = all_feats or []

                    try:
                        self.numeric_feature_names = list(names_data.get('numeric_features') or [])
                        self.categorical_feature_names = list(names_data.get('categorical_features') or [])
                    except Exception:
                        self.numeric_feature_names, self.categorical_feature_names = [], []
                    sel_feats = names_data.get('selected_features')
                    self.selected_feature_names = sel_feats or []
                    self.target_names = names_data.get('targets', ["latency", "cost", "energy"])
                logger.info(f"Loaded feature names. all={len(self.all_feature_names)}, selected={len(self.selected_feature_names) or len(self.all_feature_names)}")
            else:
                logger.warning("Feature names file not found.")


            try:
                if os.path.exists(edge_clf_path):
                    self.edge_classifier = joblib.load(edge_clf_path)
                    logger.info("Edge suitability classifier loaded.")
                else:
                    logger.info("Edge suitability classifier not found; two-stage classification disabled.")
            except Exception as _e:
                logger.warning(f"Failed to load edge classifier: {_e}")
                self.edge_classifier = None


            try:
                loaded = 0
                if os.path.isdir(node_models_dir):
                    for fname in os.listdir(node_models_dir):
                        if not fname.endswith('.pkl'):
                            continue
                        if fname.startswith('model_edge') or fname.startswith('model_cloud'):
                            node_key = fname.replace('model_', '').replace('.pkl', '')                      
                            try:
                                m = joblib.load(os.path.join(node_models_dir, fname))
                                self.per_node_models[node_key] = m
                                loaded += 1
                            except Exception:
                                continue
                logger.info(f"Per-node regressors loaded: {sorted(self.per_node_models.keys())} (total {loaded})")
            except Exception as _e:
                logger.warning(f"Failed to load per-node regressors: {_e}")

        except Exception as e:
            logger.error(f"Failed to load model artifacts: {e}", exc_info=True)
            self.model = None
            self.model_version = "virtual_model"                

    def hot_swap_model(self, new_model, new_scaler, new_selected_feature_names: list):
        
        self.model = new_model
        self.scaler = new_scaler
        if new_selected_feature_names:
            self.selected_feature_names = new_selected_feature_names

        self.model_version = f"v{int(time.time())}"
        logger.info(f"Hot-swapped model to {self.model_version}")

    def predict_for_plan(self, feature_vector: List[float], incoming_feature_names: List[str]) -> List[float]:
        
        if self.model is None:
            raise RuntimeError("Model not available - cold start fallback required")
        try:

            needed_all = tuple(self.all_feature_names or incoming_feature_names)
            incoming = tuple(incoming_feature_names)
            pos = {name: i for i, name in enumerate(incoming)}
            x_all = np.zeros((1, len(needed_all)), dtype=float)
            for j, name in enumerate(needed_all):
                i = pos.get(name, -1)
                if i >= 0 and i < len(feature_vector):
                    try:
                        x_all[0, j] = float(feature_vector[i])
                    except Exception:
                        x_all[0, j] = 0.0


            if self.selector is not None:
                x_selected = self.selector.transform(x_all)
            elif self.selected_feature_names:
                need_sel = tuple(self.selected_feature_names)
                sel_idx = {name: k for k, name in enumerate(needed_all)}
                cols = [sel_idx.get(n, -1) for n in need_sel]

                cols = [c for c in cols if c >= 0]
                if cols:
                    x_selected = x_all[:, cols]
                else:
                    x_selected = x_all
            else:
                x_selected = x_all


            x_scaled = x_selected
            if self.scaler is not None:
                try:

                    selected_names: Optional[List[str]] = None
                    if self.selector is not None:

                        selected_names = None
                    elif self.selected_feature_names:
                        need_sel = tuple(self.selected_feature_names)
                        selected_names = [n for n in need_sel if n in (self.all_feature_names or need_sel)]
                    else:
                        selected_names = list(self.all_feature_names or incoming_feature_names)

                    if selected_names and self.numeric_feature_names:

                        name_to_idx = {n: i for i, n in enumerate(selected_names)}
                        numeric_indices = [name_to_idx[n] for n in self.numeric_feature_names if n in name_to_idx]

                        if len(numeric_indices) == getattr(self.scaler, 'n_features_in_', len(numeric_indices)) and len(numeric_indices) > 0:
                            num_mat = x_selected[:, numeric_indices]
                            num_scaled = self.scaler.transform(num_mat)
                            x_scaled = x_selected.copy()
                            x_scaled[:, numeric_indices] = num_scaled
                        else:

                            x_scaled = x_selected
                    else:
                        x_scaled = x_selected
                except Exception:
                    x_scaled = x_selected


            def _fast_predict(mdl, xin: np.ndarray):
                try:
                    booster = getattr(mdl, 'booster_', None)
                    if booster is not None:
                        return booster.predict(xin)
                    return mdl.predict(xin)
                except Exception:
                    return mdl.predict(xin)
            if isinstance(self.model, dict) and 'models' in self.model:
                preds = [_fast_predict(m, x_scaled) for m in self.model['models']]
                prediction = np.vstack(preds).T
            else:
                prediction = _fast_predict(self.model, x_scaled)

            y_list = prediction[0].tolist() if hasattr(prediction, 'shape') else list(prediction)
            return y_list[:3] + [0.0] * (3 - len(y_list))
        except Exception as e:
            logger.error(f"Prediction failed during preprocessing: {e}", exc_info=True)
            return [999.0, 999.0, 999.0]

    def prepare_model_input(self, feature_vector: List[float], incoming_feature_names: List[str]) -> Optional[np.ndarray]:
        
        try:
            needed_all = tuple(self.all_feature_names or incoming_feature_names)
            incoming = tuple(incoming_feature_names)
            pos = {name: i for i, name in enumerate(incoming)}
            x_all = np.zeros((1, len(needed_all)), dtype=float)
            for j, name in enumerate(needed_all):
                i = pos.get(name, -1)
                if 0 <= i < len(feature_vector):
                    try:
                        x_all[0, j] = float(feature_vector[i])
                    except Exception:
                        x_all[0, j] = 0.0
            if self.selector is not None:
                x_selected = self.selector.transform(x_all)
            elif self.selected_feature_names:
                need_sel = tuple(self.selected_feature_names)
                sel_idx = {name: k for k, name in enumerate(needed_all)}
                cols = [sel_idx.get(n, -1) for n in need_sel]
                cols = [c for c in cols if c >= 0]
                x_selected = x_all[:, cols] if cols else x_all
            else:
                x_selected = x_all
            x_scaled = x_selected
            if self.scaler is not None:
                try:
                    selected_names: Optional[List[str]] = None
                    if self.selector is not None:
                        selected_names = None
                    elif self.selected_feature_names:
                        need_sel = tuple(self.selected_feature_names)
                        selected_names = [n for n in need_sel if n in (self.all_feature_names or need_sel)]
                    else:
                        selected_names = list(self.all_feature_names or incoming_feature_names)
                    if selected_names and self.numeric_feature_names:
                        name_to_idx = {n: i for i, n in enumerate(selected_names)}
                        numeric_indices = [name_to_idx[n] for n in self.numeric_feature_names if n in name_to_idx]
                        if len(numeric_indices) == getattr(self.scaler, 'n_features_in_', len(numeric_indices)) and len(numeric_indices) > 0:
                            num_mat = x_selected[:, numeric_indices]
                            num_scaled = self.scaler.transform(num_mat)
                            x_scaled = x_selected.copy()
                            x_scaled[:, numeric_indices] = num_scaled
                        else:
                            x_scaled = x_selected
                    else:
                        x_scaled = x_selected
                except Exception:
                    x_scaled = x_selected
            return x_scaled
        except Exception:
            return None

    def predict_edge_suitability(self, feature_vector: List[float], incoming_feature_names: List[str]) -> bool:
        
        if self.edge_classifier is None:
            return True
        try:

            needed_all = tuple(self.all_feature_names or incoming_feature_names)
            incoming = tuple(incoming_feature_names)
            pos = {name: i for i, name in enumerate(incoming)}
            x_all = np.zeros((1, len(needed_all)), dtype=float)
            for j, name in enumerate(needed_all):
                i = pos.get(name, -1)
                if i >= 0 and i < len(feature_vector):
                    try:
                        x_all[0, j] = float(feature_vector[i])
                    except Exception:
                        x_all[0, j] = 0.0

            if self.selector is not None:
                x_selected = self.selector.transform(x_all)
            elif self.selected_feature_names:
                need_sel = tuple(self.selected_feature_names)
                sel_idx = {name: k for k, name in enumerate(needed_all)}
                cols = [sel_idx.get(n, -1) for n in need_sel]
                cols = [c for c in cols if c >= 0]
                x_selected = x_all[:, cols] if cols else x_all
            else:
                x_selected = x_all
            x_scaled = x_selected
            if self.scaler is not None:
                try:
                    selected_names: Optional[List[str]] = None
                    if self.selector is not None:
                        selected_names = None
                    elif self.selected_feature_names:
                        need_sel = tuple(self.selected_feature_names)
                        selected_names = [n for n in need_sel if n in (self.all_feature_names or need_sel)]
                    else:
                        selected_names = list(self.all_feature_names or incoming_feature_names)
                    if selected_names and self.numeric_feature_names:
                        name_to_idx = {n: i for i, n in enumerate(selected_names)}
                        numeric_indices = [name_to_idx[n] for n in self.numeric_feature_names if n in name_to_idx]
                        if len(numeric_indices) == getattr(self.scaler, 'n_features_in_', len(numeric_indices)) and len(numeric_indices) > 0:
                            num_mat = x_selected[:, numeric_indices]
                            num_scaled = self.scaler.transform(num_mat)
                            x_scaled = x_selected.copy()
                            x_scaled[:, numeric_indices] = num_scaled
                        else:
                            x_scaled = x_selected
                    else:
                        x_scaled = x_selected
                except Exception:
                    x_scaled = x_selected

            try:
                proba = self.edge_classifier.predict_proba(x_scaled)
                p_edge = float(proba[0, 1]) if hasattr(proba, 'shape') and proba.shape[1] >= 2 else float(proba[0])
            except Exception:
                pred = self.edge_classifier.predict(x_scaled)
                p_edge = float(pred[0])
            threshold = float(os.getenv('EDGE_SUITABILITY_THRESH', '0.5'))
            return bool(p_edge >= threshold)
        except Exception:
            return True

    def predict_with_per_node(self, node_key: str, feature_vector: List[float], incoming_feature_names: List[str]) -> List[float]:
        
        try:
            model = self.per_node_models.get(node_key)
            if model is None:

                return self.predict_for_plan(feature_vector, incoming_feature_names)

            needed_all = tuple(self.all_feature_names or incoming_feature_names)
            incoming = tuple(incoming_feature_names)
            pos = {name: i for i, name in enumerate(incoming)}
            x_all = np.zeros((1, len(needed_all)), dtype=float)
            for j, name in enumerate(needed_all):
                i = pos.get(name, -1)
                if i >= 0 and i < len(feature_vector):
                    try:
                        x_all[0, j] = float(feature_vector[i])
                    except Exception:
                        x_all[0, j] = 0.0
            if self.selector is not None:
                x_selected = self.selector.transform(x_all)
            elif self.selected_feature_names:
                need_sel = tuple(self.selected_feature_names)
                sel_idx = {name: k for k, name in enumerate(needed_all)}
                cols = [sel_idx.get(n, -1) for n in need_sel]
                cols = [c for c in cols if c >= 0]
                x_selected = x_all[:, cols] if cols else x_all
            else:
                x_selected = x_all
            x_scaled = x_selected
            if self.scaler is not None:
                try:
                    selected_names: Optional[List[str]] = None
                    if self.selector is not None:
                        selected_names = None
                    elif self.selected_feature_names:
                        need_sel = tuple(self.selected_feature_names)
                        selected_names = [n for n in need_sel if n in (self.all_feature_names or need_sel)]
                    else:
                        selected_names = list(self.all_feature_names or incoming_feature_names)
                    if selected_names and self.numeric_feature_names:
                        name_to_idx = {n: i for i, n in enumerate(selected_names)}
                        numeric_indices = [name_to_idx[n] for n in self.numeric_feature_names if n in name_to_idx]
                        if len(numeric_indices) == getattr(self.scaler, 'n_features_in_', len(numeric_indices)) and len(numeric_indices) > 0:
                            num_mat = x_selected[:, numeric_indices]
                            num_scaled = self.scaler.transform(num_mat)
                            x_scaled = x_selected.copy()
                            x_scaled[:, numeric_indices] = num_scaled
                        else:
                            x_scaled = x_selected
                    else:
                        x_scaled = x_selected
                except Exception:
                    x_scaled = x_selected
            try:
                booster = getattr(model, 'booster_', None)
                prediction = booster.predict(x_scaled) if booster is not None else model.predict(x_scaled)
            except Exception:
                prediction = model.predict(x_scaled)
            y_list = prediction[0].tolist() if hasattr(prediction, 'shape') else list(prediction)
            return y_list[:3] + [0.0] * (3 - len(y_list))
        except Exception as e:
            logger.error(f"Per-node prediction failed for {node_key}: {e}")
            return [999.0, 999.0, 999.0]



model_manager = ModelManager()
app = FastAPI(default_response_class=_DefaultResponse)
_cal_store = PerEdgeCalibratorStore()

def calculate_plan_score(metrics: Dict[str, float]) -> float:
    

    try:
        weights = {
            "latency": float(os.getenv("WEIGHT_LATENCY", "0.6")),
            "cost": float(os.getenv("WEIGHT_COST", "0.2")),
            "energy": float(os.getenv("WEIGHT_ENERGY", "0.2")),
        }
    except Exception:
        weights = {"latency": 0.6, "cost": 0.2, "energy": 0.2}


    score = (
        weights["latency"] * metrics.get("latency", 999) +
        weights["cost"] * metrics.get("cost", 999) +
        weights["energy"] * metrics.get("energy", 999)
    )
    return score

def simple_drift_detector(vals: List[float], ref_mean: float, ref_std: float, z: float = 4.0) -> bool:
    
    try:
        if ref_std <= 0:
            return False
        latest = float(vals[-1])
        return abs(latest - ref_mean) > (z * ref_std)
    except Exception:
        return False


def _get_feature_value(feature_names: List[str], feature_vector: List[float], name: str, default: float = 0.0) -> float:
    try:
        idx = feature_names.index(name)
        if 0 <= idx < len(feature_vector):
            return float(feature_vector[idx])
        return default
    except Exception:
        return default

def generate_detailed_plan(best_plan_name: str, request: PredictionRequest) -> DetailedQueryPlan:
    
    steps = []
    involved_edges = request.meta.involved_edges if request.meta else []

    if best_plan_name == "cloud":
        steps.append(QueryPlanStep(operation="execute_full_query", location="cloud", sub_query=request.sql_query))

    elif best_plan_name == "edge":
        if not involved_edges:                    
            steps.append(QueryPlanStep(operation="execute_full_query", location="cloud", sub_query=request.sql_query))
            best_plan_name = "cloud (fallback)"
        else:


            steps.append(QueryPlanStep(operation="execute_full_query", location=involved_edges[0], sub_query=request.sql_query))

    elif best_plan_name == "hybrid":
        if not involved_edges:             
            steps.append(QueryPlanStep(operation="execute_full_query", location="cloud", sub_query=request.sql_query))
            best_plan_name = "cloud (fallback)"
        else:

            for edge in involved_edges:

                steps.append(QueryPlanStep(operation="partial_aggregate", location=edge, sub_query=None))
            steps.append(QueryPlanStep(operation="final_aggregate", location="cloud"))

    else:                      
        steps.append(QueryPlanStep(operation="execute_full_query", location="cloud", sub_query=request.sql_query))
        best_plan_name = "cloud (fallback)"

    return DetailedQueryPlan(steps=steps, overall_strategy=best_plan_name)

@app.on_event("startup")
async def startup_event():

    try:
        model_manager.load_model()
        logger.info("Inference service started. Model loaded successfully.")
    except Exception as e:
        logger.warning(f"Model load failed or not found; starting without model. Degraded mode enabled. err={e}")
        try:
            model_manager.model = None
            model_manager.scaler = None
            model_manager.selector = None
            model_manager.model_version = "unloaded"
        except Exception:
            pass
        logger.info("Inference service started in degraded mode (heuristic fallbacks only).")

@app.post("/predict", response_model=PredictionResponse)
async def predict(request: PredictionRequest):
    start_time = time.time()
    try:

        pipeline = get_pipeline()

        fv = (request.feature_version or "").strip()
        if fv == "f_minimal_v1":
            minimal_set = [
                "estimated_points_scanned","num_filter_conditions","fraction_steps_cloud","plan_tree_depth",
                "avg_cpu_utilization","memory_available_mb","network_latency_ms","io_read_mb_s",
                "p95_latency_for_q_type","p50_latency_for_q_type","query_count_last_1_min_on_node",
                "q_type_pull","q_type_simple_agg","q_type_complex_calc","domain_is_edge",
            ]

            if list(request.feature_names) != minimal_set:
                raise HTTPException(status_code=400, detail="feature_names mismatch for f_minimal_v1")
        if not request.plan_feature_vectors:
            raise HTTPException(status_code=400, detail="`plan_feature_vectors` is a required field.")

        predictions: Dict[str, PlanMetrics] = {}
        best_plan_name: Optional[str] = None
        best_score = float('inf')


        candidate_items = list(request.plan_feature_vectors.items())
        if request.meta and request.meta.involved_edges:
            try:

                edge_vec = request.plan_feature_vectors.get('edge') or next(iter(request.plan_feature_vectors.values()))
                if not model_manager.predict_edge_suitability(edge_vec, request.feature_names):
                    candidate_items = [(k, v) for k, v in candidate_items if k == 'cloud']
            except Exception:
                pass


        batch_names: List[str] = []
        batch_inputs: List[np.ndarray] = []
        for plan_name, feature_vector in candidate_items:
            if not feature_vector:
                continue

            aligned_names, aligned_vals, schema_ok, warns = pipeline.validate_and_align(
                request.feature_names,
                feature_vector
            )
            try:
                for w in (warns or []):
                    tag = 'missing' if w.startswith('missing:') else ('unknown' if w.startswith('unknown:') else 'other')
                    PIPELINE_WARNINGS_TOTAL.labels(type=tag).inc()
            except Exception:
                pass
            if not schema_ok:
                try:
                    SCHEMA_MISMATCH_TOTAL.inc()
                except Exception:
                    pass
            x_scaled = model_manager.prepare_model_input(aligned_vals, aligned_names)
            if x_scaled is None:
                continue
            batch_names.append(plan_name)
            batch_inputs.append(x_scaled)


        for plan_name, x_scaled in zip(batch_names, batch_inputs):
            with PREDICTION_LATENCY.labels(plan=plan_name).time():
                node_key = plan_name if plan_name == 'cloud' else (request.meta.involved_edges[0] if (request.meta and request.meta.involved_edges and plan_name == 'edge') else plan_name)
                try:

                    model = model_manager.per_node_models.get(node_key)
                    if model is not None:
                        prediction = model.predict(x_scaled)
                        plan_prediction_values = prediction[0].tolist() if hasattr(prediction, 'shape') else list(prediction)
                    else:

                        prediction = model_manager.model.predict(x_scaled)
                        plan_prediction_values = prediction[0].tolist() if hasattr(prediction, 'shape') else list(prediction)
                except Exception:
                    plan_prediction_values = [999.0, 999.0, 999.0]


            pred_latency = float(plan_prediction_values[0])
            pred_cost = float(plan_prediction_values[1])
            pred_energy = float(plan_prediction_values[2])


            try:
                pred_latency = float(np.expm1(pred_latency))
                pred_cost = float(np.expm1(pred_cost))
                pred_energy = float(np.expm1(pred_energy))
            except Exception:
                pass

            if pred_cost <= 0:
                heuristic_cost = _get_feature_value(aligned_names, aligned_vals, 'heuristic_cost', default=0.0)
                if heuristic_cost > 0:
                    pred_cost = heuristic_cost
            if pred_energy <= 0:
                heuristic_energy = _get_feature_value(aligned_names, aligned_vals, 'heuristic_energy', default=0.0)
                if heuristic_energy > 0:
                    pred_energy = heuristic_energy

            plan_metrics_dict = {
                "latency": pred_latency,
                "cost": pred_cost,
                "energy": pred_energy,
            }

            try:
                if plan_name == 'cloud':
                    fee_fixed = float(os.getenv('CLOUD_API_FEE_FIXED', '0.0'))
                    fee_per_mb = float(os.getenv('CLOUD_API_FEE_PER_MB', '0.0'))
                    est_mb = _get_feature_value(aligned_names, aligned_vals, 'estimated_transfer_mb', default=0.0)
                    plan_metrics_dict["cost"] = float(plan_metrics_dict.get("cost", 0.0)) + fee_fixed + fee_per_mb * float(est_mb)
            except Exception:

                pass
            plan_metrics_dict["score"] = calculate_plan_score(plan_metrics_dict)

            predictions[plan_name] = PlanMetrics(**plan_metrics_dict)

            if plan_metrics_dict["score"] < best_score:
                best_score = plan_metrics_dict["score"]
                best_plan_name = plan_name

        if not best_plan_name:
            raise HTTPException(status_code=400, detail="Could not determine a best plan from the provided inputs.")


        try:
            if (model_manager.model is None) or (best_score is None) or (not (best_score < 1e12)):
                best_plan_name = 'cloud'
        except Exception:
            best_plan_name = 'cloud'


        recommended_plan = generate_detailed_plan(best_plan_name, request)

        try:
            edge_id = None
            if request.meta and request.meta.involved_edges:
                edge_id = request.meta.involved_edges[0]
            scale = _cal_store.get_confidence_scale(edge_id)
        except Exception:
            scale = 1.0
        recommendation_reason = f"Plan '{best_plan_name}' selected with the lowest score: {best_score:.4f}"

        PREDICTION_COUNTER.labels(model_version=model_manager.model_version, plan=best_plan_name, status="success").inc()

        return PredictionResponse(
            predictions=predictions,
            recommended_plan=recommended_plan,
            recommendation_reason=recommendation_reason,
            feature_version=model_manager.model_version,
            chosen_plan_confidence=(max(1e-6, 1.0 / (1.0 + best_score)) * float(scale)) if (best_score is not None) else None,
            model_version=model_manager.model_version
        )

    except Exception as e:
        logger.error(f"Prediction failed: {e}", exc_info=True)
        PREDICTION_COUNTER.labels(model_version=model_manager.model_version, plan='unknown', status="error").inc()
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {e}")



@app.get("/health")
async def health():
    model_available = model_manager.model is not None
    return {
        "status": "healthy" if model_available else "degraded",
        "model_version": model_manager.model_version,
        "model_available": model_available,
        "cold_start_required": not model_available,
        "message": "Model loaded and ready" if model_available else "Model not available - cold start fallback required"
    }

@app.get("/metrics")
async def metrics():
    from starlette.responses import Response
    return Response(generate_latest(REGISTRY), media_type="text/plain")




@app.post("/reload")
async def reload_model():
    
    try:
        old_ver = model_manager.model_version
        model_manager.load_model()
        new_ver = model_manager.model_version
        return {"status": "ok", "old": old_ver, "new": new_ver, "changed": bool(old_ver != new_ver)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"reload failed: {e}")