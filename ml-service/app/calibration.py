import os
import time
from pathlib import Path
from typing import Optional, Dict


class PerEdgeCalibratorStore:
    

    def __init__(self, models_dir_env: str = "MODELS_DIR", ttl_days_env: str = "EDGE_CALIBRATOR_TTL_DAYS"):
        self.models_dir = Path(os.getenv(models_dir_env, "/app/models")).resolve()
        try:
            self.ttl_secs = int(os.getenv(ttl_days_env, "7")) * 86400
        except Exception:
            self.ttl_secs = 7 * 86400
        self._edge_scale: Dict[str, float] = {}
        self._edge_loaded_at: Dict[str, float] = {}

    def _is_fresh(self, edge_id: str) -> bool:
        ts = self._edge_loaded_at.get(edge_id) or 0.0
        return (time.time() - ts) <= max(1, self.ttl_secs)

    def _load_edge(self, edge_id: str) -> None:

        scale = 1.0
        try:
            jpath = self.models_dir / f"calibrator_{edge_id}.json"
            if jpath.exists():
                import json
                with open(jpath, 'r', encoding='utf-8') as f:
                    obj = json.load(f)
                s = float(obj.get('scale', 1.0))
                if s > 0:
                    scale = s
            else:
                tpath = self.models_dir / f"calibrator_{edge_id}.txt"
                if tpath.exists():
                    txt = (tpath.read_text(encoding='utf-8') or '').strip()
                    s = float(txt)
                    if s > 0:
                        scale = s
        except Exception:
            scale = 1.0
        self._edge_scale[edge_id] = scale
        self._edge_loaded_at[edge_id] = time.time()

    def get_confidence_scale(self, edge_id: Optional[str]) -> float:
        if not edge_id:
            return 1.0
        if not self._is_fresh(edge_id):
            self._load_edge(edge_id)
        return float(self._edge_scale.get(edge_id, 1.0))


