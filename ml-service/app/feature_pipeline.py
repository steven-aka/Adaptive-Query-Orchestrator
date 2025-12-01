import json
import os
from typing import Dict, List, Tuple, Any


class FeaturePipeline:
    def __init__(self, schema_path: str = None):
        self.schema_path = schema_path or os.getenv('FEATURE_SCHEMA_PATH', 'schemas/feature_schema.json')
        self.schema = self._load_schema()
        self.version = (self.schema or {}).get('version', 'v1')
        self.reject_unknown = bool(((self.schema or {}).get('rules') or {}).get('reject_unknown', False))
        self.fill_missing = bool(((self.schema or {}).get('rules') or {}).get('fill_missing', True))
        features = ((self.schema or {}).get('features') or [])

        self.ordered_feature_names: List[str] = [f.get('name') for f in features if f.get('name')]
        self.feature_types: Dict[str, str] = {f.get('name'): (f.get('type') or 'numeric') for f in features if f.get('name')}
        self.numeric_default = float(((self.schema or {}).get('defaults') or {}).get('numeric_default', 0.0))
        self.categorical_default = str(((self.schema or {}).get('defaults') or {}).get('categorical_default', 'unknown'))

    def _load_schema(self) -> Dict[str, Any]:
        try:
            if not os.path.exists(self.schema_path):
                return {}
            with open(self.schema_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            return {}

    def validate_and_align(self, incoming_names: List[str], feature_vector: List[float]) -> Tuple[List[str], List[float], bool, List[str]]:
        
        warnings: List[str] = []
        if not self.ordered_feature_names:

            return list(incoming_names), list(feature_vector), True, warnings

        name_to_idx = {n: i for i, n in enumerate(incoming_names)}
        aligned_vals: List[float] = []
        aligned_names: List[str] = []
        unknown_seen: List[str] = []

        for name in self.ordered_feature_names:
            aligned_names.append(name)
            pos = name_to_idx.get(name, -1)
            if pos >= 0 and pos < len(feature_vector):
                v = feature_vector[pos]
                try:
                    if self.feature_types.get(name, 'numeric') == 'numeric':
                        aligned_vals.append(float(v))
                    else:

                        aligned_vals.append(float(v))

                except Exception:
                    aligned_vals.append(self.numeric_default)
            else:
                if self.fill_missing:
                    aligned_vals.append(self.numeric_default)
                    warnings.append(f"missing:{name}")
                else:
                    aligned_vals.append(self.numeric_default)
                    warnings.append(f"missing:{name}")


        if self.reject_unknown:
            for n in incoming_names:
                if n not in self.feature_types:
                    unknown_seen.append(n)
            if unknown_seen:
                warnings.append(f"unknown:{','.join(unknown_seen)}")
                return aligned_names, aligned_vals, False, warnings

        return aligned_names, aligned_vals, True, warnings



_pipeline_instance: FeaturePipeline = None

def get_pipeline() -> FeaturePipeline:
    global _pipeline_instance
    if _pipeline_instance is None:
        _pipeline_instance = FeaturePipeline()
    return _pipeline_instance
