import numpy as np
from collections import Counter
from dataclasses import dataclass
from typing import List, Dict, Any, Optional

@dataclass
class AnomalyScanResult:
    flags: List[Dict[str, Any]]
    needs_review: bool
    auto_reject: bool

EXPECTED_BATCH_SIZES = {
    "data_gov_in": 100,
    "cppp": 500,
    "mca": 2000,
    "gem": 1000
}

def get_expected_batch_size(source_id: str) -> int:
    return EXPECTED_BATCH_SIZES.get(source_id, 100)

def scan_anomalies(batch: List[Dict[str, Any]], source_id: str) -> AnomalyScanResult:
    flags = []
    
    from prayas.verification.value_checker import parse_val
    values = []
    for r in batch:
        norm = r.get("normalized_data") or {}
        details = norm.get("details") or {}
        val = parse_val(details.get("Contract Value"))
        if val > 0:
            values.append(val)

    # 1. Z-Score Outlier check
    if len(values) > 100:
        mean = float(np.mean(values))
        std = float(np.std(values))
        for i, v in enumerate(values):
            if std > 0:
                z_score = abs(v - mean) / std
                if z_score > 4.0:
                    flags.append({
                        "row": i,
                        "type": "statistical_outlier",
                        "value": v,
                        "z_score": z_score
                    })

    # 2. Suspicious uniformity check (e.g. if the same value occurs > 50% of the time)
    if len(values) > 10:
        top_value, top_count = Counter(values).most_common(1)[0]
        occurrence_rate = top_count / len(values)
        if occurrence_rate > 0.50:
            flags.append({
                "type": "suspicious_uniformity",
                "value": top_value,
                "occurrence_rate": occurrence_rate
            })

    # 3. Volume spike check
    expected = get_expected_batch_size(source_id)
    if expected and len(batch) > expected * 10:
        flags.append({
            "type": "volume_spike",
            "expected": expected,
            "actual": len(batch)
        })

    auto_reject = any(f["type"] == "suspicious_uniformity" for f in flags)
    needs_review = len(flags) > 0

    return AnomalyScanResult(
        flags=flags,
        needs_review=needs_review,
        auto_reject=auto_reject
    )
