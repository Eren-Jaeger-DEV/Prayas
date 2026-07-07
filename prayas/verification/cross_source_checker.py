from dataclasses import dataclass
from typing import List, Dict, Any
from prayas.core.staging import StagingDB

@dataclass
class CrossSourceResult:
    flags: List[Dict[str, Any]]
    needs_review: bool

def find_cross_source_matches(row: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Look up records in the local staging DB with the same tender_id but from a different source."""
    norm = row.get("normalized_data") or {}
    tender_id = norm.get("tender_id")
    source_id = norm.get("portal_type")
    
    if not tender_id or not source_id:
        return []
        
    staging = StagingDB()
    with staging.get_conn() as conn:
        cursor = conn.execute("""
            SELECT normalized_data 
            FROM staged_rows 
            WHERE source_id != ? AND source_ref = ?
        """, (source_id, tender_id))
        
        matches = []
        import json
        for r in cursor.fetchall():
            try:
                norm_data = json.loads(r["normalized_data"]) if r["normalized_data"] else {}
                if norm_data:
                    matches.append(norm_data)
            except Exception:
                pass
        return matches

def check_cross_source_consistency(batch: List[Dict[str, Any]]) -> CrossSourceResult:
    flags = []
    
    for row in batch:
        matches = find_cross_source_matches(row)
        norm = row.get("normalized_data") or {}
        details = norm.get("details") or {}
        
        from prayas.verification.value_checker import parse_val
        val1 = parse_val(details.get("Contract Value"))
        
        for match in matches:
            match_details = match.get("details") or {}
            val2 = parse_val(match_details.get("Contract Value"))
            
            # If values differ by more than 20%
            if val1 > 0 and val2 > 0 and abs(val1 - val2) / val1 > 0.20:
                flags.append({
                    "source_ref":       norm.get("tender_id"),
                    "this_source":      norm.get("portal_type"),
                    "other_source":     match.get("portal_type"),
                    "this_value":       val1,
                    "other_value":      val2,
                    "discrepancy_pct":  abs(val1 - val2) / val1 * 100
                })
                
    return CrossSourceResult(
        flags=flags,
        needs_review=len(flags) > 0
    )
