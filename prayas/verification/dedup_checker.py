from dataclasses import dataclass
from typing import List, Dict, Any

@dataclass
class DedupResult:
    within_batch_dupes: List[Dict[str, Any]]
    staging_dupes: List[str]
    production_dupes: List[str]
    dupe_rate: float
    needs_review: bool

def check_duplicates(batch: List[Dict[str, Any]], staging_db) -> DedupResult:
    seen_refs = {}
    within_batch_dupes = []

    for i, row in enumerate(batch):
        ref = (row["source_id"], row["source_ref"])
        if ref in seen_refs:
            within_batch_dupes.append({"row": i, "duplicate_of": seen_refs[ref], "ref": row["source_ref"]})
        else:
            seen_refs[ref] = i

    source_id = batch[0]["source_id"] if batch else "unknown"
    source_refs = [r["source_ref"] for r in batch if r.get("source_ref")]
    
    # Check duplicates against other staging entries and production
    existing_staging = staging_db.check_refs_exist(source_id, source_refs)
    existing_production = staging_db.check_production_fingerprints(source_refs)

    dupe_rate = len(within_batch_dupes) / len(batch) if batch else 0.0

    # Flag for human review if duplicate rate exceeds 30% or if more than 50% are already in production
    needs_review = dupe_rate > 0.30 or (len(batch) > 0 and len(existing_production) > len(batch) * 0.5)

    return DedupResult(
        within_batch_dupes=within_batch_dupes,
        staging_dupes=existing_staging,
        production_dupes=existing_production,
        dupe_rate=dupe_rate,
        needs_review=needs_review
    )
