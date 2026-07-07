import logging
from enum import Enum
import structlog
from prayas.core.staging import StagingDB
from prayas.verification.schema_checker import check_schema
from prayas.verification.dedup_checker import check_duplicates
from prayas.verification.value_checker import check_values
from prayas.verification.cross_source_checker import check_cross_source_consistency
from prayas.verification.anomaly_scanner import scan_anomalies

logger = structlog.get_logger(__name__)

class BatchStatus(Enum):
    PENDING     = "pending"
    VERIFIED    = "verified"
    FLAGGED     = "flagged"         # warnings — human review needed
    QUARANTINED = "quarantined"     # critical failure — will not upload
    APPROVED    = "approved"        # human reviewed and approved
    REJECTED    = "rejected"        # human reviewed and rejected

def notify_quarantine(batch_id: str, results: dict):
    logger.error("BATCH QUARANTINED! Critical verification failures detected.", batch_id=batch_id, results=results)

def notify_flagged(batch_id: str, results: dict):
    logger.warning("Batch flagged for review. Warnings detected.", batch_id=batch_id, results=results)

def verify_batch(batch_id: str, staging_db: StagingDB) -> BatchStatus:
    logger.info("Starting verification pipeline for batch", batch_id=batch_id)
    batch = staging_db.get_batch(batch_id)
    
    if not batch:
        logger.error("Cannot verify empty or missing batch", batch_id=batch_id)
        return BatchStatus.QUARANTINED

    source_id = batch[0]["source_id"]

    # Run the 5 verification stages
    schema_res = check_schema(batch)
    dedup_res = check_duplicates(batch, staging_db)
    value_res = check_values(batch, source_id)
    cross_res = check_cross_source_consistency(batch)
    anomaly_res = scan_anomalies(batch, source_id)

    results = {
        "schema": {
            "passed": schema_res.passed,
            "error_count": schema_res.error_count,
            "warning_count": schema_res.warning_count,
            "errors": schema_res.errors,
            "warnings": schema_res.warnings
        },
        "dedup": {
            "dupe_rate": dedup_res.dupe_rate,
            "within_batch_dupe_count": len(dedup_res.within_batch_dupes),
            "staging_dupes_count": len(dedup_res.staging_dupes),
            "production_dupes_count": len(dedup_res.production_dupes),
            "needs_review": dedup_res.needs_review
        },
        "values": {
            "passed": value_res.passed,
            "critical_count": value_res.critical_count,
            "warning_count": value_res.warning_count,
            "issues": value_res.issues
        },
        "cross_source": {
            "flag_count": len(cross_res.flags),
            "flags": cross_res.flags,
            "needs_review": cross_res.needs_review
        },
        "anomaly": {
            "flag_count": len(anomaly_res.flags),
            "flags": anomaly_res.flags,
            "needs_review": anomaly_res.needs_review,
            "auto_reject": anomaly_res.auto_reject
        }
    }

    # Decide final status
    if not schema_res.passed or not value_res.passed or anomaly_res.auto_reject:
        staging_db.update_batch_status(batch_id, "quarantined", results)
        notify_quarantine(batch_id, results)
        return BatchStatus.QUARANTINED

    if dedup_res.needs_review or cross_res.needs_review or anomaly_res.needs_review:
        staging_db.update_batch_status(batch_id, "flagged", results)
        notify_flagged(batch_id, results)
        return BatchStatus.FLAGGED

    staging_db.update_batch_status(batch_id, "verified", results)
    logger.info("Batch verification completed successfully. Status: VERIFIED", batch_id=batch_id)
    return BatchStatus.VERIFIED
