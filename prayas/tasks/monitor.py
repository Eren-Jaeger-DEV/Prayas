import logging
import structlog
from prayas.core.celery_app import app
from prayas.core.staging import StagingDB

logger = structlog.get_logger(__name__)

@app.task(name="prayas.tasks.monitor.check_source_health")
def check_source_health():
    """Scans staging DB to check if any source has fetched 0 rows for 3 consecutive runs."""
    logger.info("Celery task: check_source_health started.")
    staging = StagingDB()
    
    with staging.get_conn() as conn:
        # Get list of unique source IDs
        cursor = conn.execute("SELECT DISTINCT source_id FROM batches")
        sources = [r["source_id"] for r in cursor.fetchall()]
        
        for source in sources:
            # Query last 3 runs for this source
            cursor = conn.execute("""
                SELECT row_count, status 
                FROM batches 
                WHERE source_id = ? 
                ORDER BY created_at DESC 
                LIMIT 3
            """, (source,))
            runs = cursor.fetchall()
            
            if len(runs) < 3:
                # Not enough history to confirm consecutive failures
                continue
                
            counts = [r["row_count"] for r in runs]
            
            # If all 3 runs had 0 rows (or were empty/failed)
            if all(c is None or c == 0 for c in counts):
                logger.error(
                    "ALERT: Source health check failed!",
                    source_id=source,
                    consecutive_zero_counts=counts,
                    reason="Source returned 0 rows for 3 consecutive runs. Portal layout may have changed."
                )
