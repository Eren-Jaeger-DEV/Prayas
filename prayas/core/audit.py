import logging
import json
import psycopg2
from prayas.core.staging import StagingDB

logger = logging.getLogger(__name__)

def log_upload_audit(batch_id: str, row_count: int, conn) -> bool:
    """Logs the batch upload details to the production database upload_audit table."""
    try:
        # Fetch the source_id and verification results from the local staging DB
        staging = StagingDB()
        with staging.get_conn() as local_conn:
            cursor = local_conn.execute(
                "SELECT source_id, verification_results FROM batches WHERE batch_id = ?",
                (batch_id,)
            )
            row = cursor.fetchone()
            if not row:
                logger.error(f"Cannot find batch details for {batch_id} to log audit.")
                return False
            
            source_id = row["source_id"]
            ver_results_str = row["verification_results"]
            
        # Parse or default verification summary
        ver_summary = {}
        if ver_results_str:
            try:
                ver_summary = json.loads(ver_results_str)
            except Exception:
                pass
                
        # Insert audit record into production Postgres
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO upload_audit (batch_id, source_id, row_count, verification_summary)
                VALUES (%s, %s, %s, %s)
            """, (batch_id, source_id, row_count, json.dumps(ver_summary)))
            
        logger.info(f"Audit log created in production database for batch {batch_id}.")
        return True
    except Exception as e:
        logger.error(f"Failed to write upload audit log for batch {batch_id}: {e}")
        return False
