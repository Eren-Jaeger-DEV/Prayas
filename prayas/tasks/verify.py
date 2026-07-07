import logging
from prayas.core.celery_app import app
from prayas.core.staging import StagingDB
from prayas.verification.orchestrator import verify_batch

logger = logging.getLogger(__name__)

@app.task(name="prayas.tasks.verify.run_verification")
def run_verification():
    """Scans for pending batches in local SQLite staging DB and runs the verification pipeline on them."""
    logger.info("Celery task: run_verification started.")
    staging = StagingDB()
    
    # Query staging DB for pending batches
    with staging.get_conn() as conn:
        cursor = conn.execute("SELECT batch_id FROM batches WHERE status = 'pending'")
        pending_batches = [row["batch_id"] for row in cursor.fetchall()]

    if not pending_batches:
        logger.info("No pending batches to verify.")
        return

    logger.info(f"Found {len(pending_batches)} pending batches to verify.")
    for batch_id in pending_batches:
        try:
            status = verify_batch(batch_id, staging)
            logger.info(f"Batch {batch_id} verification result: {status.value}")
        except Exception as e:
            logger.error(f"Error executing verification for batch {batch_id}: {e}")
