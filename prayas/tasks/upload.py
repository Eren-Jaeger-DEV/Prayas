import logging
import hashlib
import json
from datetime import datetime
import psycopg2
from psycopg2.extras import execute_values
from prayas.core.celery_app import app
from prayas.core.config import settings
from prayas.core.staging import StagingDB
from prayas.core.audit import log_upload_audit

logger = logging.getLogger(__name__)
CHUNK_SIZE = 5_000

def verify_upload_count(internal_ids: list, conn) -> bool:
    """Verifies that the uploaded rows actually exist in the production database."""
    if not internal_ids:
        return True
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) 
                FROM aoc_tenders 
                WHERE internal_id = ANY(%s)
            """, (internal_ids,))
            count = cur.fetchone()[0]
            logger.info(f"Integrity check: verified {count}/{len(internal_ids)} records exist in production database.")
            return count == len(internal_ids)
    except Exception as e:
        logger.error(f"Failed during post-upload integrity verification check: {e}")
        return False

def upload_batch(batch_id: str) -> bool:
    staging = StagingDB()
    batch = staging.get_verified_batch(batch_id)
    if not batch:
        logger.error(f"Batch {batch_id} not found or not verified")
        return False

    conn = psycopg2.connect(
        settings.PRODUCTION_DB_URL,
        connect_timeout=30,
        options="-c statement_timeout=120000"
    )

    try:
        uploaded = 0
        all_internal_ids = []
        
        for i in range(0, len(batch), CHUNK_SIZE):
            chunk = batch[i:i + CHUNK_SIZE]
            
            # Prepare rows for aoc_tenders and aoc_details
            tenders_rows = []
            details_rows = []
            
            for r in chunk:
                norm = r.get("normalized_data") or {}
                
                detail_url = norm.get("detail_url") or ""
                # Compute internal_id (MD5 hash of detail_url)
                internal_id = hashlib.md5(detail_url.encode('utf-8')).hexdigest()
                all_internal_ids.append(internal_id)
                
                # Compute partition_id (hash-based partitioning)
                partition_id = int(internal_id[0:8], 16) % 40
                
                aoc_date = norm.get("aoc_date") or ""
                closing_date = norm.get("closing_date") or ""
                
                tenders_rows.append((
                    internal_id,
                    norm.get("portal_type") or "unknown",
                    int(norm.get("year") or datetime.now().year),
                    norm.get("sl_no") or "",
                    aoc_date,
                    closing_date,
                    norm.get("title") or "",
                    norm.get("ref_no") or "",
                    norm.get("tender_id") or "",
                    norm.get("org_name") or "",
                    detail_url,
                    partition_id
                ))
                
                details_json = json.dumps(norm.get("details") or {})
                details_rows.append((
                    internal_id,
                    norm.get("tender_id") or "",
                    details_json,
                    datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"
                ))
            
            with conn:
                with conn.cursor() as cur:
                    # 1. Bulk Upsert into aoc_tenders using a temporary table
                    cur.execute("""
                        CREATE TEMP TABLE temp_aoc_tenders (
                            internal_id TEXT, portal_type TEXT, year BIGINT, sl_no TEXT,
                            aoc_date TEXT, closing_date TEXT, title TEXT, ref_no TEXT,
                            tender_id TEXT, org_name TEXT, detail_url TEXT, partition_id BIGINT
                        ) ON COMMIT DROP;
                    """)
                    execute_values(
                        cur,
                        "INSERT INTO temp_aoc_tenders VALUES %s",
                        tenders_rows
                    )
                    # Update matching records
                    cur.execute("""
                        UPDATE aoc_tenders t SET
                            portal_type  = temp.portal_type,
                            year         = temp.year,
                            sl_no        = temp.sl_no,
                            aoc_date     = temp.aoc_date,
                            closing_date = temp.closing_date,
                            title        = temp.title,
                            ref_no       = temp.ref_no,
                            tender_id    = temp.tender_id,
                            org_name     = temp.org_name,
                            detail_url   = temp.detail_url,
                            partition_id = temp.partition_id
                        FROM temp_aoc_tenders temp
                        WHERE t.internal_id = temp.internal_id;
                    """)
                    # Insert new records
                    cur.execute("""
                        INSERT INTO aoc_tenders (
                            internal_id, portal_type, year, sl_no, aoc_date, 
                            closing_date, title, ref_no, tender_id, org_name, 
                            detail_url, partition_id
                        )
                        SELECT temp.internal_id, temp.portal_type, temp.year, temp.sl_no, temp.aoc_date,
                               temp.closing_date, temp.title, temp.ref_no, temp.tender_id, temp.org_name,
                               temp.detail_url, temp.partition_id
                        FROM temp_aoc_tenders temp
                        LEFT JOIN aoc_tenders t ON temp.internal_id = t.internal_id
                        WHERE t.internal_id IS NULL;
                    """)

                    # 2. Bulk Upsert into aoc_details using a temporary table
                    cur.execute("""
                        CREATE TEMP TABLE temp_aoc_details (
                            internal_id TEXT, tender_id TEXT, details_json TEXT, scraped_at TEXT
                        ) ON COMMIT DROP;
                    """)
                    execute_values(
                        cur,
                        "INSERT INTO temp_aoc_details VALUES %s",
                        details_rows
                    )
                    # Update matching records
                    cur.execute("""
                        UPDATE aoc_details d SET
                            tender_id    = temp.tender_id,
                            details_json = temp.details_json,
                            scraped_at   = temp.scraped_at
                        FROM temp_aoc_details temp
                        WHERE d.internal_id = temp.internal_id;
                    """)
                    # Insert new records
                    cur.execute("""
                        INSERT INTO aoc_details (internal_id, tender_id, details_json, scraped_at)
                        SELECT temp.internal_id, temp.tender_id, temp.details_json, temp.scraped_at
                        FROM temp_aoc_details temp
                        LEFT JOIN aoc_details d ON temp.internal_id = d.internal_id
                        WHERE d.internal_id IS NULL;
                    """)
                    
            uploaded += len(chunk)
            logger.info(f"Batch {batch_id}: {uploaded}/{len(batch)} rows synced to production.")

        # Run verification check
        verify_upload_count(all_internal_ids, conn)
        # Log to upload_audit table
        log_upload_audit(batch_id, len(batch), conn)
        
        # Mark uploaded in staging DB
        staging.mark_batch_uploaded(batch_id, len(batch))
        return True

    except Exception as e:
        logger.error(f"Batch {batch_id}: upload failed — {e}")
        conn.rollback()
        staging.mark_batch_upload_failed(batch_id, str(e))
        return False
    finally:
        conn.close()

@app.task(name="prayas.tasks.upload.run_upload")
def run_upload():
    """Scans staging DB for verified or approved batches and uploads them to Postgres."""
    logger.info("Celery task: run_upload started.")
    staging = StagingDB()
    
    with staging.get_conn() as conn:
        cursor = conn.execute("SELECT batch_id FROM batches WHERE status IN ('verified', 'approved')")
        to_upload = [row["batch_id"] for row in cursor.fetchall()]

    if not to_upload:
        logger.info("No verified or approved batches to upload.")
        return

    logger.info(f"Found {len(to_upload)} batches ready for upload.")
    for batch_id in to_upload:
        try:
            success = upload_batch(batch_id)
            logger.info(f"Batch {batch_id} upload status: {'Success' if success else 'Failed'}")
        except Exception as e:
            logger.error(f"Error uploading batch {batch_id}: {e}")
