import sqlite3
import json
import logging
from typing import List, Dict, Optional, Any
import psycopg2
from prayas.core.config import settings

logger = logging.getLogger(__name__)

INIT_SQL = """
CREATE TABLE IF NOT EXISTS staged_rows (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id        TEXT NOT NULL,
    source_id       TEXT NOT NULL,
    source_ref      TEXT NOT NULL,
    raw_data        TEXT NOT NULL,
    normalized_data TEXT,
    created_at      TEXT DEFAULT (datetime('now')),
    UNIQUE(batch_id, source_id, source_ref)
);

CREATE TABLE IF NOT EXISTS batches (
    batch_id            TEXT PRIMARY KEY,
    source_id           TEXT NOT NULL,
    dataset_id          TEXT NOT NULL,
    row_count           INTEGER,
    sha256              TEXT,
    status              TEXT DEFAULT 'pending',
    verification_results TEXT,
    created_at          TEXT DEFAULT (datetime('now')),
    verified_at         TEXT,
    uploaded_at         TEXT
);

CREATE TABLE IF NOT EXISTS source_checksums (
    source_id       TEXT NOT NULL,
    dataset_id      TEXT NOT NULL,
    checksum        TEXT NOT NULL,
    last_checked    TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (source_id, dataset_id)
);

CREATE TABLE IF NOT EXISTS raw_files (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id       TEXT NOT NULL,
    dataset_id      TEXT NOT NULL,
    local_path      TEXT NOT NULL,
    sha256          TEXT NOT NULL,
    file_size_bytes INTEGER,
    fetched_at      TEXT DEFAULT (datetime('now'))
);

-- Optimize lookup queries for deduplication checking and human review listings
CREATE INDEX IF NOT EXISTS idx_staged_rows_source_ref ON staged_rows (source_id, source_ref);
CREATE INDEX IF NOT EXISTS idx_staged_rows_batch_id ON staged_rows (batch_id);
CREATE INDEX IF NOT EXISTS idx_batches_status ON batches (status);

"""

class StagingDB:
    def __init__(self, db_path: Optional[str] = None):
        self.db_path = db_path or settings.STAGING_DB_PATH
        self._init_db()

    def get_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        with self.get_conn() as conn:
            conn.executescript(INIT_SQL)
            conn.commit()

    def create_batch(self, batch_id: str, source_id: str, dataset_id: str, 
                     row_count: Optional[int] = None, sha256: Optional[str] = None) -> bool:
        with self.get_conn() as conn:
            try:
                conn.execute("""
                    INSERT OR REPLACE INTO batches (batch_id, source_id, dataset_id, row_count, sha256)
                    VALUES (?, ?, ?, ?, ?)
                """, (batch_id, source_id, dataset_id, row_count, sha256))
                conn.commit()
                return True
            except sqlite3.Error as e:
                logger.error(f"Failed to create batch {batch_id}: {e}")
                return False

    def add_staged_rows(self, batch_id: str, source_id: str, rows: List[Dict[str, Any]]) -> int:
        """Rows should contain keys: source_ref, raw_data, and optionally normalized_data."""
        inserted = 0
        with self.get_conn() as conn:
            for r in rows:
                try:
                    raw_str = r["raw_data"] if isinstance(r["raw_data"], str) else json.dumps(r["raw_data"])
                    norm_str = None
                    if "normalized_data" in r and r["normalized_data"]:
                        norm_str = r["normalized_data"] if isinstance(r["normalized_data"], str) else json.dumps(r["normalized_data"])

                    conn.execute("""
                        INSERT OR REPLACE INTO staged_rows (batch_id, source_id, source_ref, raw_data, normalized_data)
                        VALUES (?, ?, ?, ?, ?)
                    """, (batch_id, source_id, r["source_ref"], raw_str, norm_str))
                    inserted += 1
                except sqlite3.Error as e:
                    logger.error(f"Failed to insert row {r.get('source_ref')}: {e}")
            conn.commit()
        return inserted

    def get_batch(self, batch_id: str) -> List[Dict[str, Any]]:
        with self.get_conn() as conn:
            cursor = conn.execute("""
                SELECT source_id, source_ref, raw_data, normalized_data 
                FROM staged_rows 
                WHERE batch_id = ?
            """, (batch_id,))
            rows = cursor.fetchall()
            result = []
            for r in rows:
                result.append({
                    "source_id": r["source_id"],
                    "source_ref": r["source_ref"],
                    "raw_data": json.loads(r["raw_data"]) if r["raw_data"] else {},
                    "normalized_data": json.loads(r["normalized_data"]) if r["normalized_data"] else {}
                })
            return result

    def get_verified_batch(self, batch_id: str) -> Optional[List[Dict[str, Any]]]:
        """Returns batch staged rows if the batch is in 'verified' or 'approved' status."""
        with self.get_conn() as conn:
            cursor = conn.execute("SELECT status FROM batches WHERE batch_id = ?", (batch_id,))
            row = cursor.fetchone()
            if not row or row["status"] not in ["verified", "approved"]:
                return None
        return self.get_batch(batch_id)

    def update_batch_status(self, batch_id: str, status: str, 
                            verification_results: Optional[Dict[str, Any]] = None) -> bool:
        res_str = json.dumps(verification_results) if verification_results else None
        with self.get_conn() as conn:
            try:
                conn.execute("""
                    UPDATE batches 
                    SET status = ?, verification_results = ?, 
                        verified_at = CASE WHEN ? IN ('verified', 'flagged', 'quarantined') THEN datetime('now') ELSE verified_at END
                    WHERE batch_id = ?
                """, (status, res_str, status, batch_id))
                conn.commit()
                return True
            except sqlite3.Error as e:
                logger.error(f"Failed to update batch status for {batch_id}: {e}")
                return False

    def mark_batch_uploaded(self, batch_id: str, row_count: int) -> bool:
        with self.get_conn() as conn:
            try:
                conn.execute("""
                    UPDATE batches 
                    SET status = 'uploaded', uploaded_at = datetime('now'), row_count = ?
                    WHERE batch_id = ?
                """, (row_count, batch_id))
                conn.commit()
                return True
            except sqlite3.Error as e:
                logger.error(f"Failed to mark batch uploaded {batch_id}: {e}")
                return False

    def mark_batch_upload_failed(self, batch_id: str, error_msg: str) -> bool:
        with self.get_conn() as conn:
            try:
                conn.execute("""
                    UPDATE batches 
                    SET status = 'upload_failed', verification_results = ?
                    WHERE batch_id = ?
                """, (json.dumps({"upload_error": error_msg}), batch_id))
                conn.commit()
                return True
            except sqlite3.Error as e:
                logger.error(f"Failed to mark batch upload failed {batch_id}: {e}")
                return False

    def check_refs_exist(self, source_id: str, source_refs: List[str]) -> List[str]:
        if not source_refs:
            return []
        with self.get_conn() as conn:
            # Query in chunks to avoid SQLite parameter limit issues
            CHUNK_SIZE = 900
            existing = []
            for i in range(0, len(source_refs), CHUNK_SIZE):
                chunk = source_refs[i:i + CHUNK_SIZE]
                placeholders = ",".join(["?"] * len(chunk))
                cursor = conn.execute(f"""
                    SELECT source_ref 
                    FROM staged_rows 
                    WHERE source_id = ? AND source_ref IN ({placeholders})
                """, (source_id, *chunk))
                existing.extend([r["source_ref"] for r in cursor.fetchall()])
            return existing

    def check_production_fingerprints(self, source_refs: List[str]) -> List[str]:
        """Checks if the references already exist in Postgres aoc_tenders table."""
        if not source_refs:
            return []
        if not settings.PRODUCTION_DB_URL:
            logger.warning("PRODUCTION_DB_URL not set. Skipping production duplicate fingerprint check.")
            return []

        try:
            conn = psycopg2.connect(settings.PRODUCTION_DB_URL, connect_timeout=5)
            with conn:
                with conn.cursor() as cur:
                    # Query matches by tender_id
                    cur.execute("""
                        SELECT DISTINCT tender_id 
                        FROM aoc_tenders 
                        WHERE tender_id = ANY(%s)
                    """, (source_refs,))
                    existing = [r[0] for r in cur.fetchall() if r[0]]
                    return existing
        except Exception as e:
            logger.error(f"Failed to query production duplicates: {e}")
            return []

    def record_raw_file(self, source_id: str, dataset_id: str, local_path: str, sha256: str, size: int) -> bool:
        with self.get_conn() as conn:
            try:
                conn.execute("""
                    INSERT INTO raw_files (source_id, dataset_id, local_path, sha256, file_size_bytes)
                    VALUES (?, ?, ?, ?, ?)
                """, (source_id, dataset_id, local_path, sha256, size))
                conn.commit()
                return True
            except sqlite3.Error as e:
                logger.error(f"Failed to record raw file {local_path}: {e}")
                return False

    def update_checksum(self, source_id: str, dataset_id: str, checksum: str) -> bool:
        with self.get_conn() as conn:
            try:
                conn.execute("""
                    INSERT OR REPLACE INTO source_checksums (source_id, dataset_id, checksum, last_checked)
                    VALUES (?, ?, ?, datetime('now'))
                """, (source_id, dataset_id, checksum))
                conn.commit()
                return True
            except sqlite3.Error as e:
                logger.error(f"Failed to update checksum for {source_id}/{dataset_id}: {e}")
                return False

    def get_checksum(self, source_id: str, dataset_id: str) -> Optional[str]:
        with self.get_conn() as conn:
            cursor = conn.execute("""
                SELECT checksum FROM source_checksums WHERE source_id = ? AND dataset_id = ?
            """, (source_id, dataset_id))
            row = cursor.fetchone()
            return row["checksum"] if row else None
