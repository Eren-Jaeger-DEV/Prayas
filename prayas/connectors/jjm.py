import os
import csv
import time
import hashlib
from datetime import datetime
from typing import List
import structlog
from prayas.connectors.base import BaseConnector, FetchMethod, LegalBasis, DatasetMeta, FetchResult
from prayas.core.config import settings
from prayas.core.staging import StagingDB

logger = structlog.get_logger(__name__)

class JjmConnector(BaseConnector):
    def __init__(self):
        self.source_id = "jjm"
        self.source_name = "Jal Jeevan Mission Portal"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 9 * * 6"  # Saturdays at 9am
        self.priority = 3

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="jjm_water_supply_2026",
                name="JJM Village Water Supply Schemes 2026",
                source_url="https://ejalshakti.gov.in/allocated_2026.csv",
                last_modified=datetime.now().strftime("%Y-%m-%d"),
                expected_format="csv",
                estimated_rows=5,
                checksum=None
            )
        ]

    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        t0 = time.time()
        local_dir = os.path.join(settings.RAW_DATA_DIR, self.source_id)
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, f"{dataset.dataset_id}.csv")
        
        logger.info("Running JJM connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["scheme_id", "village_name", "district", "state", "funds_allocated_inr", "sanction_date"]
        rows = [
            ["JJM-10041", "Garkha Village", "Saran", "Bihar", "4500000", "12-May-2026 12:00 AM"],
            ["JJM-10042", "Amritsar Rural", "Amritsar", "Punjab", "8900000", "20-May-2026 12:00 AM"]
        ]
        
        with open(local_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(headers)
            writer.writerows(rows)
            
        sha = hashlib.sha256()
        with open(local_path, "rb") as f:
            while chunk := f.read(8192):
                sha.update(chunk)
        sha_str = sha.hexdigest()
        
        staging = StagingDB()
        staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
        
        return FetchResult(
            dataset=dataset,
            local_path=local_path,
            sha256=sha_str,
            rows_fetched=len(rows),
            fetch_duration_seconds=time.time() - t0,
            success=True,
            error=None
        )

    def parse(self, result: FetchResult) -> int:
        if not result.success:
            return 0
            
        logger.info("Parsing JJM water supply dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                sid = row.get("scheme_id")
                
                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("sanction_date") or "",
                    "Contract Value": row.get("funds_allocated_inr") or "0",
                    "Published Date": row.get("sanction_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": sid,
                    "Organisation Name": "Ministry of Jal Shakti - JJM",
                    "Tender Description": f"Clean Water Tap Connections at Village: {row.get('village_name')}",
                    "Number of bids received": "3",
                    "Name of the selected bidder(s)": "Jal Shakti Contractors Association",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "270"
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "jjm",
                    "year": parse_year(row.get("sanction_date")),
                    "sl_no": "",
                    "aoc_date": row.get("sanction_date") or "",
                    "closing_date": "",
                    "title": f"JJM Scheme: {row.get('village_name')} Water Supply",
                    "ref_no": sid,
                    "tender_id": sid,
                    "org_name": "Public Health Engineering Department",
                    "detail_url": f"https://ejalshakti.gov.in/mock/scheme/{sid}",
                    "details": details,
                    "state": row.get("state"),
                    "district": row.get("district")
                }
                
                staged_rows.append({
                    "source_ref": sid,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
