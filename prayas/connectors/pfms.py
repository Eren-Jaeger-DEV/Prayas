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

class PfmsConnector(BaseConnector):
    def __init__(self):
        self.source_id = "pfms"
        self.source_name = "Public Financial Management System"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 6 * * 3"  # Wednesdays at 6am
        self.priority = 3

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="pfms_payments_2026",
                name="PFMS Scheme Payments Releases 2026",
                source_url="https://pfms.nic.in/payments/releases_2026.csv",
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
        
        logger.info("Running PFMS connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["transaction_id", "scheme_name", "agency_name", "amount_released_inr", "district", "state", "release_date"]
        rows = [
            ["TXN-2026-9901", "Jal Jeevan Mission", "Jal Sahayata Agency", "15000000", "Patna", "Bihar", "01-Jun-2026 12:00 AM"],
            ["TXN-2026-9902", "Pradhan Mantri Awas Yojana", "Rural Housing Board", "8000000", "Ranchi", "Jharkhand", "15-Jun-2026 12:00 AM"]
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
            
        logger.info("Parsing PFMS payments dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                tx_id = row.get("transaction_id")
                
                details = {
                    "Tender Type": "Services",
                    "Contract Date": row.get("release_date") or "",
                    "Contract Value": row.get("amount_released_inr") or "0",
                    "Published Date": row.get("release_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": tx_id,
                    "Organisation Name": f"PFMS Scheme: {row.get('scheme_name')}",
                    "Tender Description": f"Payment release to {row.get('agency_name')} under {row.get('scheme_name')}",
                    "Number of bids received": "1",
                    "Name of the selected bidder(s)": row.get("agency_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": ""
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "pfms",
                    "year": parse_year(row.get("release_date")),
                    "sl_no": "",
                    "aoc_date": row.get("release_date") or "",
                    "closing_date": "",
                    "title": f"PFMS Payment: {row.get('scheme_name')}",
                    "ref_no": tx_id,
                    "tender_id": tx_id,
                    "org_name": "Ministry of Finance",
                    "detail_url": f"https://pfms.nic.in/mock/payment/{tx_id}",
                    "details": details,
                    "state": row.get("state"),
                    "district": row.get("district")
                }
                
                staged_rows.append({
                    "source_ref": tx_id,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
