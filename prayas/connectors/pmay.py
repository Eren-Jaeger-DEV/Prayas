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

class PmayConnector(BaseConnector):
    def __init__(self):
        self.source_id = "pmay"
        self.source_name = "Pradhan Mantri Awas Yojana"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 8 * * 6"  # Saturdays at 8am
        self.priority = 4

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="pmay_housing_2026",
                name="PMAY Rural Housing Project Allocations 2026",
                source_url="https://pmayg.nic.in/allocated_2026.csv",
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
        
        logger.info("Running PMAY connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["project_id", "beneficiary_name", "state", "district", "allocated_amount_inr", "sanction_date"]
        rows = [
            ["PMAY-99081", "Ram Singh", "Bihar", "Patna", "120000", "01-May-2026 12:00 AM"],
            ["PMAY-99082", "Sita Devi", "Bihar", "Saran", "120000", "10-May-2026 12:00 AM"]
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
            
        logger.info("Parsing PMAY housing dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                pid = row.get("project_id")
                
                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("sanction_date") or "",
                    "Contract Value": row.get("allocated_amount_inr") or "120000",
                    "Published Date": row.get("sanction_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": pid,
                    "Organisation Name": "Ministry of Rural Development - PMAYG",
                    "Tender Description": f"PMAY Housing Unit for Beneficiary: {row.get('beneficiary_name')}",
                    "Number of bids received": "1",
                    "Name of the selected bidder(s)": row.get("beneficiary_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "180"
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "pmay",
                    "year": parse_year(row.get("sanction_date")),
                    "sl_no": "",
                    "aoc_date": row.get("sanction_date") or "",
                    "closing_date": "",
                    "title": f"PMAY House: {row.get('beneficiary_name')}",
                    "ref_no": pid,
                    "tender_id": pid,
                    "org_name": "Rural Development Department",
                    "detail_url": f"https://pmayg.nic.in/mock/house/{pid}",
                    "details": details,
                    "state": row.get("state"),
                    "district": row.get("district")
                }
                
                staged_rows.append({
                    "source_ref": pid,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
