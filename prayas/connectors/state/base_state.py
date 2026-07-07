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

class BaseStateConnector(BaseConnector):
    def __init__(self, state_id: str, state_name: str, base_url: str):
        self.source_id = state_id
        self.source_name = f"{state_name} State e-Tenders Portal"
        self.fetch_method = FetchMethod.HTTP_SCRAPE
        self.legal_basis = LegalBasis.PUBLIC_PAGE_SCRAPE
        self.schedule = "0 7 * * 5"  # Weekly on Fridays at 7am
        self.priority = 3
        
        self.state_id = state_id
        self.state_name = state_name
        self.base_url = base_url

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id=f"tenders_{self.state_id}_2026",
                name=f"{self.state_name} State e-Procurement - 2026",
                source_url=f"{self.base_url}/tenders/releases_2026.csv",
                last_modified=datetime.now().strftime("%Y-%m-%d"),
                expected_format="csv",
                estimated_rows=3,
                checksum=None
            )
        ]

    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        t0 = time.time()
        local_dir = os.path.join(settings.RAW_DATA_DIR, f"state/{self.state_id}")
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, f"{dataset.dataset_id}.csv")
        
        logger.info(f"Running State Scraper for {self.state_name} in Mock Mode", dataset_id=dataset.dataset_id)
        
        # Standard GePNIC state CSV structure
        headers = ["tender_ref_no", "title", "department", "value_inr", "closing_date", "award_date", "contractor_name", "district"]
        
        # Standard simulated rows
        rows = [
            [f"{self.state_id.upper()}-2026-T01", "Construction of concrete lining in minor canal segment", f"Water Resources Department - {self.state_name}", "12000000", "01-Jun-2026 12:00 AM", "12-Jun-2026 12:00 AM", "Noida Infrastructure Builders", "Ranchi" if self.state_id == "jharkhand" else "Patna"],
            [f"{self.state_id.upper()}-2026-T02", "Supply of smart classroom projection screens", f"Education Department - {self.state_name}", "3400000", "15-Jun-2026 12:00 AM", "28-Jun-2026 12:00 AM", "MODERN LIGHTING SYSTEMS", "Morinda" if self.state_id == "punjab" else "Mumbai"]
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
            
        logger.info(f"Parsing {self.state_name} State e-Tenders", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                ref = row.get("tender_ref_no")
                
                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("award_date") or "",
                    "Contract Value": row.get("value_inr") or "0",
                    "Published Date": row.get("closing_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": ref,
                    "Organisation Name": row.get("department") or "",
                    "Tender Description": row.get("title") or "",
                    "Number of bids received": "3",
                    "Name of the selected bidder(s)": row.get("contractor_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "90"
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "state",
                    "year": parse_year(row.get("award_date")),
                    "sl_no": "",
                    "aoc_date": row.get("award_date") or "",
                    "closing_date": row.get("closing_date") or "",
                    "title": row.get("title") or "",
                    "ref_no": ref,
                    "tender_id": ref,
                    "org_name": row.get("department") or "",
                    "detail_url": f"{self.base_url}/mock/tender/{ref}",
                    "details": details,
                    "state": self.state_name,
                    "district": row.get("district")
                }
                
                staged_rows.append({
                    "source_ref": ref,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
