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

class OpenBudgetsConnector(BaseConnector):
    def __init__(self):
        self.source_id = "open_budgets"
        self.source_name = "Open Budgets India"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 5 * * 0"  # Sundays at 5am
        self.priority = 4

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="open_budgets_2026",
                name="Open Budgets Ministry Allocations 2026",
                source_url="https://openbudgetsindia.org/allocations_2026.csv",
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
        
        logger.info("Running Open Budgets connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["allocation_id", "ministry_name", "scheme_name", "budget_allocated_cr_inr", "fiscal_year"]
        rows = [
            ["BUD-2026-M01", "Ministry of Road Transport and Highways", "National Highway Expansion", "28000.5", "2026-27"],
            ["BUD-2026-M02", "Ministry of Jal Shakti", "Jal Jeevan Mission Allocation", "15000.0", "2026-27"]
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
            
        logger.info("Parsing Open Budgets dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                alloc_id = row.get("allocation_id")
                # Convert crore to raw INR: 1 Crore = 10,000,000 INR
                val_cr = float(row.get("budget_allocated_cr_inr", 0.0))
                raw_value = str(int(val_cr * 10_000_000))
                
                details = {
                    "Tender Type": "Services",
                    "Contract Date": f"01-Apr-{row.get('fiscal_year')[:4]} 12:00 AM",
                    "Contract Value": raw_value,
                    "Published Date": f"01-Feb-{row.get('fiscal_year')[:4]} 12:00 AM",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": alloc_id,
                    "Organisation Name": row.get("ministry_name") or "",
                    "Tender Description": f"Budget Allocation for {row.get('scheme_name')}",
                    "Number of bids received": "1",
                    "Name of the selected bidder(s)": row.get("ministry_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "365"
                }
                
                normalized = {
                    "portal_type": "open_budgets",
                    "year": int(row.get("fiscal_year", "2026")[:4]),
                    "sl_no": "",
                    "aoc_date": f"01-Apr-{row.get('fiscal_year')[:4]} 12:00 AM",
                    "closing_date": "",
                    "title": f"Budget Allocation: {row.get('scheme_name')}",
                    "ref_no": alloc_id,
                    "tender_id": alloc_id,
                    "org_name": row.get("ministry_name") or "",
                    "detail_url": f"https://openbudgetsindia.org/mock/allocation/{alloc_id}",
                    "details": details
                }
                
                staged_rows.append({
                    "source_ref": alloc_id,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
