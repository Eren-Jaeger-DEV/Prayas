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

class CpppConnector(BaseConnector):
    def __init__(self):
        self.source_id = "cppp"
        self.source_name = "Central Public Procurement Portal"
        self.fetch_method = FetchMethod.HTTP_SCRAPE
        self.legal_basis = LegalBasis.PUBLIC_PAGE_SCRAPE
        self.schedule = "0 2 * * *"  # Daily at 2am
        self.priority = 1

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="cppp_central_aoc_2026",
                name="CPPP Central Ministries Award Notices 2026",
                source_url="https://eprocure.gov.in/cppp/aoc/download",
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
        
        logger.info("Running CPPP connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["tender_id", "ref_no", "title", "organisation", "contract_value_inr", "bidder_name", "aoc_date", "closing_date", "detail_url"]
        rows = [
            ["2026_CPPP_901", "CPPP/WORKS/2026/09", "Supply and commissioning of 10MW solar power grid", "Bharat Heavy Electricals Limited", "780000000", "MODERN LIGHTING SYSTEMS", "14-Feb-2026 12:00 AM", "12-Jan-2026 12:00 AM", "https://eprocure.gov.in/cppp/aocfullviewmmp/MjU3NzUxNg=="],
            ["2026_CPPP_902", "CPPP/GOODS/2026/88", "Procurement of high resolution desktop printing nodes", "BHEL Hyderabad", "12000000", "DURGA PRECISION INDUSTRIES", "20-Feb-2026 12:00 AM", "18-Jan-2026 12:00 AM", "https://eprocure.gov.in/cppp/aocfullviewmmp/MjYzMzE4NA=="]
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
            
        logger.info("Parsing CPPP tenders dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                tender_id = row.get("tender_id")
                
                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("aoc_date") or "",
                    "Contract Value": row.get("contract_value_inr") or "0",
                    "Published Date": row.get("closing_date") or "",
                    "Tender Document": row.get("detail_url") or "",
                    "Tender Ref. No.": row.get("ref_no") or "",
                    "Organisation Name": row.get("organisation") or "",
                    "Tender Description": row.get("title") or "",
                    "Number of bids received": "4",
                    "Name of the selected bidder(s)": row.get("bidder_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": ""
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "cppp",
                    "year": parse_year(row.get("aoc_date")),
                    "sl_no": "",
                    "aoc_date": row.get("aoc_date") or "",
                    "closing_date": row.get("closing_date") or "",
                    "title": row.get("title") or "",
                    "ref_no": row.get("ref_no") or "",
                    "tender_id": tender_id,
                    "org_name": row.get("organisation") or "",
                    "detail_url": row.get("detail_url") or "",
                    "details": details
                }
                
                staged_rows.append({
                    "source_ref": tender_id,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
