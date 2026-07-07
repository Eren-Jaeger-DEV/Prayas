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

class GemConnector(BaseConnector):
    def __init__(self):
        self.source_id = "gem"
        self.source_name = "Government e-Marketplace"
        self.fetch_method = FetchMethod.HTTP_SCRAPE
        self.legal_basis = LegalBasis.PUBLIC_PAGE_SCRAPE
        self.schedule = "0 3 * * *"  # Daily at 3am
        self.priority = 2

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="gem_contracts_2026",
                name="GeM Goods and Services Purchases 2026",
                source_url="https://gem.gov.in/contracts/releases_2026.csv",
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
        
        logger.info("Running GeM connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["contract_no", "buyer_name", "product_name", "value_inr", "seller_name", "purchase_date"]
        rows = [
            ["GEMC-88901", "Ministry of Defense", "Heavy duty rugged laptops", "5200000", "MedTech Solutions India", "08-Jun-2026 12:00 AM"],
            ["GEMC-88902", "National Disaster Response Force", "Mobile lighting generators", "3800000", "MODERN LIGHTING SYSTEMS", "18-Jun-2026 12:00 AM"]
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
            
        logger.info("Parsing GeM contracts dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                contract_no = row.get("contract_no")
                
                details = {
                    "Tender Type": "Goods",
                    "Contract Date": row.get("purchase_date") or "",
                    "Contract Value": row.get("value_inr") or "0",
                    "Published Date": row.get("purchase_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": contract_no,
                    "Organisation Name": row.get("buyer_name") or "",
                    "Tender Description": f"GeM Purchase: {row.get('product_name')}",
                    "Number of bids received": "2",
                    "Name of the selected bidder(s)": row.get("seller_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "30"
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "gem",
                    "year": parse_year(row.get("purchase_date")),
                    "sl_no": "",
                    "aoc_date": row.get("purchase_date") or "",
                    "closing_date": "",
                    "title": f"GeM Contract: {row.get('product_name')}",
                    "ref_no": contract_no,
                    "tender_id": contract_no,
                    "org_name": row.get("buyer_name") or "",
                    "detail_url": f"https://gem.gov.in/mock/contract/{contract_no}",
                    "details": details
                }
                
                staged_rows.append({
                    "source_ref": contract_no,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
