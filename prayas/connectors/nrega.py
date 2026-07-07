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

class NregaConnector(BaseConnector):
    def __init__(self):
        self.source_id = "nrega"
        self.source_name = "NREGA MIS Panchayat Work List"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 6 * * 4"  # Thursdays at 6am
        self.priority = 3

    def discover(self) -> List[DatasetMeta]:
        return [
            DatasetMeta(
                dataset_id="nrega_works_bihar_2026",
                name="NREGA Panchayat Work Orders - Bihar 2026",
                source_url="http://nrega.nic.in/netnrega/bihar_2026.csv",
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
        
        logger.info("Running NREGA connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["work_code", "panchayat_name", "work_description", "wage_cost_inr", "material_cost_inr", "status", "start_date"]
        rows = [
            ["BR-09-W01", "Garkha Panchayat", "Desilting and cleanup of community water pond", "150000", "50000", "Ongoing", "05-May-2026 12:00 AM"],
            ["BR-09-W02", "Dighwara Panchayat", "Plantation of fruit trees along canal embankment", "80000", "20000", "Completed", "12-Apr-2026 12:00 AM"],
            ["BR-09-W03", "Sonpur Panchayat", "Construction of concrete check dam for irrigation", "350000", "250000", "Ongoing", "20-Jun-2026 12:00 AM"]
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
            
        logger.info("Parsing NREGA work list dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                work_code = row.get("work_code")
                panchayat = row.get("panchayat_name")
                wage = int(row.get("wage_cost_inr", 0))
                material = int(row.get("material_cost_inr", 0))
                total_cost = wage + material
                
                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("start_date") or "",
                    "Contract Value": str(total_cost),
                    "Published Date": row.get("start_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": work_code,
                    "Organisation Name": f"MGNREGA - Bihar State - {panchayat}",
                    "Tender Description": row.get("work_description") or "",
                    "Number of bids received": "1",
                    "Name of the selected bidder(s)": "Gram Panchayat Workers",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "180"
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "nrega",
                    "year": parse_year(row.get("start_date")),
                    "sl_no": "",
                    "aoc_date": row.get("start_date") or "",
                    "closing_date": "",
                    "title": f"NREGA Project: {row.get('work_description')}",
                    "ref_no": work_code,
                    "tender_id": work_code,
                    "org_name": f"Panchayati Raj Dept - {panchayat}",
                    "detail_url": f"https://nrega.nic.in/mock/work/{work_code}",
                    "details": details,
                    "state": "Bihar",
                    "district": "Saran"
                }
                
                staged_rows.append({
                    "source_ref": work_code,
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
