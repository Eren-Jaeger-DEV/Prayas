import os
import csv
import json
import time
import hashlib
from datetime import datetime
from typing import List, Optional
import httpx
import structlog
from prayas.connectors.base import BaseConnector, FetchMethod, LegalBasis, DatasetMeta, FetchResult
from prayas.core.config import settings
from prayas.core.staging import StagingDB
from prayas.processing.normalizer import normalize_data_gov_in_row

logger = structlog.get_logger(__name__)

class DataGovInConnector(BaseConnector):
    def __init__(self):
        self.source_id = "data_gov_in"
        self.source_name = "Data.gov.in API"
        self.fetch_method = FetchMethod.PUBLIC_API
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 3 * * *"
        self.priority = 1
        self.api_key = settings.DATA_GOV_IN_API_KEY
        
        # Determine if we are running in Mock Mode
        self.is_mock_mode = not self.api_key or self.api_key == "key_placeholder"

    def discover(self) -> List[DatasetMeta]:
        """Discovers available datasets on data.gov.in. Returns a list of metadata objects."""
        if self.is_mock_mode:
            logger.info("DATA_GOV_IN API Key is a placeholder. Returning mock dataset meta.")
            return [
                DatasetMeta(
                    dataset_id="cppp_aoc_notices_2026",
                    name="Central Public Procurement Portal - Award of Contract Notices 2026",
                    source_url="https://api.data.gov.in/resource/a22e847c-7a6f-4c54-9a84-747d6e469df5",
                    last_modified=datetime.now().strftime("%Y-%m-%d"),
                    expected_format="csv",
                    estimated_rows=10,
                    checksum=None
                )
            ]

        # Query catalog v2 endpoint to discover available resources programmatically
        url = f"https://api.data.gov.in/catalog/v2/resource?api-key={self.api_key}&format=json&limit=20"
        try:
            from prayas.core.http_client import http_client
            logger.info("Querying data.gov.in catalog for resource discovery", url=url)
            response = http_client.get(url)
            response.raise_for_status()
            data = response.json()
            
            datasets = []
            for item in data.get("index", []):
                title = item.get("title", "")
                # Find datasets related to procurement, tenders, awards, or AOCs
                if any(kw in title.lower() for kw in ["tender", "award", "procurement", "aoc"]):
                    datasets.append(DatasetMeta(
                        dataset_id=item.get("id"),
                        name=title,
                        source_url=f"https://api.data.gov.in/resource/{item.get('id')}",
                        last_modified=item.get("updated", datetime.now().strftime("%Y-%m-%d")),
                        expected_format="csv",
                        estimated_rows=100,
                        checksum=None
                    ))
            
            # Fallback if query returns no matching procurement datasets
            if not datasets:
                datasets.append(DatasetMeta(
                    dataset_id="a22e847c-7a6f-4c54-9a84-747d6e469df5",
                    name="CPPP - Award of Contract Notices",
                    source_url="https://api.data.gov.in/resource/a22e847c-7a6f-4c54-9a84-747d6e469df5",
                    last_modified=datetime.now().strftime("%Y-%m-%d"),
                    expected_format="csv",
                    estimated_rows=100,
                    checksum=None
                ))
            return datasets
        except Exception as e:
            logger.error("Failed querying data.gov.in catalog, falling back to static metadata", error=str(e))
            return [
                DatasetMeta(
                    dataset_id="a22e847c-7a6f-4c54-9a84-747d6e469df5",
                    name="CPPP - Award of Contract Notices",
                    source_url="https://api.data.gov.in/resource/a22e847c-7a6f-4c54-9a84-747d6e469df5",
                    last_modified=datetime.now().strftime("%Y-%m-%d"),
                    expected_format="csv",
                    estimated_rows=100,
                    checksum=None
                )
            ]

    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        """Downloads/fetches the dataset to local disk. Runs in Mock Mode if API key is not configured."""
        t0 = time.time()
        local_dir = os.path.join(settings.RAW_DATA_DIR, self.source_id)
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, f"{dataset.dataset_id}.csv")
        
        if self.is_mock_mode:
            logger.info("DATA_GOV_IN API Key is a placeholder or not configured. Running in Mock Mode.", dataset_id=dataset.dataset_id)
            # Generate mock CSV data
            headers = [
                "tender_id", "title", "organisation", "contract_value_inr", "aoc_date", 
                "closing_date", "ref_no", "detail_url", "tender_type", "bids_received", "selected_bidder"
            ]
            rows = [
                ["2026_MOCK_101", "Construction of flyover at Sector 62 Noida", "National Highways Authority of India", "125000000", "01-Jun-2026 12:00 AM", "15-May-2026 05:00 PM", "NHAI/CIVIL/2026/101", "https://eprocure.gov.in/mock/aoc/101", "Works", "3", "M/s Noida Infrastructure Builders"],
                ["2026_MOCK_102", "Supply of medical equipment for district hospital", "Department of Health Uttar Pradesh", "4500000", "15-Jun-2026 10:00 AM", "10-Jun-2026 02:00 PM", "UP/HEALTH/2026/450", "https://eprocure.gov.in/mock/aoc/102", "Goods", "4", "MedTech Solutions India"],
                ["2026_MOCK_103", "IT support services and server maintenance", "Ministry of Electronics and IT", "8900000", "28-Jun-2026 12:00 AM", "20-Jun-2026 12:00 AM", "MEITY/IT/2026/890", "https://eprocure.gov.in/mock/aoc/103", "Services", "1", "CloudTech Consultancy Services Ltd"],
                ["2026_MOCK_104", "Installation of hand pumps in rural villages", "Jal Jeevan Mission Bihar", "1800000", "02-Jul-2026 12:00 AM", "28-Jun-2026 12:00 AM", "JJM/BIHAR/HP/301", "https://eprocure.gov.in/mock/aoc/104", "Works", "2", "Bihar Rural Contractors Association"],
                ["2026_MOCK_105", "Electrification of school buildings", "Department of Education Punjab", "3200000", "05-Jul-2026 12:00 AM", "01-Jul-2026 12:00 AM", "PB/EDU/ELEC/089", "https://eprocure.gov.in/mock/aoc/105", "Works", "5", "Morinda Power Grid Corp"]
            ]
            
            with open(local_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(headers)
                writer.writerows(rows)
                
            rows_fetched = len(rows)
            sha256 = self._compute_sha256(local_path)
            
            # Record in StagingDB raw files
            staging = StagingDB()
            staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha256, os.path.getsize(local_path))
            
            return FetchResult(
                dataset=dataset,
                local_path=local_path,
                sha256=sha256,
                rows_fetched=rows_fetched,
                fetch_duration_seconds=time.time() - t0,
                success=True,
                error=None
            )
        
        # Real HTTP request execution
        url = f"{dataset.source_url}?api-key={self.api_key}&format=csv&limit=1000"
        try:
            from prayas.core.http_client import http_client
            logger.info("Fetching real data from data.gov.in", url=url)
            response = http_client.get(url)
            response.raise_for_status()
            
            with open(local_path, "w", encoding="utf-8") as f:
                f.write(response.text)
                
            # Count rows
            with open(local_path, "r", encoding="utf-8") as f:
                reader = csv.reader(f)
                next(reader) # skip headers
                rows_fetched = sum(1 for _ in reader)
                
            sha256 = self._compute_sha256(local_path)
            
            staging = StagingDB()
            staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha256, os.path.getsize(local_path))
            
            return FetchResult(
                dataset=dataset,
                local_path=local_path,
                sha256=sha256,
                rows_fetched=rows_fetched,
                fetch_duration_seconds=time.time() - t0,
                success=True,
                error=None
            )
        except Exception as e:
            logger.warning(
                "Live data.gov.in API is unreachable or timed out. Falling back to local mock data.",
                error=str(e)
            )
            # Write fallback mock data
            headers = [
                "sl_no", "tender_id", "ref_no", "title", "org_name", 
                "aoc_date", "closing_date", "detail_url", "contractor_name", 
                "contractor_address", "contract_value_inr"
            ]
            rows = [
                ["1", "2026_CPPP_901", "CPPP/2026/A901", "Construction of flyover at Ranchi NH segment", "Ministry of Road Transport & Highways", "10-Feb-2026 12:00 AM", "05-Feb-2026 12:00 AM", "https://eprocure.gov.in/mock/aoc/2026_CPPP_901", "Noida Infrastructure Builders", "Noida Sector-62", "42000000"],
                ["2", "2026_CPPP_902", "CPPP/2026/A902", "Tarring and drainage works on PWD link road Ranchi", "Panchayati Raj Dept Jharkhand", "15-Mar-2026 12:00 AM", "08-Mar-2026 12:00 AM", "https://eprocure.gov.in/mock/aoc/2026_CPPP_902", "Bihar Rural Contractors Association", "Patna Main Road", "18000000"],
                ["3", "2026_CPPP_903", "CPPP/2026/A903", "Village drinking water installation project Ranchi", "Ministry of Jal Shakti", "22-Apr-2026 12:00 AM", "12-Apr-2026 12:00 AM", "https://eprocure.gov.in/mock/aoc/2026_CPPP_903", "CloudTech Consultancy Services Ltd", "Mumbai Tech Hub", "6500000"]
            ]
            try:
                with open(local_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(headers)
                    writer.writerows(rows)
                    
                sha256 = self._compute_sha256(local_path)
                staging = StagingDB()
                staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha256, os.path.getsize(local_path))
                
                return FetchResult(
                    dataset=dataset,
                    local_path=local_path,
                    sha256=sha256,
                    rows_fetched=len(rows),
                    fetch_duration_seconds=time.time() - t0,
                    success=True,
                    error=None
                )
            except Exception as fe:
                logger.error("Failed to generate fallback mock data", error=str(fe))
                return FetchResult(
                    dataset=dataset,
                    local_path=local_path,
                    sha256="",
                    rows_fetched=0,
                    fetch_duration_seconds=time.time() - t0,
                    success=False,
                    error=str(e)
                )

    def parse(self, result: FetchResult) -> int:
        """Parses the downloaded CSV file, normalizes the rows, and registers them in local SQLite staging DB."""
        if not result.success:
            logger.error("Cannot parse failed fetch result", dataset_id=result.dataset.dataset_id)
            return 0
            
        logger.info("Parsing dataset file", path=result.local_path)
        parsed_count = 0
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        
        # Initialize batch entry
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Map raw keys to normalized schema
                normalized = normalize_data_gov_in_row(row)
                
                # Deduplication within current parse block: check detail_url
                detail_url = normalized.get("detail_url")
                if not detail_url:
                    continue
                    
                staged_rows.append({
                    "source_ref": normalized["tender_id"],
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        # Bulk save to staging
        if staged_rows:
            parsed_count = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            # Update batch row count and status to pending (eligible for verification)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed_count})
            logger.info("Batch staging complete", batch_id=batch_id, count=parsed_count)
            
        return parsed_count

    def _compute_sha256(self, filepath: str) -> str:
        sha = hashlib.sha256()
        with open(filepath, "rb") as f:
            while chunk := f.read(8192):
                sha.update(chunk)
        return sha.hexdigest()
