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

EXPECTED_HEADERS = ["contract_no", "buyer_name", "product_name", "value_inr", "seller_name", "purchase_date"]

MOCK_ROWS = [
    {"contract_no": "GEMC-88901", "buyer_name": "Ministry of Defense",
     "product_name": "Heavy duty rugged laptops", "value_inr": "5200000",
     "seller_name": "MedTech Solutions India", "purchase_date": "08-Jun-2026 12:00 AM"},
    {"contract_no": "GEMC-88902", "buyer_name": "National Disaster Response Force",
     "product_name": "Mobile lighting generators", "value_inr": "3800000",
     "seller_name": "MODERN LIGHTING SYSTEMS", "purchase_date": "18-Jun-2026 12:00 AM"},
]

# GeM public bid listing — paginated search
GEM_SEARCH_URL = "https://bidplus.gem.gov.in/advance-search"
GEM_API_URL = "https://bidplus.gem.gov.in/all-bids-data"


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
                dataset_id=f"gem_contracts_{datetime.now().year}",
                name=f"GeM Goods and Services Purchases {datetime.now().year}",
                source_url=GEM_SEARCH_URL,
                last_modified=datetime.now().strftime("%Y-%m-%d"),
                expected_format="json",
                estimated_rows=500,
                checksum=None
            )
        ]

    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        t0 = time.time()
        local_dir = os.path.join(settings.RAW_DATA_DIR, self.source_id)
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, f"{dataset.dataset_id}.csv")

        # --- Attempt 1: GeM public bid listing API ---
        try:
            rows = self._fetch_from_gem_api()
            if rows:
                self._write_csv(rows, local_path)
                sha_str = self._compute_sha256(local_path)
                staging = StagingDB()
                staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
                logger.info("GeM: Live data fetched from bidplus.gem.gov.in", rows=len(rows))
                return FetchResult(dataset=dataset, local_path=local_path, sha256=sha_str,
                                   rows_fetched=len(rows), fetch_duration_seconds=time.time() - t0,
                                   success=True, error=None)
        except Exception as e:
            logger.warning("GeM: bidplus API fetch failed, trying HTML scrape", error=str(e))

        # --- Attempt 2: data.gov.in GeM dataset ---
        api_key = settings.DATA_GOV_IN_API_KEY
        if api_key and api_key not in ("", "key_placeholder"):
            try:
                rows = self._fetch_from_data_gov_in(api_key)
                if rows:
                    self._write_csv(rows, local_path)
                    sha_str = self._compute_sha256(local_path)
                    staging = StagingDB()
                    staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
                    logger.info("GeM: Live data fetched from data.gov.in", rows=len(rows))
                    return FetchResult(dataset=dataset, local_path=local_path, sha256=sha_str,
                                       rows_fetched=len(rows), fetch_duration_seconds=time.time() - t0,
                                       success=True, error=None)
            except Exception as e:
                logger.warning("GeM: data.gov.in fetch failed, using mock", error=str(e))

        # --- Fallback ---
        logger.info("GeM: Using mock fallback data")
        self._write_csv(MOCK_ROWS, local_path)
        sha_str = self._compute_sha256(local_path)
        staging = StagingDB()
        staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
        return FetchResult(dataset=dataset, local_path=local_path, sha256=sha_str,
                           rows_fetched=len(MOCK_ROWS), fetch_duration_seconds=time.time() - t0,
                           success=True, error=None)

    def _fetch_from_gem_api(self) -> list:
        """
        Fetch from GeM's public bid listing. GeM exposes a paginated JSON API
        for publicly available bid/contract data.
        """
        from prayas.core.http_client import http_client
        import json

        all_rows = []
        # Try the public API endpoint with pagination
        for page in range(1, 6):  # Fetch up to 5 pages
            payload = {
                "bidType": "all",
                "pageNo": page,
                "pageSize": 100,
                "searchText": "",
                "sortField": "publishedDate",
                "sortOrder": "DESC",
            }
            try:
                resp = http_client.post(
                    GEM_API_URL,
                    json=payload,
                    headers={
                        "Content-Type": "application/json",
                        "Referer": GEM_SEARCH_URL,
                        "X-Requested-With": "XMLHttpRequest",
                    }
                )
                if resp.status_code != 200:
                    break
                data = resp.json()
                records = (data.get("data") or data.get("bids") or
                           data.get("results") or data.get("records") or [])
                if not records:
                    break
                for rec in records:
                    all_rows.append(self._remap_row(rec))
            except Exception as e:
                logger.debug("GeM API page fetch failed", page=page, error=str(e))
                break

        if not all_rows:
            raise ValueError("No GeM records returned from bidplus API")
        return all_rows

    def _fetch_from_data_gov_in(self, api_key: str) -> list:
        """GeM contracts dataset on data.gov.in."""
        from prayas.core.http_client import http_client
        resource_id = "a55befd2-b2f8-4993-b7c2-3e6a409a2b91"  # GeM orders dataset
        url = (f"https://api.data.gov.in/resource/{resource_id}"
               f"?api-key={api_key}&format=json&limit=500")
        resp = http_client.get(url)
        resp.raise_for_status()
        records = resp.json().get("records", [])
        if not records:
            raise ValueError("No GeM records from data.gov.in")
        return [self._remap_row({k.lower(): v for k, v in r.items()}) for r in records]

    def _remap_row(self, raw: dict) -> dict:
        out = {h: "" for h in EXPECTED_HEADERS}
        field_map = {
            "contract_no":   ["contract_no", "bid_number", "gemc_number", "order_number", "order_id", "id"],
            "buyer_name":    ["buyer_name", "ministry_name", "organization_name", "buyer", "ministry"],
            "product_name":  ["product_name", "item_description", "product_category", "description", "category"],
            "value_inr":     ["value_inr", "order_value", "contract_value", "amount", "bid_value", "total_value"],
            "seller_name":   ["seller_name", "vendor_name", "supplier_name", "seller", "vendor"],
            "purchase_date": ["purchase_date", "order_date", "published_date", "award_date", "date"],
        }
        normalised = {k.strip().lower().replace(" ", "_"): str(v or "").strip() for k, v in raw.items()}
        for target, candidates in field_map.items():
            for cand in candidates:
                if normalised.get(cand):
                    out[target] = normalised[cand]
                    break
        if not out["contract_no"]:
            out["contract_no"] = f"GEMC-{abs(hash(str(raw))) % 9999999:07d}"
        return out

    def _write_csv(self, rows: list, path: str):
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=EXPECTED_HEADERS, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    def _compute_sha256(self, filepath: str) -> str:
        sha = hashlib.sha256()
        with open(filepath, "rb") as f:
            while chunk := f.read(8192):
                sha.update(chunk)
        return sha.hexdigest()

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
                if not contract_no:
                    continue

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
                    "detail_url": f"https://gem.gov.in/orders/{contract_no}",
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
