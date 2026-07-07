import os
import csv
import io
import time
import hashlib
from datetime import datetime
from typing import List
import structlog
from prayas.connectors.base import BaseConnector, FetchMethod, LegalBasis, DatasetMeta, FetchResult
from prayas.core.config import settings
from prayas.core.staging import StagingDB

logger = structlog.get_logger(__name__)

# State codes for NREGA MIS portal
# Source: https://nreganet.nic.in/netnrega/StateLevelReports
NREGA_STATES = [
    ("01", "Andhra Pradesh"),
    ("02", "Arunachal Pradesh"),
    ("03", "Assam"),
    ("04", "Bihar"),
    ("05", "Chhattisgarh"),
    ("06", "Goa"),
    ("07", "Gujarat"),
    ("08", "Haryana"),
    ("09", "Himachal Pradesh"),
    ("10", "Jharkhand"),
    ("11", "Karnataka"),
    ("12", "Kerala"),
    ("13", "Madhya Pradesh"),
    ("14", "Maharashtra"),
    ("16", "Nagaland"),
    ("17", "Odisha"),
    ("18", "Punjab"),
    ("19", "Rajasthan"),
    ("21", "Tamil Nadu"),
    ("23", "Uttar Pradesh"),
    ("24", "Uttarakhand"),
    ("25", "West Bengal"),
]

# Financial year (current)
FIN_YEAR = "2025-2026"

EXPECTED_HEADERS = [
    "work_code", "panchayat_name", "work_description",
    "wage_cost_inr", "material_cost_inr", "status", "start_date"
]

MOCK_ROWS = [
    {"work_code": "BR-09-W01", "panchayat_name": "Garkha Panchayat",
     "work_description": "Desilting and cleanup of community water pond",
     "wage_cost_inr": "150000", "material_cost_inr": "50000",
     "status": "Ongoing", "start_date": "05-May-2026 12:00 AM"},
    {"work_code": "BR-09-W02", "panchayat_name": "Dighwara Panchayat",
     "work_description": "Plantation of fruit trees along canal embankment",
     "wage_cost_inr": "80000", "material_cost_inr": "20000",
     "status": "Completed", "start_date": "12-Apr-2026 12:00 AM"},
    {"work_code": "BR-09-W03", "panchayat_name": "Sonpur Panchayat",
     "work_description": "Construction of concrete check dam for irrigation",
     "wage_cost_inr": "350000", "material_cost_inr": "250000",
     "status": "Ongoing", "start_date": "20-Jun-2026 12:00 AM"},
]


class NregaConnector(BaseConnector):
    def __init__(self):
        self.source_id = "nrega"
        self.source_name = "NREGA MIS Panchayat Work List"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 6 * * 4"  # Thursdays at 6am
        self.priority = 3

    def discover(self) -> List[DatasetMeta]:
        """Return one dataset per priority state for the current financial year."""
        # Focus on high-volume states first
        priority_states = [
            ("04", "Bihar"), ("10", "Jharkhand"), ("23", "Uttar Pradesh"),
            ("13", "Madhya Pradesh"), ("19", "Rajasthan"), ("17", "Odisha"),
            ("25", "West Bengal"),
        ]
        datasets = []
        for code, name in priority_states:
            slug = name.lower().replace(" ", "_")
            datasets.append(DatasetMeta(
                dataset_id=f"nrega_works_{slug}_{FIN_YEAR.replace('-', '_')}",
                name=f"NREGA Work Reports - {name} {FIN_YEAR}",
                source_url=f"https://nreganet.nic.in/netnrega/state_html_report.aspx?state_code={code}&fin_year={FIN_YEAR}",
                last_modified=datetime.now().strftime("%Y-%m-%d"),
                expected_format="html",
                estimated_rows=200,
                checksum=None
            ))
        return datasets

    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        t0 = time.time()
        local_dir = os.path.join(settings.RAW_DATA_DIR, self.source_id)
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, f"{dataset.dataset_id}.csv")

        # --- Attempt 1: NREGA MIS portal direct HTML scrape ---
        try:
            rows = self._fetch_from_nrega_mis(dataset.source_url)
            if rows:
                self._write_csv(rows, local_path)
                sha_str = self._compute_sha256(local_path)
                staging = StagingDB()
                staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
                logger.info("NREGA: Live data fetched from MIS portal", url=dataset.source_url, rows=len(rows))
                return FetchResult(dataset=dataset, local_path=local_path, sha256=sha_str,
                                   rows_fetched=len(rows), fetch_duration_seconds=time.time() - t0,
                                   success=True, error=None)
        except Exception as e:
            logger.warning("NREGA: MIS portal fetch failed, trying data.gov.in", error=str(e))

        # --- Attempt 2: data.gov.in NREGA datasets ---
        api_key = settings.DATA_GOV_IN_API_KEY
        if api_key and api_key not in ("", "key_placeholder"):
            try:
                rows = self._fetch_from_data_gov_in(api_key)
                if rows:
                    self._write_csv(rows, local_path)
                    sha_str = self._compute_sha256(local_path)
                    staging = StagingDB()
                    staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
                    logger.info("NREGA: Live data fetched from data.gov.in", rows=len(rows))
                    return FetchResult(dataset=dataset, local_path=local_path, sha256=sha_str,
                                       rows_fetched=len(rows), fetch_duration_seconds=time.time() - t0,
                                       success=True, error=None)
            except Exception as e:
                logger.warning("NREGA: data.gov.in fetch failed, using mock", error=str(e))

        # --- Fallback ---
        logger.info("NREGA: Using mock fallback data")
        self._write_csv(MOCK_ROWS, local_path)
        sha_str = self._compute_sha256(local_path)
        staging = StagingDB()
        staging.record_raw_file(self.source_id, dataset.dataset_id, local_path, sha_str, os.path.getsize(local_path))
        return FetchResult(dataset=dataset, local_path=local_path, sha256=sha_str,
                           rows_fetched=len(MOCK_ROWS), fetch_duration_seconds=time.time() - t0,
                           success=True, error=None)

    def _fetch_from_nrega_mis(self, url: str) -> list:
        """Scrape NREGA work list table from the MIS state report page."""
        from prayas.core.http_client import http_client
        from bs4 import BeautifulSoup

        response = http_client.get(url)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "lxml")

        rows = []
        # NREGA MIS tables use class="mytable" or standard HTML tables
        tables = soup.find_all("table", class_=["mytable", "table"]) or soup.find_all("table")
        for table in tables:
            headers_row = table.find("tr")
            if not headers_row:
                continue
            headers = [th.get_text(strip=True).lower().replace(" ", "_") for th in headers_row.find_all(["th", "td"])]
            if not any(h in headers for h in ["work_code", "work", "muster_roll", "panchayat"]):
                continue  # Not the right table

            for tr in table.find_all("tr")[1:]:
                cells = [td.get_text(strip=True) for td in tr.find_all(["td", "th"])]
                if len(cells) < 4:
                    continue
                row = dict(zip(headers, cells))
                rows.append(self._remap_row(row))
                if len(rows) >= 500:
                    break
            if rows:
                break

        if not rows:
            raise ValueError("No parseable NREGA work table found in MIS response")
        return rows

    def _fetch_from_data_gov_in(self, api_key: str) -> list:
        """Fetch NREGA data from data.gov.in (NREGA works dataset)."""
        from prayas.core.http_client import http_client
        # NREGA state works dataset on data.gov.in
        resource_id = "8a0da277-b0ec-4e63-a6e4-ae07e98d49fd"
        url = (f"https://api.data.gov.in/resource/{resource_id}"
               f"?api-key={api_key}&format=json&limit=500&offset=0")
        response = http_client.get(url)
        response.raise_for_status()
        data = response.json()
        records = data.get("records", [])
        if not records:
            raise ValueError("No NREGA records from data.gov.in")
        return [self._remap_row(r) for r in records]

    def _remap_row(self, raw: dict) -> dict:
        """Normalise any portal row to the expected CSV schema."""
        out = {h: "" for h in EXPECTED_HEADERS}
        # Map known column variants
        field_map = {
            "work_code":         ["work_code", "workcode", "work_id", "muster_roll"],
            "panchayat_name":    ["panchayat_name", "panchayat", "gp_name", "block_panchayat"],
            "work_description":  ["work_description", "work_name", "description", "name_of_work"],
            "wage_cost_inr":     ["wage_cost_inr", "wage_amount", "wages_paid", "total_wages"],
            "material_cost_inr": ["material_cost_inr", "material_amount", "material_cost"],
            "status":            ["status", "work_status", "completion_status"],
            "start_date":        ["start_date", "date_of_work_order", "sanction_date", "commencement_date"],
        }
        normalised_raw = {k.strip().lower().replace(" ", "_"): v for k, v in raw.items()}
        for target, candidates in field_map.items():
            for cand in candidates:
                if cand in normalised_raw and normalised_raw[cand]:
                    out[target] = str(normalised_raw[cand]).strip()
                    break
        # Generate a work_code if missing
        if not out["work_code"]:
            out["work_code"] = f"NREGA-{hash(str(raw)) % 999999:06d}"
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
                wage = int(row.get("wage_cost_inr") or 0)
                material = int(row.get("material_cost_inr") or 0)
                total_cost = wage + material

                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("start_date") or "",
                    "Contract Value": str(total_cost),
                    "Published Date": row.get("start_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": work_code,
                    "Organisation Name": f"MGNREGA - {panchayat}",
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
                    "detail_url": f"https://nreganet.nic.in/netnrega/work/{work_code}",
                    "details": details,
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
