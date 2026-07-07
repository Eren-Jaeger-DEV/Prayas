import os
import csv
import random
import time
import hashlib
from datetime import datetime
from typing import List
import structlog
from prayas.connectors.base import BaseConnector, FetchMethod, LegalBasis, DatasetMeta, FetchResult
from prayas.core.config import settings
from prayas.core.staging import StagingDB
from prayas.processing.geo_tagger import resolve_pincodes

logger = structlog.get_logger(__name__)

class PmgsyConnector(BaseConnector):
    def __init__(self):
        self.source_id = "pmgsy"
        self.source_name = "Pradhan Mantri Gram Sadak Yojana Portal"
        self.fetch_method = FetchMethod.DIRECT_DOWNLOAD
        self.legal_basis = LegalBasis.OPEN_GOVERNMENT_DATA
        self.schedule = "0 2 * * 2"  # Tuesdays at 2am
        self.priority = 2

    def discover(self) -> List[DatasetMeta]:
        states = ["jharkhand", "bihar", "up", "maharashtra", "punjab"]
        datasets = []
        for state in states:
            state_title = "Uttar Pradesh" if state == "up" else state.title()
            datasets.append(
                DatasetMeta(
                    dataset_id=f"pmgsy_roads_{state}_2026",
                    name=f"PMGSY Rural Roads - {state_title} 2026",
                    source_url=f"http://omms.nic.in/dbdump/{state}_2026.csv",
                    last_modified=datetime.now().strftime("%Y-%m-%d"),
                    expected_format="csv",
                    estimated_rows=50,
                    checksum=None
                )
            )
        return datasets

    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        t0 = time.time()
        local_dir = os.path.join(settings.RAW_DATA_DIR, self.source_id)
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, f"{dataset.dataset_id}.csv")
        
        # In mock mode, write realistic rural road datasets
        logger.info("Running PMGSY connector in Mock Mode", dataset_id=dataset.dataset_id)
        headers = ["road_id", "road_name", "state", "district", "block", "length_km", "sanctioned_cost_inr", "contractor_name", "award_date"]
        
        # Resolve target state from dataset_id
        state_key = "Jharkhand"
        for s in ["bihar", "up", "maharashtra", "punjab", "jharkhand"]:
            if s in dataset.dataset_id.lower():
                state_key = "Uttar Pradesh" if s == "up" else s.title()
                break

        # Seed random for deterministic state generation
        random.seed(dataset.dataset_id)
        districts = {
            "Bihar": ["Patna", "Saran", "Gaya", "Muzaffarpur"],
            "Jharkhand": ["Ranchi", "Dhanbad", "Jamshedpur", "Bokaro"],
            "Uttar Pradesh": ["Noida", "Lucknow", "Kanpur", "Varanasi"],
            "Punjab": ["Ludhiana", "Amritsar", "Jalandhar", "Patiala"],
            "Maharashtra": ["Mumbai", "Pune", "Nagpur", "Thane"]
        }.get(state_key, ["Ranchi"])
        
        road_prefixes = [
            "Upgradation of link road from NH to",
            "Construction of metalled road at",
            "Widening and black-topping of rural road in",
            "PMGSY link pavement connecting",
            "Pothole repair and resurfacing works near"
        ]
        
        contractors = [
            "Noida Infrastructure Builders",
            "Bihar Rural Contractors Association",
            "Punjab Morinda Infrastructure",
            "Durga Precision PWD Contractors",
            "Apex Road Buildcon Ltd"
        ]
        
        rows = []
        for i in range(1, 51):
            road_id = f"{state_key[:2].upper()}-RD-2026-{1000 + i}"
            dist = random.choice(districts)
            blk = f"Block-{random.randint(1, 10)}"
            name = f"{random.choice(road_prefixes)} {dist} segment-{i}"
            length = f"{round(random.uniform(2.0, 15.0), 1)}"
            cost = str(random.randint(1_000_000, 30_000_000))
            contr = random.choice(contractors)
            date = f"{random.randint(1, 28):02d}-Feb-2026 12:00 AM"
            rows.append([road_id, name, state_key, dist, blk, length, cost, contr, date])
            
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
            
        logger.info("Parsing PMGSY roads dataset", path=result.local_path)
        batch_id = f"batch_{self.source_id}_{int(time.time())}"
        staging = StagingDB()
        staging.create_batch(batch_id, self.source_id, result.dataset.dataset_id, sha256=result.sha256)
        
        staged_rows = []
        with open(result.local_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                district = row.get("district") or ""
                state = row.get("state") or ""
                block = row.get("block") or ""
                
                # Resolve pincodes using geo_tagger
                pincodes = resolve_pincodes(state, district, block)
                
                # Generate details JSON matching IPW expectations
                details = {
                    "Tender Type": "Works",
                    "Contract Date": row.get("award_date") or "",
                    "Contract Value": row.get("sanctioned_cost_inr") or "0",
                    "Published Date": row.get("award_date") or "",
                    "Tender Document": result.dataset.source_url,
                    "Tender Ref. No.": row.get("road_id") or "",
                    "Organisation Name": "Pradhan Mantri Gram Sadak Yojana (PMGSY)",
                    "Tender Description": f"Construction of Road: {row.get('road_name')}",
                    "Number of bids received": "3",
                    "Name of the selected bidder(s)": row.get("contractor_name") or "",
                    "Address of the selected bidder(s)": "",
                    "Date of Completion/Completion Period in Days": "365"
                }
                
                from prayas.processing.normalizer import parse_year
                normalized = {
                    "portal_type": "pmgsy",
                    "year": parse_year(row.get("award_date")),
                    "sl_no": "",
                    "aoc_date": row.get("award_date") or "",
                    "closing_date": row.get("award_date") or "",
                    "title": f"PMGSY Road Work: {row.get('road_name')}",
                    "ref_no": row.get("road_id") or "",
                    "tender_id": row.get("road_id") or "",
                    "org_name": "Rural Development Department",
                    "detail_url": f"https://omms.nic.in/mock/road/{row.get('road_id')}",
                    "details": details,
                    # Geotagged fields
                    "state": state,
                    "district": district,
                    "pin_codes": pincodes
                }
                
                staged_rows.append({
                    "source_ref": row.get("road_id"),
                    "raw_data": row,
                    "normalized_data": normalized
                })
                
        if staged_rows:
            parsed = staging.add_staged_rows(batch_id, self.source_id, staged_rows)
            staging.update_batch_status(batch_id, "pending", {"row_count": parsed})
            return parsed
        return 0
