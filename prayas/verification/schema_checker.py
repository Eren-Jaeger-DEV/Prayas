from dataclasses import dataclass
from typing import List, Dict, Any

@dataclass
class SchemaCheckResult:
    passed: bool
    error_count: int
    warning_count: int
    errors: List[str]
    warnings: List[str]

REQUIRED_STAGING_FIELDS = {"source_id", "source_ref", "raw_data"}
REQUIRED_NORMALIZED_FIELDS = {"portal_type", "year", "title", "detail_url"}

VALID_INDIAN_STATES = {
    "andhra_pradesh", "arunachal_pradesh", "assam", "bihar",
    "chhattisgarh", "goa", "gujarat", "haryana", "himachal_pradesh",
    "jharkhand", "karnataka", "kerala", "madhya_pradesh", "maharashtra",
    "manipur", "meghalaya", "mizoram", "nagaland", "odisha", "punjab",
    "rajasthan", "sikkim", "tamil_nadu", "telangana", "tripura",
    "uttar_pradesh", "uttarakhand", "west_bengal", "delhi", "jammu_kashmir",
    "ladakh", "puducherry", "chandigarh"
}

VALID_SECTORS = {
    "roads", "health", "education", "water", "housing",
    "energy", "agriculture", "sanitation", "digital", "other"
}

def check_schema(batch: List[Dict[str, Any]]) -> SchemaCheckResult:
    errors = []
    warnings = []
    
    for i, row in enumerate(batch):
        # 1. Staging checks
        for field in REQUIRED_STAGING_FIELDS:
            if field not in row or not row[field]:
                errors.append(f"Row {i}: missing required staging field '{field}'")
                
        # 2. Normalized fields checks
        norm = row.get("normalized_data") or {}
        for field in REQUIRED_NORMALIZED_FIELDS:
            if field not in norm or norm[field] is None or norm[field] == "":
                errors.append(f"Row {i}: missing required normalized field '{field}'")
                
        # Optional warnings
        state = norm.get("state")
        if state and state.lower() not in VALID_INDIAN_STATES:
            warnings.append(f"Row {i}: unknown state '{state}'")
            
        sector = norm.get("sector")
        if sector and sector.lower() not in VALID_SECTORS:
            warnings.append(f"Row {i}: unknown sector '{sector}'")
            
    return SchemaCheckResult(
        passed=len(errors) == 0,
        error_count=len(errors),
        warning_count=len(warnings),
        errors=errors[:100],  # cap list length for logging
        warnings=warnings[:100]
    )
