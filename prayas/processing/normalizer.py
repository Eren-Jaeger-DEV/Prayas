import re
from datetime import datetime

def parse_year(aoc_date_str: str) -> int:
    """Helper to extract a 4-digit year from date strings."""
    if not aoc_date_str:
        return datetime.now().year
    
    # Search for a 4-digit year in range 2000-2030
    match = re.search(r'\b(20\d{2})\b', aoc_date_str)
    if match:
        return int(match.group(1))
    return datetime.now().year

def normalize_data_gov_in_row(row: dict) -> dict:
    """Maps raw rows from data.gov.in into standard IPW database structures."""
    aoc_date = row.get("aoc_date") or ""
    closing_date = row.get("closing_date") or ""
    detail_url = row.get("detail_url") or ""
    tender_id = row.get("tender_id") or ""
    
    # Compose the details dictionary (which serializes into details_json)
    details = {
        "Tender Type": row.get("tender_type") or "Unknown",
        "Contract Date": aoc_date,
        "Contract Value": row.get("contract_value_inr") or "0",
        "Published Date": row.get("published_date") or aoc_date,
        "Tender Document": detail_url,
        "Tender Ref. No.": row.get("ref_no") or "",
        "Organisation Name": row.get("organisation") or "",
        "Tender Description": row.get("title") or "",
        "Number of bids received": row.get("bids_received") or "0",
        "Name of the selected bidder(s)": row.get("selected_bidder") or "",
        "Address of the selected bidder(s)": row.get("address_selected_bidder") or "",
        "Date of Completion/Completion Period in Days": row.get("completion_days") or ""
    }
    
    return {
        "portal_type": "data_gov_in",
        "year": parse_year(aoc_date),
        "sl_no": row.get("sl_no") or "",
        "aoc_date": aoc_date,
        "closing_date": closing_date,
        "title": row.get("title") or "",
        "ref_no": row.get("ref_no") or "",
        "tender_id": tender_id,
        "org_name": row.get("organisation") or "",
        "detail_url": detail_url,
        "details": details
    }
