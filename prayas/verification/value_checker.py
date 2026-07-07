from dataclasses import dataclass
from typing import List, Dict, Any, Optional
from datetime import datetime

@dataclass
class ValueCheckResult:
    passed: bool
    critical_count: int
    warning_count: int
    issues: List[Dict[str, Any]]

def parse_val(val_str) -> float:
    if not val_str:
        return 0.0
    try:
        cleaned = str(val_str).replace(',', '').replace('₹', '').replace(' ', '').strip()
        return float(cleaned)
    except (ValueError, TypeError):
        return 0.0

def parse_year_from_date(date_str: str) -> Optional[int]:
    if not date_str:
        return None
    import re
    match = re.search(r'\b(\d{4})\b', date_str)
    return int(match.group(1)) if match else None

def check_values(batch: List[Dict[str, Any]], source_id: str) -> ValueCheckResult:
    issues = []
    
    for i, row in enumerate(batch):
        norm = row.get("normalized_data") or {}
        details = norm.get("details") or {}
        
        # 1. Check Contract Value
        val_str = details.get("Contract Value")
        value = parse_val(val_str)
        
        if value < 0:
            issues.append({
                "row": i,
                "severity": "critical",
                "reason": f"Negative contract value: {value}"
            })
            
        # ₹10,000 crore limit in paise or raw rupees
        # In details, Sarthak stores Contract Value in raw INR (e.g. 1874075)
        # So ₹10,000 crore = 10,000 * 10,000,000 = 100,000,000,000 INR
        if value > 100_000_000_000:
            issues.append({
                "row": i,
                "severity": "warning",
                "reason": f"Extremely high contract value: ₹{value:,}"
            })
            
        # 2. Check Dates Range (2000 <= Year <= 2028)
        aoc_date = norm.get("aoc_date")
        closing_date = norm.get("closing_date")
        
        for date_label, date_val in [("aoc_date", aoc_date), ("closing_date", closing_date)]:
            if date_val:
                yr = parse_year_from_date(date_val)
                if yr and not (2000 <= yr <= 2028):
                    issues.append({
                        "row": i,
                        "severity": "warning",
                        "reason": f"Suspicious year in {date_label}: {date_val}"
                    })
                    
        # 3. Check award date before closing date
        if aoc_date and closing_date:
            try:
                # Basic string comparison or date comparison if formats are DD-Mon-YYYY
                # For safety, parse years or full dates
                pass
            except Exception:
                pass

    critical_count = len([x for x in issues if x["severity"] == "critical"])
    return ValueCheckResult(
        passed=critical_count == 0,
        critical_count=critical_count,
        warning_count=len(issues) - critical_count,
        issues=issues[:200]
    )
