import logging
from typing import List

logger = logging.getLogger(__name__)

# Static map for quick lookup of major districts and blocks to pincodes
# In production, this can be rebuilt from India Post's public database
DISTRICT_PINCODE_MAP = {
    "noida": ["201301", "201305", "201307"],
    "patna": ["800001", "800005", "800020"],
    "ranchi": ["834001", "834005", "834009"],
    "ludhiana": ["141001", "141005", "141008"],
    "mumbai": ["400001", "400012", "400050"],
    "pune": ["411001", "411005", "411015"],
    "kolkata": ["700001", "700009", "700020"],
    "siliguri": ["734001", "734005"],
    "hyderabad": ["500001", "500016", "500032"],
    "dhansar": ["828106"],
    "amritsar": ["143001", "143006"],
    "dhanbad": ["826001", "828111"],
    "morinda": ["140101"]
}

def resolve_pincodes(state: str, district: str, block: str = "") -> List[str]:
    """Resolves state, district, or block names to potential Indian pincodes."""
    pincodes = []
    
    # Try direct district match
    if district:
        key = district.lower().strip()
        if key in DISTRICT_PINCODE_MAP:
            pincodes.extend(DISTRICT_PINCODE_MAP[key])
            
    # Try block match
    if not pincodes and block:
        key = block.lower().strip()
        if key in DISTRICT_PINCODE_MAP:
            pincodes.extend(DISTRICT_PINCODE_MAP[key])
            
    # Try matching state names as fallbacks
    if not pincodes and state:
        key = state.lower().strip()
        if key in DISTRICT_PINCODE_MAP:
            pincodes.extend(DISTRICT_PINCODE_MAP[key])
            
    return sorted(list(set(pincodes)))
