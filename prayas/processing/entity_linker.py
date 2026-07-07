import logging
from typing import Optional
import psycopg2
from rapidfuzz import fuzz
from prayas.core.config import settings

logger = logging.getLogger(__name__)

# Fallback in-memory map of popular contractors to MCA CINs for mock and offline runs
MOCK_MCA_REGISTRY = {
    "Noida Infrastructure Builders": "U45201UP2005PTC029410",
    "MedTech Solutions India": "U33110DL2012PTC239850",
    "CloudTech Consultancy Services Ltd": "L72200MH2002PLC137920",
    "Bihar Rural Contractors Association": "U45201BR2015NPL025110",
    "Morinda Power Grid Corp": "L40101DL1989GOI038121"
}

def link_contractor_to_cin(contractor_name: str) -> Optional[str]:
    """Fuzzy matches a contractor name to find their corporate Identification Number (CIN)."""
    if not contractor_name:
        return None

    name_clean = contractor_name.strip()
    
    # 1. Check local mock registry first (highly responsive)
    for mca_name, cin in MOCK_MCA_REGISTRY.items():
        score = fuzz.WRatio(name_clean.lower(), mca_name.lower())
        if score >= 85.0:
            logger.info(f"Fuzzy match found in mock registry: '{contractor_name}' -> '{mca_name}' (Score: {score:.1f})")
            return cin

    # 2. Check production database mca_data table if PRODUCTION_DB_URL is set
    if settings.PRODUCTION_DB_URL:
        try:
            conn = psycopg2.connect(settings.PRODUCTION_DB_URL, connect_timeout=5)
            with conn:
                with conn.cursor() as cur:
                    # First check if the mca_data table exists
                    cur.execute("""
                        SELECT EXISTS (
                            SELECT FROM information_schema.tables 
                            WHERE table_name = 'mca_data'
                        );
                    """)
                    table_exists = cur.fetchone()[0]
                    if not table_exists:
                        return None
                        
                    # Query potential matching candidates from MCA data
                    # In production, this can perform a trigram or full text search
                    cur.execute("SELECT company_name, cin FROM mca_data LIMIT 1000")
                    mca_records = cur.fetchall()
                    
                    best_match = None
                    best_score = 0.0
                    
                    for company_name, cin in mca_records:
                        score = fuzz.WRatio(name_clean.lower(), company_name.lower())
                        if score > best_score:
                            best_score = score
                            best_match = cin
                            
                    if best_score >= 85.0:
                        logger.info(f"Fuzzy match found in production MCA: '{contractor_name}' (Score: {best_score:.1f})")
                        return best_match
        except Exception as e:
            logger.warning(f"Failed to match contractor against production database: {e}")
            
    return None
