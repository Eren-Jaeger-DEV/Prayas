import logging
from functools import lru_cache
from typing import Optional
import psycopg2
from rapidfuzz import fuzz, process
from prayas.core.config import settings

logger = logging.getLogger(__name__)

# Fallback in-memory map for offline/mock runs
MOCK_MCA_REGISTRY = {
    "Noida Infrastructure Builders":       "U45201UP2005PTC029410",
    "MedTech Solutions India":             "U33110DL2012PTC239850",
    "CloudTech Consultancy Services Ltd":  "L72200MH2002PLC137920",
    "Bihar Rural Contractors Association": "U45201BR2015NPL025110",
    "Morinda Power Grid Corp":             "L40101DL1989GOI038121",
}

# Minimum fuzzy match score to accept a result (0–100)
MIN_MATCH_SCORE = 82.0

# Maximum companies to load for in-memory fuzzy matching
# (Used when pg_trgm is not available on the production DB)
MCA_LOAD_LIMIT = 50_000


def link_contractor_to_cin(contractor_name: str) -> Optional[str]:
    """
    Fuzzy-match a contractor name string to a corporate CIN from the MCA registry.

    Strategy (in order):
    1. Check in-memory LRU-cached mock registry (always fast).
    2. Try PostgreSQL pg_trgm similarity search (most accurate, sub-millisecond at scale).
    3. Fall back to loading MCA data into memory and running RapidFuzz matching.
    4. Return None if no match above threshold.
    """
    if not contractor_name:
        return None

    name_clean = contractor_name.strip()

    # 1. Check mock/local registry first (instant)
    result = _match_against_dict(name_clean, MOCK_MCA_REGISTRY)
    if result:
        return result

    # 2. Try production DB with pg_trgm (fast, scalable)
    if settings.PRODUCTION_DB_URL:
        try:
            cin = _match_via_pgtrgm(name_clean)
            if cin:
                return cin
        except Exception as e:
            logger.debug(f"pg_trgm search failed ({e}), falling back to in-memory match")

        # 3. Fall back: load MCA records into memory and RapidFuzz
        try:
            cin = _match_via_rapidfuzz_cached(name_clean)
            if cin:
                return cin
        except Exception as e:
            logger.warning(f"In-memory MCA fuzzy match failed: {e}")

    return None


def _match_against_dict(name: str, registry: dict) -> Optional[str]:
    """Fast in-memory fuzzy match against a small dictionary."""
    keys = list(registry.keys())
    if not keys:
        return None
    match, score, _ = process.extractOne(name, keys, scorer=fuzz.WRatio)
    if score >= MIN_MATCH_SCORE:
        logger.info(f"Mock registry match: '{name}' → '{match}' (score={score:.1f})")
        return registry[match]
    return None


def _match_via_pgtrgm(name: str) -> Optional[str]:
    """
    Use PostgreSQL pg_trgm trigram similarity to find the closest MCA company name.
    This is the production-grade approach — O(log n) with a GIN index.

    Requires: pg_trgm extension installed and a GIN index on mca_data(company_name).
    """
    with psycopg2.connect(settings.PRODUCTION_DB_URL, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            # Check extension exists
            cur.execute("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm')")
            if not cur.fetchone()[0]:
                raise RuntimeError("pg_trgm extension not installed")

            # Check mca_data table exists
            cur.execute("""
                SELECT EXISTS (
                    SELECT FROM information_schema.tables
                    WHERE table_name = 'mca_data'
                )
            """)
            if not cur.fetchone()[0]:
                raise RuntimeError("mca_data table does not exist")

            # Trigram similarity search — returns the best match above threshold
            cur.execute("""
                SELECT cin, company_name,
                       similarity(company_name, %s) AS sim_score
                FROM mca_data
                WHERE similarity(company_name, %s) > %s
                ORDER BY sim_score DESC
                LIMIT 1
            """, (name, name, MIN_MATCH_SCORE / 100.0))

            row = cur.fetchone()
            if row:
                cin, matched_name, sim = row
                logger.info(
                    f"pg_trgm match: '{name}' → '{matched_name}' "
                    f"(similarity={sim:.3f})"
                )
                return cin

    return None


@lru_cache(maxsize=1)
def _load_mca_registry() -> dict:
    """
    Load MCA company name → CIN mapping into memory for RapidFuzz matching.
    Cached with lru_cache — loaded only once per process lifetime.
    Uses LIMIT to prevent OOM on very large tables.
    """
    registry = {}
    try:
        with psycopg2.connect(settings.PRODUCTION_DB_URL, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables
                        WHERE table_name = 'mca_data'
                    )
                """)
                if not cur.fetchone()[0]:
                    logger.warning("mca_data table not found — entity linker using mock registry only")
                    return dict(MOCK_MCA_REGISTRY)

                # Load a representative sample — ordered by paid_up_capital DESC
                # so we prioritise larger, more recognisable companies
                cur.execute(f"""
                    SELECT company_name, cin
                    FROM mca_data
                    WHERE company_name IS NOT NULL AND cin IS NOT NULL
                    ORDER BY COALESCE(paid_up_capital::bigint, 0) DESC
                    LIMIT {MCA_LOAD_LIMIT}
                """)
                for company_name, cin in cur.fetchall():
                    registry[company_name] = cin

        logger.info(f"Loaded {len(registry):,} MCA companies into entity linker cache")
    except Exception as e:
        logger.warning(f"Failed to load MCA registry from production DB: {e}")
        registry = dict(MOCK_MCA_REGISTRY)

    return registry


def _match_via_rapidfuzz_cached(name: str) -> Optional[str]:
    """
    In-memory RapidFuzz fuzzy match against the cached MCA registry.
    Uses process.extractOne for efficient best-match search.
    """
    registry = _load_mca_registry()
    if not registry:
        return None

    keys = list(registry.keys())
    result = process.extractOne(name, keys, scorer=fuzz.WRatio)
    if result:
        match, score, _ = result
        if score >= MIN_MATCH_SCORE:
            logger.info(f"RapidFuzz match: '{name}' → '{match}' (score={score:.1f})")
            return registry[match]

    return None


def clear_mca_cache():
    """Force-reload the MCA registry on next call (e.g. after monthly MCA refresh)."""
    _load_mca_registry.cache_clear()
    logger.info("MCA entity linker cache cleared")
