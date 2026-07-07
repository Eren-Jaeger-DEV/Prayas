from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import List, Optional
from enum import Enum

class FetchMethod(Enum):
    DIRECT_DOWNLOAD = "direct_download"   # data.gov.in, MCA dumps — just download a file
    PUBLIC_API      = "public_api"        # government-provided REST API
    HTTP_SCRAPE     = "http_scrape"       # plain HTML pages, no JavaScript needed
    BROWSER_SCRAPE  = "browser_scrape"    # JS-heavy portals, needs Playwright

class LegalBasis(Enum):
    OPEN_GOVERNMENT_DATA = "open_government_data"   # government explicitly released this
    PUBLIC_API           = "public_api"              # government-provided API
    PUBLIC_PAGE_SCRAPE   = "public_page_scrape"      # public page, no auth required

@dataclass
class DatasetMeta:
    dataset_id:       str
    name:             str
    source_url:       str
    last_modified:    Optional[str]
    expected_format:  str           # csv | json | xml | pdf | html
    estimated_rows:   Optional[int]
    checksum:         Optional[str]

@dataclass
class FetchResult:
    dataset:                  DatasetMeta
    local_path:               str
    sha256:                   str
    rows_fetched:             int
    fetch_duration_seconds:   float
    success:                  bool
    error:                    Optional[str]

class BaseConnector(ABC):
    source_id:    str       # e.g. "data_gov_in", "cppp", "mca"
    source_name:  str       # human readable name
    fetch_method: FetchMethod
    legal_basis:  LegalBasis
    schedule:     str       # cron expression e.g. "0 2 * * *"
    priority:     int       # 1=highest, 5=lowest

    @abstractmethod
    def discover(self) -> List[DatasetMeta]:
        """Discover available datasets from this source."""
        pass

    @abstractmethod
    def fetch(self, dataset: DatasetMeta) -> FetchResult:
        """Download a dataset to local disk. Returns path and hash."""
        pass

    @abstractmethod
    def parse(self, result: FetchResult) -> int:
        """Parse raw file into staging DB. Returns row count."""
        pass

    def get_checksum(self, dataset: DatasetMeta) -> Optional[str]:
        """Get current checksum to detect if source has changed."""
        return None

    def health_check(self) -> bool:
        """Check if the source is reachable."""
        return True
