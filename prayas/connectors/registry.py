import logging
from typing import Dict, List, Type
from prayas.connectors.base import BaseConnector

from prayas.connectors.data_gov_in import DataGovInConnector
from prayas.connectors.pmgsy import PmgsyConnector
from prayas.connectors.mca import McaConnector
from prayas.connectors.nrega import NregaConnector
from prayas.connectors.cppp import CpppConnector
from prayas.connectors.pfms import PfmsConnector
from prayas.connectors.open_budgets import OpenBudgetsConnector
from prayas.connectors.gem import GemConnector

# State e-Tender connectors
from prayas.connectors.state.up import UpConnector
from prayas.connectors.state.maharashtra import MaharashtraConnector
from prayas.connectors.state.bihar import BiharConnector
from prayas.connectors.state.jharkhand import JharkhandConnector
from prayas.connectors.state.punjab import PunjabConnector

# Specialized sector connectors
from prayas.connectors.pmay import PmayConnector
from prayas.connectors.jjm import JjmConnector

logger = logging.getLogger(__name__)

# Registry mapping connector IDs to their classes.
REGISTRY: Dict[str, Type[BaseConnector]] = {
    "data_gov_in":   DataGovInConnector,
    "pmgsy":         PmgsyConnector,
    "mca":           McaConnector,
    "nrega":         NregaConnector,
    "cppp":          CpppConnector,
    "pfms":          PfmsConnector,
    "open_budgets":  OpenBudgetsConnector,
    "gem":           GemConnector,
    "up":            UpConnector,
    "maharashtra":   MaharashtraConnector,
    "bihar":         BiharConnector,
    "jharkhand":     JharkhandConnector,
    "punjab":        PunjabConnector,
    "pmay":          PmayConnector,
    "jjm":           JjmConnector
}

def get_connector(source_id: str) -> BaseConnector:
    cls = REGISTRY.get(source_id)
    if not cls:
        raise ValueError(f"Unknown connector: {source_id}")
    return cls()

def get_all_connectors() -> List[BaseConnector]:
    return [cls() for cls in REGISTRY.values()]
