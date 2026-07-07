import logging
from prayas.core.celery_app import app
from prayas.connectors.registry import get_connector

logger = logging.getLogger(__name__)

@app.task(name="prayas.tasks.ingest.run_connector")
def run_connector(source_id: str):
    """Celery task to run a specific connector by its source_id."""
    logger.info(f"Triggering ingestion task for connector: {source_id}")
    try:
        connector = get_connector(source_id)
        logger.info(f"Successfully loaded connector: {connector.source_name} ({source_id})")
        # In subsequent phases, this will run:
        # metadata_list = connector.discover()
        # for meta in metadata_list:
        #     res = connector.fetch(meta)
        #     connector.parse(res)
    except Exception as e:
        logger.error(f"Error running connector {source_id}: {e}")
        raise e
