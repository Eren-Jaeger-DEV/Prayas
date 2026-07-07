import os
import sqlite3
from prayas.core.config import settings
from prayas.core.staging import StagingDB
from prayas.core.celery_app import app
from prayas.connectors.registry import get_all_connectors

def test_config_loading():
    """Assert settings are loaded and have expected types."""
    assert settings.PRODUCTION_DB_URL is not None
    assert settings.STAGING_DB_PATH.endswith(".db")
    assert os.path.exists(settings.RAW_DATA_DIR)
    assert os.path.exists(settings.LOG_DIR)

def test_staging_db_initialization(tmp_path):
    """Assert that StagingDB initializes and creates the expected tables."""
    # Use a temporary SQLite database for testing
    test_db_path = str(tmp_path / "test_staging.db")
    staging = StagingDB(db_path=test_db_path)
    
    # Check that tables exist
    with sqlite3.connect(test_db_path) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [row[0] for row in cursor.fetchall()]
        
    assert "staged_rows" in tables
    assert "batches" in tables
    assert "source_checksums" in tables
    assert "raw_files" in tables

def test_celery_task_registration():
    """Assert that the run_connector task is registered with the Celery app."""
    # Explicitly import the tasks to trigger Celery registration
    from prayas.tasks.ingest import run_connector
    
    tasks = app.tasks.keys()
    assert "prayas.tasks.ingest.run_connector" in tasks

def test_registry_connectors():
    """Assert that all 15 connectors are successfully registered and discoverable."""
    connectors = get_all_connectors()
    assert len(connectors) == 15
    for c in connectors:
        datasets = c.discover()
        assert len(datasets) > 0
        assert datasets[0].dataset_id is not None
