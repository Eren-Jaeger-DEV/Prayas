import logging
from celery import Celery
from celery.schedules import crontab
import redis
from prayas.core.config import settings

logger = logging.getLogger(__name__)

# Try to connect to Redis to decide if we should fall back to eager mode
always_eager = False
try:
    r = redis.from_url(settings.REDIS_URL, socket_connect_timeout=2)
    r.ping()
except Exception as e:
    logger.warning("Could not connect to Redis. Falling back to Celery Eager (synchronous) mode for local development/testing.")
    always_eager = True

app = Celery(
    "prayas",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    include=["prayas.tasks.ingest", "prayas.tasks.verify", "prayas.tasks.upload", "prayas.tasks.monitor"]
)

app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="Asia/Kolkata",
    enable_utc=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_reject_on_worker_lost=True,
    task_soft_time_limit=3600,
    task_time_limit=7200,
    worker_max_tasks_per_child=50,
    task_always_eager=always_eager,
    task_eager_propagates=True if always_eager else False
)

# Empty scheduler for Phase 0 (to be filled in subsequent phases)
app.conf.beat_schedule = {}
