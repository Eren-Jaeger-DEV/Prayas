.PHONY: worker beat test clean

worker:
	celery -A prayas.core.celery_app worker --loglevel=info --pool=solo

beat:
	celery -A prayas.core.celery_app beat --loglevel=info

test:
	pytest tests/

review:
	python scripts/review_web.py --port 8080

backfill:
	python scripts/generate_historical_data.py

run:
	python scripts/run_connector.py $(connector)

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	rm -f celerybeat-schedule

