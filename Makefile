.PHONY: worker beat test clean

worker:
	celery -A prayas.core.celery_app worker --loglevel=info --pool=solo

beat:
	celery -A prayas.core.celery_app beat --loglevel=info

test:
	pytest tests/

clean:
	rm -rf __pycache__ .pytest_cache prayas/__pycache__ prayas/core/__pycache__ prayas/connectors/__pycache__
