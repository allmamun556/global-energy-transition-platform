.PHONY: install run test api dashboard clean

install:
	pip install -r requirements.txt

run:
	python scripts/run_pipeline.py

test:
	python -m pytest tests/ -v

api:
	uvicorn src.serving.main:app --reload --port 8000

dashboard:
	streamlit run src/dashboard/app.py

clean:
	rm -rf data/bronze data/silver data/gold data/warehouse.duckdb logs
	mkdir -p data/bronze data/silver data/gold logs
