.PHONY: install test gate demo dashboard streamlit clean
install:
	pip install -r requirements.txt
test:
	pytest -q
gate:
	python -m quality.run_gate_ci
demo:
	python -m generator.emit --stores 20 --days 45 --out ./data
	python -m quality.run_gate_ci
dashboard:
	uvicorn serving.api:app --reload --port 8000
streamlit:
	streamlit run streamlit_app.py
break:
	python -m generator.emit --stores 20 --days 45 --fault schema_drift --out ./data
clean:
	rm -rf data __pycache__ .pytest_cache