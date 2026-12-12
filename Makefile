.PHONY: init up run run-month status test test-unit test-integration lint down clean

DC_RUN = docker compose run --rm --no-deps -w /opt/airflow airflow-scheduler

init:              ## crée le .env à partir du modèle
	@test -f .env || cp .env.example .env

up: init           ## construit les images et démarre toute la stack
	docker compose up -d --build

run:               ## déclenche le DAG sur la fenêtre par défaut (T1 2023)
	docker compose exec airflow-scheduler airflow dags trigger chicago_taxi_pipeline

run-month:         ## exécution rapide sur janvier 2023 seulement
	docker compose exec airflow-scheduler airflow dags trigger chicago_taxi_pipeline \
		--conf '{"start_date": "2023-01-01", "end_date": "2023-02-01"}'

status:            ## état des derniers runs
	docker compose exec airflow-scheduler airflow dags list-runs -d chicago_taxi_pipeline

test:              ## toute la suite (unitaires + intégration Spark/Delta + DAG) dans le conteneur
	$(DC_RUN) python -m pytest

test-unit:
	$(DC_RUN) python -m pytest tests/unit

test-integration:
	$(DC_RUN) python -m pytest tests/integration

lint:
	# l'entrypoint Airflow ne laisse passer que python/bash ; dashboard/ n'est pas monté par défaut
	docker compose run --rm --no-deps -w /opt/airflow -v ./dashboard:/opt/airflow/dashboard:ro airflow-scheduler \
		python -m ruff check src tests dags dashboard

down:
	docker compose down

clean:             ## supprime aussi les volumes (datalake + métadonnées Airflow)
	docker compose down -v
