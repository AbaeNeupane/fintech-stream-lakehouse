.PHONY: up down clean ps logs producer producer-stop tools dlq psql trigger test lint format

COMPOSE := docker compose --profile producer --profile tools

up:
	docker compose up -d --build

ps:
	docker compose ps -a

logs:
	docker compose logs -f --tail=100 spark-streaming

producer:
	docker compose --profile producer up -d --build producer

producer-stop:
	docker compose --profile producer stop producer

tools:
	docker compose --profile tools up -d kafka-ui

dlq:
	docker exec lakehouse-kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:29092 \
		--topic dlq-events \
		--from-beginning \
		--max-messages 5 \
		--timeout-ms 10000

psql:
	docker exec -it lakehouse-postgres psql -U lakehouse -d warehouse

trigger:
	docker compose exec airflow-scheduler airflow dags trigger lakehouse_gold_pipeline

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v

test:
	pytest tests -v

lint:
	ruff check .
	ruff format --check .

format:
	ruff check --fix .
	ruff format .
