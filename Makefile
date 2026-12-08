# SewerWatch. Recipes are single commands so they work under cmd.exe or sh.
# Override the interpreter with:  make store PY=.venv/Scripts/python

PY      ?= python
COMPOSE := docker compose
KTOPICS := $(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092
TOPIC   := sewer-flow

.PHONY: up down topic produce store detect dashboard init-db schema reset-db

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

topic:
	$(KTOPICS) --create --if-not-exists --topic $(TOPIC) --partitions 3 --replication-factor 1
	$(KTOPICS) --describe --topic $(TOPIC)

# Create the tables in whatever DATABASE_URL points at (.env, or the environment).
# Safe to run twice. Works for local Docker Postgres and for Neon.
init-db:
	$(PY) db/apply_schema.py

schema: init-db

produce:
	$(PY) producer.py

store:
	$(PY) consumer_store.py

detect:
	$(PY) consumer_rdii.py

dashboard:
	$(PY) -m streamlit run app.py

reset-db:
	$(PY) db/apply_schema.py --reset
