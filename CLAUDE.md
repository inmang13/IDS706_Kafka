# SewerWatch

A course assignment that builds a real-time Kafka pipeline:

synthetic sewer flow meters (Durham, NC sewersheds) -> Kafka -> Postgres -> live Streamlit dashboard

A second consumer detects rain-derived infiltration and inflow (RDII), which shows up as flow rising well above a meter's dry-weather baseline.

Keep it small. Add no services beyond Kafka and Postgres.

## Event schema

Each event is a JSON object with exactly these 8 fields:

| field        | type             | notes                                                                         |
|--------------|------------------|-------------------------------------------------------------------------------|
| `event_id`   | string (uuid4)   | unique per reading; primary key in `flow_readings`                            |
| `ts`         | string, ISO 8601 UTC | e.g. `2026-12-07T15:04:05.123Z`                                           |
| `meter_id`   | string           | `M-<SHED>-<NN>`, e.g. `M-ELL-03`                                              |
| `sewershed`  | string (category)| one of `Ellerbe`, `Third Fork`, `Northeast Creek`, `Little Lick`, `New Hope` |
| `flow_gpm`   | float            | flow, gallons per minute                                                      |
| `depth_in`   | float            | depth in the pipe, inches                                                     |
| `rain_in_hr` | float            | rainfall intensity, inches per hour                                           |
| `weather`    | string           | `dry` or `wet`                                                                |

Meter ID prefixes: Ellerbe = `ELL`, Third Fork = `TFK`, Northeast Creek = `NEC`, Little Lick = `LLK`, New Hope = `NHP`.

## Kafka

- Topic `sewer-flow`, 3 partitions, replication factor 1. Auto-create is off, so `make topic` must run before anything produces.
- Message key = `meter_id`. Every reading from one meter lands on the same partition and stays in order, which the rolling baseline in the RDII detector depends on.
- The broker is a single node in KRaft mode (`apache/kafka` image). From the host it is `localhost:9092`.

## Consumers

| consumer        | group id  | writes to     | job                                                                 |
|-----------------|-----------|---------------|---------------------------------------------------------------------|
| `consumer_store` | `storage` | `flow_readings` | stores every event; inserts are idempotent (`ON CONFLICT (event_id) DO NOTHING`) |
| `consumer_rdii` | `rdii`    | `rdii_alerts` | keeps a rolling dry-weather baseline for each meter; raises an alert when flow is well above it |

Because they use separate group ids, each consumer receives every event.

## Database

- Postgres, reached through `DATABASE_URL` in `.env`.
- Dev: local `postgres:16` in Docker (`localhost:5432`, named volume `pgdata`).
- Deployed dashboard: Neon (cloud Postgres), URL with `?sslmode=require`. Only `DATABASE_URL` changes. All connects use `connect_timeout` (Neon cold start) and `prepare_threshold=None` (so Neon's `-pooler` URL works).
- Schema lives in `db/schema.sql`; `db/apply_schema.py` (`make init-db`) applies it to whatever `DATABASE_URL` points at, prints the target host, and is safe to run twice. `--reset` drops both tables and recreates them.
- `rdii_alerts` columns: `alert_id`, `ts`, `meter_id`, `sewershed`, `flow_gpm`, `baseline_gpm`, `ratio`, `rain_in_hr`.

## Dashboard

Streamlit. Reads only from the database, never from Kafka. Auto-refreshes every 5 s.
Deployed on Streamlit Community Cloud: `DATABASE_URL` comes from `st.secrets` (template in `.streamlit/secrets.toml.example`), falling back to `.env`. Must never import confluent-kafka.

## Configuration (`.env`)

- `KAFKA_BOOTSTRAP`: default `localhost:9092`
- `POSTGRES_PASSWORD`: required local-only password for the Docker Postgres service
- `DATABASE_URL`: required; the `.env.example` template uses `POSTGRES_PASSWORD` for local Docker Postgres
- `EVENTS_PER_SEC`: producer rate

## Stack

Python 3.13 (the machine's only Python), confluent-kafka, psycopg[binary], pandas, plotly, streamlit, python-dotenv. Versions are pinned. `requirements.txt` holds only the dashboard deps, because Streamlit Cloud installs it; `requirements-pipeline.txt` adds confluent-kafka for the producer and consumers.

## Make targets

`up`, `down`, `topic`, `produce`, `store`, `detect`, `dashboard`, `init-db` (alias `schema`), `reset-db`. Set `PY=` to choose the Python interpreter (default `python`).

## Planned files (not written yet)

- `producer.py`: synthetic meters -> `sewer-flow`
- `consumer_store.py`: group `storage` -> `flow_readings` (built)
- `consumer_rdii.py`: group `rdii` -> `rdii_alerts` (built)
- `app.py`: Streamlit dashboard (built; `make dashboard`)
