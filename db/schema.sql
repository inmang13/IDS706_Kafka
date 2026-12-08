-- SewerWatch schema. Idempotent: safe to run any number of times.

CREATE TABLE IF NOT EXISTS flow_readings (
    event_id    uuid             PRIMARY KEY,
    ts          timestamptz      NOT NULL,
    meter_id    text             NOT NULL,
    sewershed   text             NOT NULL
        CHECK (sewershed IN ('Ellerbe', 'Third Fork', 'Northeast Creek', 'Little Lick', 'New Hope')),
    flow_gpm    double precision NOT NULL,
    depth_in    double precision NOT NULL,
    rain_in_hr  double precision NOT NULL,
    weather     text             NOT NULL CHECK (weather IN ('dry', 'wet'))
);

CREATE INDEX IF NOT EXISTS flow_readings_ts_idx       ON flow_readings (ts DESC);
CREATE INDEX IF NOT EXISTS flow_readings_meter_ts_idx ON flow_readings (meter_id, ts DESC);

CREATE TABLE IF NOT EXISTS rdii_alerts (
    alert_id      uuid             PRIMARY KEY,
    ts            timestamptz      NOT NULL,
    meter_id      text             NOT NULL,
    sewershed     text             NOT NULL
        CHECK (sewershed IN ('Ellerbe', 'Third Fork', 'Northeast Creek', 'Little Lick', 'New Hope')),
    flow_gpm      double precision NOT NULL,
    baseline_gpm  double precision NOT NULL,
    ratio         double precision NOT NULL,
    rain_in_hr    double precision NOT NULL
);

CREATE INDEX IF NOT EXISTS rdii_alerts_ts_idx ON rdii_alerts (ts DESC);
