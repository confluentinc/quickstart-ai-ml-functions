# Lab 4: Transformer Load Forecasting and Anomaly Detection with IBM Granite

Forecast a power transformer's load 36 minutes ahead and catch faults within seconds, with two SQL statements and no model training.

> [!IMPORTANT]
> **This lab uses Early Access features. [Request access here](https://events.confluent.io/early-access-flink-features) before you start.**
> `AI_FORECAST` and `AI_DETECT_ANOMALIES` are enabled per Confluent Cloud organization, and enabling can take a while, so request it ahead of the workshop. Without it, step 3 fails with "Function 'AI_FORECAST(...)' does not exist or you do not have permission to access it".

Built on **Confluent Cloud for Apache Flink** with `AI_FORECAST` and `AI_DETECT_ANOMALIES`, running **IBM Granite PatchTST-FM**, a pretrained time-series foundation model that Confluent hosts for you.

[AI_FORECAST docs](https://docs.confluent.io/cloud/current/ai/builtin-functions/forecast.html) · [AI_DETECT_ANOMALIES docs](https://docs.confluent.io/cloud/current/ai/builtin-functions/detect-anomalies.html)

<img src="./assets/lab4/lab4-dashboard.png" alt="Lab 4 live dashboard: transformer load, 36-minute forecast band and flagged anomalies" />

---

## Business Context

**VoltGrid Utilities** runs thousands of substation transformers. Each one reports its electrical load every second.

**The Problem:** Load is planned from yesterday's spreadsheet, and faults are found when a transformer trips. Overloads shorten a transformer's life, and an unplanned failure is expensive: for VoltGrid, one failed substation transformer costs about $2 million in emergency repair and replacement, and leaves around 5,000 homes without power for up to 8 hours while crews reroute load.

**The Solution:** Treat the readings as a stream. Forecast each transformer's load for the next half hour or so, so operators can shift load before a peak, and compare every new reading with what the model expected so faults raise an alert in seconds, not hours.

**The data** comes from a real transformer (the public [ETTh1](https://github.com/zhouhaoyi/ETDataset) benchmark), sped up so a full day of load passes in 24 minutes and you see several daily cycles during the lab. The stream loops, so it never runs out. This lab uses `HUFL` (high-voltage side useful load). It mostly swings between about +12 at the daily peak and about −13 in the dip, with the deepest dips reaching about −18.

---

## Architecture

<img src="./assets/lab4/lab4-architecture.png" alt="Lab 4 architecture: a Python producer streams the transformer readings into the transformer_readings Kafka topic; Flink runs AI_FORECAST and AI_DETECT_ANOMALIES with IBM Granite PatchTST-FM into transformer_forecasts and transformer_anomalies, which the live dashboard reads" />

| Table | What it holds | Created by |
|---|---|---|
| `transformer_readings` | One row per second: seven load and temperature sensors | `uv run deploy lab4` (history), `uv run lab4-stream` (live) |
| `transformer_forecasts` | 216 future points (36 min) per forecast, issued every 10 seconds | You, in step 3 |
| `transformer_anomalies` | Expected value, bounds and `is_anomaly` for every reading | You, in step 4 |

---

## Prerequisites

**Required accounts & credentials:**

[![Sign up for Confluent Cloud](https://img.shields.io/badge/Sign%20up%20for%20Confluent%20Cloud-007BFF?style=for-the-badge&logo=apachekafka&logoColor=white)](https://www.confluent.io/get-started/)

**Early Access** to `AI_FORECAST` and `AI_DETECT_ANOMALIES` for your organization ([request it here](https://events.confluent.io/early-access-flink-features)).

<details>
<summary>Install the Prerequisites (Mac/Windows)</summary>

**Mac:**

```bash
brew install uv git && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli
```

**Windows:**

```powershell
winget install astral-sh.uv Git.Git Hashicorp.Terraform ConfluentInc.Confluent-CLI
```

You don't need to install Python. uv downloads the version this repo is pinned to (3.12, set in `.python-version`) the first time you run `uv run`, whatever Python is already on your machine.

**Check your uv version.** This repo needs uv 0.13 or newer:

```bash
uv --version
```

If it's older, update it with the tool you installed it with: `brew upgrade uv` (Mac), `winget upgrade astral-sh.uv` (Windows), or `uv self update` if you used uv's standalone installer.

</details>

---

## Deploy the Demo

```bash
git clone https://github.com/confluentinc/quickstart-ai-ml-functions.git
cd quickstart-ai-ml-functions
uv run deploy lab4
```

<img src="./assets/lab4/lab4-data-timeline.png" alt="Data timeline: deploy loads the 75 minutes of history before the deploy; lab4-stream fills any gap up to now in one burst, then streams one reading per second with current timestamps, looping the 6-day dataset every 2.4 hours; you can simulate a fault at any point while live" />

The script walks you through logging in and creating API keys. It then creates a new Confluent Cloud environment with Kafka, Flink and Schema Registry, creates the `transformer_readings` table, and loads the last 75 minutes of transformer history into it (4,500 readings, timestamped up to now). This takes about 5–10 minutes.

When it finishes, open the [Flink SQL workspace](https://confluent.cloud/go/flink), pick the environment and compute pool it printed, and select the cluster as your database.

---

## Walkthrough

### 1. Start the Live Stream

Open a new terminal in the repo folder and leave this running for the rest of the lab:

```bash
uv run lab4-stream
```

It sends one reading per second. If time has passed since you deployed (for example, you did Labs 1–3 first), it first fills in the missing readings in one burst, so the history is always continuous up to now. Stop it with Ctrl+C at any time; the next run picks up where it left off.

---

### 2. Look at the Readings

```sql no-parse
SELECT reading_time, HUFL, OT
FROM transformer_readings
LIMIT 20;
```

You'll see one reading per second, starting 75 minutes before you deployed and running up to now. Switch the result to **chart view** and plot `HUFL` against `reading_time` to see the cycle: a high phase, then a deep dip, repeating every 24 minutes (one day of the real transformer). That repeating shape is what the model learns from.

---

### 3. Forecast the Next 36 Minutes with AI_FORECAST

One statement turns the stream into a rolling 36-minute forecast:

```sql
CREATE OR ALTER MATERIALIZED TABLE transformer_forecasts
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
WITH ten_second AS (
  SELECT transformer_id, window_end, window_time, AVG(HUFL) AS hufl
  FROM TABLE(TUMBLE(TABLE transformer_readings, DESCRIPTOR(reading_time), INTERVAL '10' SECONDS))
  GROUP BY transformer_id, window_start, window_end, window_time
),
scored AS (
  SELECT
    transformer_id,
    window_end,
    AI_FORECAST(
      hufl,
      window_time,
      JSON_OBJECT(
        'model'          VALUE 'patchtst',
        'horizon'        VALUE 216,
        'minContextSize' VALUE 432,
        'maxContextSize' VALUE 432
      )
    ) OVER (
      PARTITION BY transformer_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS prediction
  FROM ten_second
),
issued AS (
  SELECT transformer_id, window_end, prediction.forecast AS forecast
  FROM scored
  WHERE CARDINALITY(prediction.forecast) > 0
)
SELECT
  transformer_id,
  CAST(window_end AS TIMESTAMP_LTZ(3))                             AS issued_at,
  CAST(step_number AS INT)                                         AS horizon_step,
  TIMESTAMPADD(SECOND, 10 * CAST(step_number AS INT),
               CAST(window_end AS TIMESTAMP_LTZ(3)))               AS forecast_time,
  step_mean                                                        AS forecast_mean,
  step_q10                                                         AS forecast_q10,
  step_q90                                                         AS forecast_q90
FROM issued
CROSS JOIN UNNEST(forecast) WITH ORDINALITY
  AS step(step_time, step_mean, step_q10, step_q50, step_q90, step_number);
```

> [!WARNING]
> **Seeing `Function 'AI_FORECAST(<NUMERIC>, <TIMESTAMP>, <CHARACTER>)' does not exist or you do not have permission to access it`?**
> Your SQL is fine: the AI functions aren't enabled for your Confluent Cloud organization yet. Early Access is turned on per organization, so [request access](https://events.confluent.io/early-access-flink-features) with your organization ID (Confluent Cloud → org menu, top right → **Organization settings**). Once it's enabled, re-run the statement; nothing else needs to change. The same applies to `AI_DETECT_ANOMALIES` in step 4.

**What's happening:**

- `ten_second` averages the readings into 10-second windows. Planning doesn't need every single reading, and it means one model call every 10 seconds instead of every second.
- `AI_FORECAST(...) OVER (...)` runs for each window. It gives the model the last 432 windows (72 minutes, so three full cycles) and gets back the next 216 windows (36 minutes).
- `'model' VALUE 'patchtst'` picks IBM Granite PatchTST-FM, a patch-based transformer model suited to long horizons. Nothing is trained: the model is pretrained, and Confluent hosts it.
- Every point comes with `q10` and `q90`, an 80% band: the model expects the real value to land in between 8 times out of 10. The band widens the further ahead it looks.
- `UNNEST ... WITH ORDINALITY` turns each forecast's array into one row per future point, numbered by `horizon_step`.
- Window boundaries come back in your session's time zone, so `CAST(... AS TIMESTAMP_LTZ(3))` turns them back into exact points in time. The forecast is then correct whatever time zone you run it from.

| Parameter | Value | Why |
|---|---|---|
| `model` | `patchtst` | IBM Granite PatchTST-FM, suited to long horizons |
| `minContextSize` / `maxContextSize` | 432 | 72 minutes of 10-second windows: the model needs a few full cycles |
| `horizon` | 216 | 36 minutes ahead: one and a half cycles, enough to see the next peak coming |

Flink first works through the history, so the first forecasts usually appear within a minute or two. From then on, a new forecast is issued every 10 seconds as live readings arrive.

**Compare the forecasts with what really happened:**

```sql no-parse
SELECT forecast_time, forecast_mean, forecast_q10, forecast_q90
FROM transformer_forecasts
WHERE horizon_step = 36;
```

Step 36 is six minutes ahead, so each row is what the model said six minutes before that moment. Plot `forecast_mean`, `forecast_q10` and `forecast_q90` against `forecast_time` in chart view, and compare it with the step 2 chart. The model gets no calendar and no weather, only the history, and it still predicts the highs and the dips. It is cautious about how deep the dips go, which is why the band widens toward them.

---

### 4. Check Every Reading with AI_DETECT_ANOMALIES

The forecast is for planning. For live monitoring, `AI_DETECT_ANOMALIES` predicts each reading from the ones before it and flags the reading if it falls outside the expected range:

```sql
CREATE OR ALTER MATERIALIZED TABLE transformer_anomalies
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT
  transformer_id,
  reading_time,
  HUFL                                          AS actual,
  simulated_fault,
  check_result.forecast_value                   AS expected,
  check_result.lower_bound,
  check_result.upper_bound,
  check_result.is_anomaly,
  HUFL - check_result.forecast_value            AS deviation
FROM (
  SELECT
    transformer_id,
    reading_time,
    HUFL,
    simulated_fault,
    AI_DETECT_ANOMALIES(
      HUFL,
      reading_time,
      JSON_OBJECT(
        'model'                VALUE 'patchtst',
        'minContextSize'       VALUE 4320,
        'maxContextSize'       VALUE 4320,
        'confidencePercentage' VALUE 99.99,
        'rmseWindowSize'       VALUE 240
      )
    ) OVER (
      PARTITION BY transformer_id
      ORDER BY reading_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS check_result
  FROM transformer_readings
)
WHERE check_result.is_anomaly IS NOT NULL;
```

| Parameter | Value | Why |
|---|---|---|
| `minContextSize` / `maxContextSize` | 4,320 | 72 minutes of readings, so "normal" includes three full cycles |
| `confidencePercentage` | 99.99 | Only flag readings the model finds very unlikely |
| `rmseWindowSize` | 240 | Size the expected range from the last 4 minutes of prediction error |

The table keeps every reading, not just anomalies, so you can chart the expected range around the actual load.

**List the alerts that matter:**

```sql no-parse
SELECT reading_time, actual, expected, deviation, simulated_fault
FROM transformer_anomalies
WHERE is_anomaly AND ABS(deviation) > 2;
```

This transformer is healthy, so the query returns nothing yet. The model does flag a few tiny blips, but they are a fraction of a unit off, and the `ABS(deviation) > 2` filter drops them. Keep that filter outside the table definition so the model always sees the full history. Next you'll give it something real to catch.

---

### 5. Watch It Live and Simulate a Fault

With `uv run lab4-stream` still running, open another terminal:

```bash
uv run lab4-dashboard
```

This opens a live dashboard at http://localhost:8050. It only reads from Kafka; the readings come from the stream. You'll see:

- **Load**: the actual readings, with the latest 36-minute forecast and its confidence band projected ahead.
- **Anomalies**: red markers when Flink flags a reading, and how long after the reading the alert arrived.
- **Simulate fault**: tell the stream to inject an *Overload spike* (+8 for 20 seconds) or a *Sudden load loss* (−8 for 20 seconds). Each fault then eases back to normal over 10 seconds.

Click **Overload spike**. The fault starts with the next reading, and Flink scores each reading once the one after it arrives (that's what moves the stream's event time on), so within a few seconds the alert shows up on the dashboard and in the step 4 query. Injected readings have `simulated_fault = TRUE`, so they can never be mistaken for real data.

Leave it running and a new forecast arrives every 10 seconds. If the dashboard says the stream isn't running, start `uv run lab4-stream` again; it fills in what it missed.

<details>
<summary>Presenter shortcut: run steps 2 and 3 for me</summary>

```bash
uv run lab4-flink
```

Submits the step 3 and step 4 statements from this walkthrough and waits until they are running.

</details>

---

### 6. Why This Matters

- **No ML pipeline.** No training, feature store or model serving to run. The model is one SQL argument; switch `'patchtst'` to `'ttm'`, `'flowstate'` or `'timesfm-2.5'` to compare models.
- **Planning and alerting from one stream.** The same readings feed a 36-minute forecast and a per-reading check, and both stay current as data arrives.
- **It scales out the same way.** Add transformers to the stream and `PARTITION BY transformer_id` gives each its own forecast and anomaly check.

---

## Cleanup

Stop `uv run lab4-stream` and `uv run lab4-dashboard` with Ctrl+C, then:

```bash
uv run destroy
```

This removes every Confluent Cloud resource the quickstart created.

---

## Navigation

- **← Back to Overview**: [Main README](./README.md)
- **← Previous Lab**: [Lab 3](./Lab3-Walkthrough.md)
- **🧹 Cleanup**: Run `uv run destroy`

---

## Sign up for early access to Flink AI features

For early access to exciting new Flink AI features, [fill out this form and we'll add you to our early access previews.](https://events.confluent.io/early-access-flink-features)
