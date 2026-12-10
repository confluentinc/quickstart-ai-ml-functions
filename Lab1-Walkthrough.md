# Lab 1: Predictive Maintenance for CNC Machines

This lab builds a real-time anomaly detection pipeline for CNC machine telemetry using `ML_DETECT_ANOMALIES` in Confluent Cloud for Apache Flink.

<img src="./assets/lab1/lab1-architecture.png" alt="Architecture Diagram" style="max-width: 50%;" />

Simulated sensor data (motor current, RPM, vibration) streams through three stages: raw telemetry from CNC machines → windowed health features → per-machine anomaly detection. The goal is catching early signs of bearing wear or spindle failure before they cause downtime.

---

## Prerequisites

**Required accounts & credentials:**

[![Sign up for Confluent Cloud](https://img.shields.io/badge/Sign%20up%20for%20Confluent%20Cloud-007BFF?style=for-the-badge&logo=apachekafka&logoColor=white)](https://www.confluent.io/get-started/)

<details>
<summary>Install the Prerequisities (Mac/Windows)</summary>

**Mac:**

```bash
brew install uv git && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli
```

**Windows:**

1. Open **PowerShell** (Start menu, type **PowerShell**).
2. Install the tools. If winget asks you to accept its terms, enter `Y`.

   ```powershell
   winget install --id Git.Git -e --scope user --source winget
   winget install --id astral-sh.uv -e --source winget
   winget install --id Hashicorp.Terraform -e --source winget
   winget install --id ConfluentInc.Confluent-CLI -e --source winget
   ```

3. Close PowerShell and open a new window.

Problems on Windows (winget missing or blocked, Windows on Arm)? See the [README](./README.md#prerequisites).

You don't need to install Python. uv downloads Python 3.12, the version this repo is pinned to, the first time you execute `uv run`, regardless of other versions of Python you already have installed on your machine.

</details>

---

## Deploy the Demo

Clone the repository:

```bash
git clone https://github.com/confluentinc/quickstart-ai-ml-functions.git
cd quickstart-ai-ml-functions
```

Run the deployment script and pick Lab 1 when it asks:

```bash
uv run deploy
```

> **Optional:** Register the project-scoped Confluent MCP server in Claude or Codex:
>
> ```bash
> uv run setup-mcp
> ```

---

## Walkthrough

### 1. Understanding the Data

The raw data pipeline is already set up — a Faker connector streams CNC machine telemetry into `cnc_machine_signals`. Explore it in the [Flink SQL workspace](https://confluent.cloud/go/flink) (you'll need to pick your environment to get to the workspace):

```sql
SELECT * FROM cnc_machine_signals;
```

![CNC machine telemetry Data](./assets/lab1/lab1-cnc-digital-twin-results.png)

Example event:

```json
{
 "machine_id": "CNC-1",
 "motor_current": 11.33,
 "rpm": 1453.3511458792168,
 "voltage": 220,
 "vibration_raw": 0.022443748602164096,
 "ts": "..."
}
```

> [!NOTE]
> These machines run motors and spindles at high RPM under load, so they're full of measurable signals:
> - `motor_current` — how hard the motor is working
> - `rpm` — spindle/motor rotational speed
> - `voltage` — supply voltage
> - `vibration_raw` — vibration on the bearings/spindle

---

### 2. Sensor Feature Engineering

Before running anomaly detection, aggregate the raw vibration into fixed time windows and compute an efficiency index.

**Why aggregate?** Raw vibration streams in many times per second and is noisy. Bucketing each machine's readings into 5-second **tumbling windows** turns that firehose into a few stable features per window: `vibration_avg` (the smoothed signal we run detection on), `vibration_peak` (the worst reading in the window — handy for gauging severity), and an averaged `efficiency_index`. This cancels the jitter and cuts the data rate — and because tumbling windows don't overlap, they produce exactly what `ML_DETECT_ANOMALIES` works best on: an evenly spaced series with one value per timestamp per machine. `window_time` is each window's timestamp, which we alias to `ts` and carry downstream as the event time.

Run the following in the Flink SQL workspace:

```sql
CREATE OR ALTER MATERIALIZED TABLE machine_health_features AS
SELECT
    machine_id,
    window_time AS ts,
    AVG(vibration_raw) AS vibration_avg,
    MAX(vibration_raw) AS vibration_peak,
    AVG(rpm / NULLIF(motor_current, 0)) AS efficiency_index
FROM TUMBLE(TABLE cnc_machine_signals, DESCRIPTOR(ts), INTERVAL '5' SECOND)
GROUP BY machine_id, window_start, window_end, window_time;
```

> [!TIP]
> A **materialized table** combines a table definition with a continuous query — Flink keeps it updated automatically as new data arrives, so you query it like a normal table without managing the refresh. Benefits:
> - **Always fresh** — results update continuously as new events stream in.
> - **Logic evolution** — `CREATE OR ALTER` lets you change the query or schema in place; Flink migrates the pipeline for you, no manual offset handling.
>
> [Learn more](https://docs.confluent.io/cloud/current/flink/concepts/materialized-tables.html).

Explore the output:

```sql
SELECT * FROM machine_health_features;
```

---

### 3. Detect Machine Anomalies

Run the following in the Flink SQL workspace. `ML_DETECT_ANOMALIES` trains an independent ARIMA model per machine and flags windows where the average vibration falls outside the predicted confidence interval.

```sql
CREATE OR ALTER MATERIALIZED TABLE equipment_anomalies AS
SELECT
    machine_id,
    ts,
    vibration_avg,
    anomaly.is_anomaly,
    anomaly.forecast_value,
    anomaly.upper_bound
FROM (
    SELECT
        machine_id,
        ts,
        vibration_avg,
        ML_DETECT_ANOMALIES(
            vibration_avg,
            ts,
            JSON_OBJECT(
                'minTrainingSize'      VALUE 50,
                'maxTrainingSize'      VALUE 300,
                'confidencePercentage' VALUE 99.9
            )
        ) OVER (
            PARTITION BY machine_id
            ORDER BY ts
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS anomaly
    FROM machine_health_features
)
WHERE anomaly.is_anomaly = TRUE
  AND vibration_avg > anomaly.upper_bound
  AND vibration_avg > 0.1;  -- severity floor: real bearing-wear vibration is ~30x the noise floor
```

- **`PARTITION BY machine_id`** — trains a separate model per machine, flagging any `vibration_avg` value outside the expected range.
- **`minTrainingSize` (50)** — the minimum readings needed before the model starts detecting: about 4 minutes of 5-second windows per machine.
- **`confidencePercentage` (99.9)** — a higher value widens that range, so fewer points break through: fewer false positives, but you may miss the subtle early signs of wear.
- **`RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`** — each reading is judged against all history up to that point, never future data.
- **`vibration_avg > 0.1` severity floor** — mirrors real condition-monitoring practice: an alert threshold layered on top of statistical detection, so rare low-magnitude exceedances (e.g., right after model warmup) don't page anyone.

![Anomaly Detection](./assets/lab1/lab1-anomaly-chart.png)

Query the results:

```sql
SELECT * FROM equipment_anomalies;
```

| Machine | Timestamp | Vibration | Is Anomaly | Forecast | Upper Bound |
| ------- | --------- | --------- | ---------- | -------- | ----------- |
| CNC-101 | 12:41:54  | 0.90      | true       | 0.10     | 0.85        |
| CNC-103 | 12:45:54  | 0.89      | true       | 0.09     | 0.84        |

Anomalies can indicate bearing wear, spindle imbalance, or tool misalignment.

#### Optional Early Access: Detect Anomalies with Granite FlowState

`AI_DETECT_ANOMALIES` can run IBM Granite FlowState against the same per-machine vibration series. Confluent must enable this Early Access function for your organization; the ARIMA query above remains the default.

Run this block manually after creating `machine_health_features`. The `sql no-parse` fence prevents the lab runner and tests from submitting it automatically.

```sql no-parse
CREATE OR ALTER MATERIALIZED TABLE equipment_anomalies_ai AS
SELECT
    machine_id,
    ts,
    vibration_avg,
    anomaly.is_anomaly,
    anomaly.forecast_value,
    anomaly.lower_bound,
    anomaly.upper_bound
FROM (
    SELECT
        machine_id,
        ts,
        vibration_avg,
        AI_DETECT_ANOMALIES(
            vibration_avg,
            ts,
            JSON_OBJECT(
                'model'                VALUE 'flowstate',
                'minContextSize'       VALUE 20,
                'maxContextSize'       VALUE 200,
                'confidencePercentage' VALUE 99.99,
                'rmseWindowSize'       VALUE 5
            )
        ) OVER (
            PARTITION BY machine_id
            ORDER BY ts
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS anomaly
    FROM machine_health_features
)
WHERE anomaly.is_anomaly = TRUE;
```

Unlike the severity-filtered ARIMA example, this table keeps every anomaly FlowState identifies, including unusually low vibration. FlowState needs 20 windows per machine before it returns model bounds. With 5-second windows, allow roughly two minutes for warmup, then apply the operational severity filter when reading the materialized output:

```sql no-parse
SELECT *
FROM equipment_anomalies_ai
WHERE vibration_avg > upper_bound
  AND vibration_avg > 0.1;
```

Keep this filter outside the materialized-table definition so FlowState receives the complete vibration history it needs for context. The filter applies the same upward-direction and severity rules as the ARIMA example. The models can flag different timestamps, so compare the type and magnitude of their alerts rather than expecting identical rows.

---

## Conclusion

You built an end-to-end predictive maintenance pipeline entirely in Flink SQL: aggregated noisy vibration telemetry into 5-second windows, then used `ML_DETECT_ANOMALIES` to train a per-machine ARIMA model that flags degradation before failure. Everything runs continuously and in real time — each materialized table reprocesses new telemetry the moment it arrives, so anomalies surface automatically and give you early warning to service equipment before it goes down.

---

## Navigation

- **← Back to Overview**: [Main README](./README.md)
- **→ Next Lab**: [Lab 2](./Lab2-Walkthrough.md)
- **🧹 Cleanup**: Run `uv run destroy`
