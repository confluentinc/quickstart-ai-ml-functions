# Lab 4: Transformer Load Forecasting and Anomaly Detection with IBM Granite

> [!IMPORTANT]
> **Early Access:** `AI_FORECAST`, `AI_DETECT_ANOMALIES` and the IBM Granite models are in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Forecast a power transformer's load ahead of time and catch faults within seconds, with two SQL statements and no model training.

**VoltGrid Utilities** runs thousands of substation transformers, and every failure hurts:

- **Cost:** one failed transformer costs about **$2 million** and leaves around **5,000 homes** without power for up to **8 hours**.
- **Today:** load is planned from yesterday's spreadsheet, and faults are found only when a transformer trips.
- **Goal:** see the next peak in time to shift load, and get an alert seconds after a reading looks wrong.

You'll build both from the same live stream: a **load forecast** for planning and a **fault check** for alerting. It's built on **Confluent Cloud for Apache Flink** with [`AI_FORECAST`](https://docs.confluent.io/cloud/current/ai/builtin-functions/forecast.html) and [`AI_DETECT_ANOMALIES`](https://docs.confluent.io/cloud/current/ai/builtin-functions/detect-anomalies.html), running **IBM Granite PatchTST-FM**, a pretrained time-series model that Confluent hosts for you.

**The data** is a real transformer ([ETTh1](https://github.com/zhouhaoyi/ETDataset) benchmark), sped up **60×**: one reading per second stands for one minute, so a day passes in 24 minutes.

<img src="./assets/lab4/lab4-architecture.png" alt="Lab 4 architecture: a Python producer streams transformer readings into transformer_readings; Flink runs AI_FORECAST and AI_DETECT_ANOMALIES into transformer_forecasts and transformer_anomalies, which the live dashboard reads" />

### What you'll build

In ~30 minutes you'll:

1. **Stream** a real transformer's load into Confluent Cloud, one reading per second.
2. **Forecast** the next 36 minutes of load with `AI_FORECAST`, so operators can see a peak coming.
3. **Check every reading** with `AI_DETECT_ANOMALIES`, so a fault raises an alert in seconds.
4. **Break it on purpose** from a live dashboard and watch Flink catch the fault.

<img src="./assets/lab4/dashboard-fault-detected.png" alt="Lab 4 live dashboard: transformer load, 36-minute forecast band, and a simulated overload that Flink flagged 1.2 seconds after the reading" />

Everything runs **in real time**, and **no ML expertise is required**: no training, no feature engineering, no model hosting. The AI is one function call in Flink SQL.

## The AI models: IBM Granite on Confluent

Confluent hosts pretrained **[time-series foundation models](https://docs.confluent.io/cloud/current/ai/builtin-functions/overview.html)**. They already know what patterns like daily cycles and trends look like, so they work on your data with zero training. You pick one with a single argument:

| `'model'` | Model | Best for |
|---|---|---|
| `'patchtst'` (this lab) | IBM Granite PatchTST-FM | Forecasts with a confidence band |
| `'ttm'` (default) | IBM Granite TinyTimeMixer | Fast, lightweight forecasting at scale |
| `'flowstate'` | IBM Granite FlowState | Irregular or mixed-frequency data |
| `'timesfm-2.5'` | Google TimesFM | An alternative foundation model |

## Sign up for Confluent Cloud

1. Create an account on the **[Confluent Cloud sign-up page](https://www.confluent.io/get-started/)**.

> [!WARNING]
> **Don't create a cluster** in the onboarding wizard. Deploy creates one for you. Click the Confluent logo (top-left) to exit the wizard.

2. Add a payment method in **[Billing & payment](https://confluent.cloud/settings/billing/payment)** → **Payment details and contacts**. New sign-ups get free credit, which is used first.
3. **Request Early Access** to the AI functions with **[this form](https://events.confluent.io/early-access-flink-features)**. It's turned on per organization and can take a while, so do it before the workshop.

## Prerequisites

<details>
<summary>for Mac</summary>

No Homebrew yet? Install it from [brew.sh](https://brew.sh) first.

```bash
brew install git uv
brew tap hashicorp/tap
brew install hashicorp/tap/terraform
brew install --cask confluent-cli
```

</details>

<details>
<summary>for Windows</summary>

1. Open **PowerShell** (not as Administrator, and not *PowerShell ISE*): Start menu → type **PowerShell** → **Windows PowerShell**. Windows Terminal works too.
2. Install the tools. If winget asks you to accept its terms, enter `Y`.

    ```powershell
    winget install --id Git.Git -e --scope user --source winget --accept-source-agreements --accept-package-agreements
    winget install --id astral-sh.uv -e --source winget --accept-package-agreements
    winget install --id Hashicorp.Terraform -e --source winget --accept-package-agreements
    winget install --id ConfluentInc.Confluent-CLI -e --source winget --accept-package-agreements
    ```

3. Close **all** PowerShell and Terminal windows, then open a new one, so it picks up the new tools.
4. Run `cd $env:USERPROFILE` before you clone. Avoid OneDrive, Documents and network drives: file syncing locks Terraform's files, and `credentials.env` holds your API key.

**Problems?**

- **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
- **winget fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
- **uv install fails asking for admin rights** (Visual C++ Redistributable): run `winget install --id astral-sh.uv -e --source winget --skip-dependencies`.
- **winget is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages (pick the **AMD64** Terraform build, even on Windows on Arm). Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.

</details>

Check each tool prints a version:

```bash
git --version
uv --version
terraform -version
confluent version
```

> [!WARNING]
> **uv must be 0.13 or newer.** Update with `brew upgrade uv`, `winget upgrade astral-sh.uv` or `uv self update`.

## Deploy

1. Clone the repo and go into it:

    ```bash
    git clone https://github.com/confluentinc/quickstart-ai-ml-functions.git
    cd quickstart-ai-ml-functions
    ```

    **Windows on Arm only** (Surface Pro X, Copilot+ PCs): run this once, so uv uses x64 Python (some packages have no Arm build):

    ```powershell
    uv venv --clear --python cpython-3.12-windows-x86_64-none
    ```

2. **Only if you signed up to Confluent Cloud with SSO:** sign in to the Confluent CLI first. Skip this if you signed up with email and password; deploy asks for them.

    ```bash
    confluent login
    ```

3. Deploy Lab 4:

    ```bash
    uv run deploy lab4
    ```

    | Prompt | Answer |
    |---|---|
    | `Email` and `Password` (first run only, email-and-password accounts) | Your Confluent Cloud login. Deploy saves it to `credentials.env` so it can sign you back in. |
    | `Select cloud provider` | `1` (**aws**, us-east-1) or `2` (**azure**, eastus2) |
    | `Ready to deploy? (y/n)` | `y` |

    Don't press Ctrl+C while deploy runs: stopping Terraform halfway can leave resources that destroy can't find.

    Deploy reuses the API key saved in `credentials.env`, or creates one that belongs to you (your user must be an **OrganizationAdmin**, which it is if you created the organization). It then creates Kafka, Flink and Schema Registry, creates the `transformer_readings` table, and loads the last 75 minutes of readings. It prints your **environment** and **cluster** names at the end.

> [!NOTE]
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab4-demo
```

It creates the forecast and anomaly tables from this guide, waits until they're running, then starts the data generator. Keep it running, and skip to the [dashboard](#watch-it-live-on-the-dashboard).

</details>

## Start the data generator

Open a **new terminal** and go to the repo folder:

```bash
cd quickstart-ai-ml-functions
uv run lab4-stream
```

This is VoltGrid's transformer sensor: one reading per second, timestamped now. The 6-day dataset loops, so it never runs out.

> [!IMPORTANT]
> **Keep this terminal running for the rest of the lab.** If you stop it, run it again; it fills in what it missed.

## Connect to Flink and explore the data

1. Go to the [Flink UI](https://confluent.cloud/go/flink), select the **environment** deploy printed, and click **Continue**.

    <img src="./assets/lab4/select-flink-environment.png" alt="The Navigate to your Flink compute pools dialog with the environment selected" width="450">

2. On your compute pool card, click **SQL Workspace**.

    <img src="./assets/lab4/open-sql-workspace.png" alt="The compute pool card with its SQL Workspace button" width="400">

3. Set **Use database** to the cluster deploy printed (**Use catalog** is usually pre-filled).

    <img src="./assets/lab4/set-catalog-database.png" alt="The SQL workspace with Use catalog and Use database set" width="600">

4. See what the sensor sends. Paste this into the cell and click **Run**. It shows the first 20 readings deploy loaded:

    ```sql no-parse
    SELECT
      reading_time,
      HUFL AS transformer_load,
      OT   AS oil_temperature
    FROM transformer_readings
    LIMIT 20;
    ```

    <img src="./assets/lab4/readings-query.png" alt="The first readings: one row per second with transformer_load and oil_temperature" width="750">

    | Column | What it is |
    |---|---|
    | `HUFL` (`transformer_load`) | High UseFul Load: **the number VoltGrid plans around and protects**. It's scaled, so negative values are normal. |
    | `OT` (`oil_temperature`) | Oil Temperature, which rises with sustained load |

> [!TIP]
> Run each new statement in a **new cell** (the **+** at a cell's top left). Click **Stop** on a `SELECT` when you're done with it.

## Forecast the load with AI_FORECAST

**For VoltGrid:** running a transformer above its limit at every daily peak wears it out until it trips. Today operators plan from yesterday's spreadsheet, so they see a peak only when it hits. With a live forecast they can:

- **Move load** to a neighbouring transformer before the peak.
- **Schedule crews** in the quiet hours the forecast shows.
- **Avoid the $2 million failure** and 5,000 homes without power.

Run this in a new cell:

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

**What it does, in real time:**

**The SQL, in one line:** `TUMBLE` averages the readings into 10-second windows → `AI_FORECAST ... OVER` forecasts from all history so far → `UNNEST` gives one row per future point. `CREATE OR ALTER MATERIALIZED TABLE` keeps the result up to date in a Kafka topic.

| Parameter | Value | What it means for VoltGrid |
|---|---|---|
| `INTERVAL '10' SECONDS` | 10 s windows | Averages the load: planning needs the trend, not every blip |
| `minContextSize` / `maxContextSize` | 432 | Looks at the last 72 min (3 real days), so it knows the daily rhythm |
| `horizon` | 216 | Predicts 36 min ahead (36 real hours): time to move load before the peak |
| `model` | `'patchtst'` | IBM Granite PatchTST-FM. Swap models with one word, no retraining |

1 second in the lab = 1 real minute. You'll see *Successfully created materialized table*. Each forecast is one row per future point. `forecast_q10` and `forecast_q90` form an 80% band, so operators can plan for the high end, not just the average.

> [!NOTE]
> Flink first works through the history, so the **first forecasts appear within a minute or two**. After that, a new one arrives every 10 seconds.

> [!WARNING]
> **`Function 'AI_FORECAST(...)' does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

**See what's coming.** In a new cell:

```sql no-parse
SELECT forecast_time, forecast_mean, forecast_q10, forecast_q90
FROM transformer_forecasts
WHERE horizon_step = 36;
```

`horizon_step = 36` keeps the point that was predicted **36 windows (6 minutes) ahead**, so each row shows what the model promised six minutes before that moment. That's the lead time an operator gets to move load.

Click **Time series view** above the results, then **Add Column** and tick both `forecast_q10` and `forecast_q90` (click outside the menu to close it):

<img src="./assets/lab4/forecast-chart.png" alt="Time series view: forecast_mean between forecast_q10 and forecast_q90, predicting the load climbing toward the next peak" width="750">

**How to read it:**

- **Purple line:** the model's best guess for the load, 6 minutes ahead.
- **Pink and blue lines:** the low and high end. The real load should land between them 8 times out of 10.
- **Line going up or down:** a peak or a dip is coming. Your chart depends on the time of day you run it; the model works it out from history alone, with no calendar or weather.
- **Lines far apart:** the model is less sure, so plan for the blue line, not the purple one.

**How VoltGrid uses it:** if the blue line heads above the transformer's safe limit, operators move load **before** the peak, not after it trips. This table can feed a scheduling or alerting system directly.

## Catch faults with AI_DETECT_ANOMALIES

**For VoltGrid:** forecasts help planning, but some faults can't be planned for: a short circuit, a failing cooling fan, a feeder dropping off. Today they're found when the transformer trips or a customer calls. Catching the first bad reading lets operators:

- **Act in seconds**, before a fault becomes a failure.
- **Send a crew** to the right transformer, with the reading that triggered the alert.
- **Trust the alerts**, because normal daily swings don't fire them.

This statement predicts **every reading** from the ones before it, in real time, and flags anything outside the expected range:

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

**What it does, in real time:**

**The SQL, in one line:** `AI_DETECT_ANOMALIES ... OVER` checks each reading against the ones before it → the outer `WHERE` skips the first readings, while the model is still learning "normal".

| Parameter | Value | What it means for VoltGrid |
|---|---|---|
| `minContextSize` / `maxContextSize` | 4,320 | "Normal" is the last 72 min (3 real days), so the daily swing doesn't page anyone |
| `confidencePercentage` | 99.99 | Flags only readings outside the range that 99.99% of normal readings fall in: real alerts, not noise |
| `rmseWindowSize` | 240 | Sizes the expected range from the last 4 min of model error: tight when load is steady, wider when it's jumpy |
| `model` | `'patchtst'` | The same Granite model as the forecast, no retraining |

Every reading gets an `expected` value and a `deviation`, so operators see how far off it is and handle the worst first.

**Watch for alerts.** In a new cell, run this and **leave it running**:

```sql no-parse
SELECT reading_time, actual, expected, deviation, simulated_fault
FROM transformer_anomalies
WHERE is_anomaly AND ABS(deviation) > 2;
```

The transformer is healthy, so nothing shows yet. The model does flag a few tiny blips (a fraction of a unit off); `ABS(deviation) > 2` drops those so operators only see faults worth acting on. The filter lives in this query, not in the table, so the model still sees every reading and its idea of "normal" stays accurate. Next, you'll break it.

## Watch it live on the dashboard

1. Open **another new terminal** (keep `lab4-stream` running), go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab4-dashboard
    ```

    It opens http://localhost:8050, VoltGrid's control-room view:

    <img src="./assets/lab4/dashboard-healthy.png" alt="The dashboard with a healthy transformer: live load, forecast band and no alerts">

    **How to read it:**

    - **Blue line (left of "now"):** the real load, one reading per second.
    - **Orange line (right of "now"):** the forecast for the next 36 minutes. The shaded band is the low-to-high range.
    - **Pale band around the blue line:** the anomaly check's expected range. A reading outside it is flagged.
    - **Peak, next 36 min:** the highest load coming, and when.
    - **Dots at the top:** green means data is flowing through that step, amber means it is catching up.

    **How VoltGrid uses it:** one screen shows what's happening now and the next peak coming.

2. Click **Overload spike**. The data generator adds +8 to the next 20 readings (20 seconds), like a sudden surge, then eases back to normal over 10 seconds. Flink scores each reading as soon as the next one arrives, so the alert lands within a few seconds. The generator also labels those readings `simulated_fault = TRUE`, so a test fault is never mistaken for a real one. Flink doesn't use the label to find the fault.

    <img src="./assets/lab4/dashboard-fault-detected.png" alt="The dashboard after an overload spike: Flink flagged it 1.2 s after the reading, +8.1 from expected">

    **How to read it:**

    - **Blue line jumps up at "now":** the overload.
    - **Red dot:** Flink flagged the fault. You get **one alert per fault**, at its first reading.
    - **Alerts panel:** each row is an **anomaly Flink detected**: the actual load, what the model expected, and how fast Flink caught it (within a few seconds).

    **How VoltGrid uses it:** an operator is alerted seconds after the first bad reading, not when 5,000 homes go dark.

> [!NOTE]
> **Your numbers will differ from the screenshot.** They depend on where the daily cycle is when you click.

3. Back in the workspace, the alert query shows the same reading. It can take **up to a minute** to appear here: the workspace shows results once Flink commits them, while the dashboard shows them straight away. If you stopped the query, run it again in a new cell:

    ```sql no-parse
    SELECT reading_time, actual, expected, deviation, simulated_fault
    FROM transformer_anomalies
    WHERE is_anomaly AND ABS(deviation) > 2;
    ```

    <img src="./assets/lab4/flink-anomaly-alert.png" alt="Flink results: the flagged reading with actual 19.44, expected 11.31, deviation 8.13 and simulated_fault TRUE" width="750">

    **How to read it:** one row per fault: the `actual` load, the `expected` load, and the `deviation` between them (about **+8** for an overload spike).

    **How VoltGrid uses it:** this table is a live alert feed. Route it to paging, ticketing or a maintenance crew.

> [!TIP]
> **Flink found this fault on its own.** `AI_DETECT_ANOMALIES` only sees the load and its timestamp. Nobody wrote a rule or a threshold, and the model never sees the `simulated_fault` flag. The data generator adds that flag only so you can confirm the alert matches the fault you injected.

Try **Sudden load loss** too: −8 for 20 seconds, like a feeder dropping off the transformer. You'll get a second alert with a deviation of about −8.

## Why this matters

- **Real time, end to end:** every reading is forecast and checked within seconds of arriving.
- **No ML expertise required:** no training, feature store or model serving. Switch models by changing one word.
- **Scales with the fleet:** add transformers, and `PARTITION BY transformer_id` gives each one its own forecast and fault check.

## Clean up

> [!CAUTION]
> **The cloud resources keep billing until you destroy them.** Run this when you're done, even if you plan to come back later; deploy recreates everything in about 10 minutes.

1. Stop `lab4-stream` (or `lab4-demo`) and `lab4-dashboard` with **Ctrl+C**.
2. Remove everything (**all labs** you deployed, about 2 minutes):

    ```bash
    uv run destroy
    ```

    | Prompt | Answer |
    |---|---|
    | `Select cloud provider to destroy` | The cloud you deployed to: `1` (**aws**) or `2` (**azure**). Destroy removes everything either way. |
    | `Are you sure you want to proceed? (y/n)` | `y` |
    | `Also delete saved credentials in credentials.env? (y/N)` | `y` if you're done with all labs |

    Destroy also deletes the API key that deploy created.

## Navigation

- **← Back to Overview**: [Main README](./README.md)
- **← Previous Lab**: [Lab 3](./Lab3-Walkthrough.md)
