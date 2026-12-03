# Lab 5: Grid Feeder Forecasting with Three Foundation Models

> [!IMPORTANT]
> **Early Access:** `AI_FORECAST`, `AI_DETECT_ANOMALIES_ADVANCED_PTF` and the IBM Granite models are in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Forecast tomorrow's demand with three AI models side by side, see which one is closest, and watch every feeder for faults, with two SQL statements and no model training.

**DuneGrid Distribution** runs the feeders that supply a city's neighbourhoods, and both planning and outages cost money:

- **Cost:** a feeder outage that nobody notices for an hour leaves around **3,000 homes** in the dark and costs about **$40,000**. A poor day-ahead forecast costs thousands more each day in power bought at short notice.
- **Today:** planners forecast tomorrow in a spreadsheet and argue about which model to trust; outages are found when customers call.
- **Goal:** a day-ahead forecast with evidence for which model is best, and an alert on the first bad reading of any feeder.

You'll build both from the same live stream: a **model comparison** for planning and a **fleet-wide fault check** for alerting. It's built on **Confluent Cloud for Apache Flink** with [`AI_FORECAST`](https://docs.confluent.io/cloud/current/ai/builtin-functions/forecast.html), running three pretrained models that Confluent hosts for you, and `AI_DETECT_ANOMALIES_ADVANCED_PTF`, which scores every reading of every feeder with IBM Granite TSPulse.

**The data** is real: load current (in amperes) of three feeder zones in Laayoune, Morocco, every 10 minutes ([UCI smart-meter dataset](https://archive.ics.uci.edu/dataset/1158)), sped up **60×**: one reading every 10 seconds stands for 10 minutes, so a day passes in 24 minutes.

<img src="./assets/lab5/lab5-architecture.png" alt="Lab 5 architecture: a Python producer streams three feeder zones into zone_readings; Flink runs AI_FORECAST with three models into zone_forecasts and AI_DETECT_ANOMALIES_ADVANCED_PTF into zone_anomalies, which the live dashboard reads" />

### What you'll build

In ~30 minutes you'll:

1. **Stream** three feeder zones into Confluent Cloud, one reading per zone every 10 seconds.
2. **Forecast** the next day of zone 2's load with **three models in one statement**, and score them against what actually happens.
3. **Watch every zone** with one `AI_DETECT_ANOMALIES_ADVANCED_PTF` statement, each zone judged against its own history.
4. **Break a feeder on purpose** from a live dashboard and watch Flink catch it.

<img src="./assets/lab5/dashboard-fault-detected.png" alt="Lab 5 live dashboard: zone 2's load with three models' day-ahead forecasts and an accuracy leaderboard, and the three feeder zones with a simulated zone 3 outage that Flink flagged" />

Everything runs **in real time**, and **no ML expertise is required**: no training, no feature engineering, no model hosting. The AI is one function call in Flink SQL.

## The AI models: IBM Granite on Confluent

Confluent hosts pretrained **[time-series foundation models](https://docs.confluent.io/cloud/current/ai/builtin-functions/overview.html)**. They already know what patterns like daily cycles and trends look like, so they work on your data with zero training. You pick one with a single argument, which is what makes comparing them easy:

| `'model'` | Model | Best for |
|---|---|---|
| `'ttm'` (default) | IBM Granite TinyTimeMixer | Fast, lightweight forecasting at scale |
| `'patchtst'` | IBM Granite PatchTST-FM | Forecasts with a confidence band |
| `'flowstate'` | IBM Granite FlowState | Irregular or mixed-frequency data |
| `'timesfm-2.5'` | Google TimesFM | An alternative foundation model |

The anomaly check uses **IBM Granite TSPulse**, which looks at the *shape* of the recent signal, so it catches readings whose pattern is wrong, not just values outside a band.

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
4. Run `cd $env:USERPROFILE` before you clone. Avoid OneDrive, Documents and network drives: file syncing locks Terraform's files, and `credentials.env` holds your login and API key.

**Problems?**

- **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
- **winget fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
- **uv install fails asking for admin rights** (Visual C++ Redistributable): run `winget install --id astral-sh.uv -e --source winget --skip-dependencies`.
- **winget is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages (pick the **AMD64** Terraform build, even on Windows on Arm). Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.
- **Certificate errors on a company network** (`SSL certificate problem`, `UnknownIssuer`): run `git config --global http.sslBackend schannel` and `git config --global http.schannelCheckRevoke false` for git and `$env:UV_SYSTEM_CERTS = 1` for uv. If deploy still can't reach Schema Registry or Kafka, your company proxy or VPN blocks it: use another network.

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

    <details>
    <summary>Windows on Arm only (Snapdragon / Copilot+ PCs)</summary>

    ```powershell
    uv venv --clear --python cpython-3.12-windows-x86_64-none
    ```

    </details>

2. **Only if you signed up to Confluent Cloud with SSO:** sign in to the Confluent CLI first.

    ```bash
    confluent login
    ```

3. Deploy Lab 5:

    ```bash
    uv run deploy lab5
    ```

    | Prompt | Answer |
    |---|---|
    | `Email` and `Password` (first run only, email-and-password accounts) | Your Confluent Cloud login. Deploy saves it to `credentials.env` so it can sign you back in. |
    | `Select cloud provider` | `1` (**aws**, us-east-1) or `2` (**azure**, eastus2) |
    | `Ready to deploy? (y/n)` | `y` |

> [!NOTE]
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**. It also loads the last 11 days of feeder history (4.6 hours of readings), so the models have something to learn from straight away.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab5-demo
```

It creates the forecast and anomaly tables from this guide, waits until they're running, then starts the data generator. Keep it running, and skip to the [dashboard](#watch-it-live-on-the-dashboard).

</details>

## Start the data generator

Open a **new terminal** and go to the repo folder:

```bash
cd quickstart-ai-ml-functions
uv run lab5-stream
```

This is DuneGrid's smart meters: one reading per zone every 10 seconds, timestamped now. The 60-day dataset loops, so it never runs out.

> [!IMPORTANT]
> **Keep this terminal running for the rest of the lab.** If you stop it, run it again; it fills in what it missed.

## Connect to Flink and explore the data

1. Go to the [Flink UI](https://confluent.cloud/go/flink), select the **environment** deploy printed, and click **Continue**.

    <img src="./assets/lab4/select-flink-environment.png" alt="The Navigate to your Flink compute pools dialog with the environment selected" width="450">

2. On your compute pool card, click **SQL Workspace**.

    <img src="./assets/lab4/open-sql-workspace.png" alt="The compute pool card with its SQL Workspace button" width="400">

3. Set **Use database** to the cluster deploy printed (**Use catalog** is usually pre-filled).

    <img src="./assets/lab4/set-catalog-database.png" alt="The SQL workspace with Use catalog and Use database set" width="600">

4. See what the meters send. Replace the cell's contents with this and click **Run**:

    ```sql no-parse
    SELECT zone, reading_time, load_amps
    FROM zone_readings
    LIMIT 30;
    ```

    | Column | What it is |
    |---|---|
    | `zone` | The feeder zone: `zone1`, `zone2` or `zone3` |
    | `load_amps` | The zone's load current in amperes: **the number DuneGrid plans around**. More current, more demand. |
    | `simulated_fault` | `TRUE` only for readings you change from the dashboard later |

    Click **Time series view** to see the shape: load is lowest around 2 am, peaks late morning, dips in the afternoon and peaks again in the evening, every 24 minutes. Zone 2 is the biggest, peaking around 200 A.

> [!TIP]
> Run each new statement in a **new cell** (the **+** at a cell's top left). Click **Stop** on a `SELECT` when you're done with it.

## Forecast tomorrow with three models

**For DuneGrid:** utilities buy power and plan crews a day ahead, in half-hour slots. A forecast that's off means buying power at short notice, which costs more. The planners have three candidate models and no way to tell which is right for their feeders. Running them side by side lets them:

- **Plan the next day** from a real forecast, not yesterday's spreadsheet.
- **Pick the model with evidence**, scored on what actually happened.
- **Switch models** in seconds if another one starts doing better.

Run this in a new cell:

```sql
CREATE OR ALTER MATERIALIZED TABLE zone_forecasts
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
WITH half_hourly AS (
  SELECT zone, window_end, window_time, AVG(load_amps) AS load_amps
  FROM TABLE(TUMBLE(TABLE zone_readings, DESCRIPTOR(reading_time), INTERVAL '30' SECONDS))
  WHERE zone = 'zone2'
  GROUP BY zone, window_start, window_end, window_time
),
predictions AS (
  SELECT 'ttm' AS model, zone, window_end,
    AI_FORECAST(load_amps, window_time,
      JSON_OBJECT('model' VALUE 'ttm', 'horizon' VALUE 48,
                  'minContextSize' VALUE 512, 'maxContextSize' VALUE 512)
    ) OVER (PARTITION BY zone ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prediction
  FROM half_hourly
  UNION ALL
  SELECT 'patchtst' AS model, zone, window_end,
    AI_FORECAST(load_amps, window_time,
      JSON_OBJECT('model' VALUE 'patchtst', 'horizon' VALUE 48,
                  'minContextSize' VALUE 512, 'maxContextSize' VALUE 512)
    ) OVER (PARTITION BY zone ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prediction
  FROM half_hourly
  UNION ALL
  SELECT 'flowstate' AS model, zone, window_end,
    AI_FORECAST(load_amps, window_time,
      JSON_OBJECT('model' VALUE 'flowstate', 'horizon' VALUE 48,
                  'minContextSize' VALUE 512, 'maxContextSize' VALUE 512)
    ) OVER (PARTITION BY zone ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prediction
  FROM half_hourly
),
issued AS (
  SELECT model, zone, window_end, prediction.forecast AS forecast
  FROM predictions
  WHERE CARDINALITY(prediction.forecast) > 0
)
SELECT
  model,
  zone,
  CAST(window_end AS TIMESTAMP_LTZ(3))                             AS issued_at,
  CAST(step_number AS INT)                                         AS horizon_step,
  TIMESTAMPADD(SECOND, 30 * CAST(step_number AS INT),
               CAST(window_end AS TIMESTAMP_LTZ(3)))               AS forecast_time,
  step_mean                                                        AS forecast_mean,
  step_q10                                                         AS forecast_q10,
  step_q90                                                         AS forecast_q90
FROM issued
CROSS JOIN UNNEST(forecast) WITH ORDINALITY
  AS step(step_time, step_mean, step_q10, step_q50, step_q90, step_number);
```

**The SQL, in one line:** `TUMBLE` averages the readings into half-hour slots (30 seconds here) → three `AI_FORECAST ... OVER` calls, one per model, forecast from the same history → `UNION ALL` puts them in one table, labelled by `model` → `UNNEST` gives one row per future half-hour.

| Parameter | Value | What it means for DuneGrid |
|---|---|---|
| `minContextSize` / `maxContextSize` | 512 | Looks at the last 512 half-hours (about 11 real days), so it knows the daily and weekly rhythm |
| `horizon` | 48 | Predicts the next 48 half-hours: a full day ahead (24 minutes here) |
| `model` | `'ttm'`, `'patchtst'`, `'flowstate'` | Three models on identical input. Adding a fourth is one more `UNION ALL` branch |

You'll see *Successfully created materialized table*. Every forecast comes with `forecast_q10` and `forecast_q90`, an 80% band, so planners can plan for the high end, not just the average.

> [!NOTE]
> Three models work through the history first, so the first forecasts take **a few minutes**. **Run each `CREATE` only once:** running it again restarts the windows and leaves the table empty for a long time.

> [!WARNING]
> **`Function 'AI_FORECAST(...)' does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

**Score the models.** Wait a few minutes so some forecasts have come true, then in a new cell:

```sql no-parse
WITH actual AS (
  SELECT window_end, AVG(load_amps) AS load_amps
  FROM TABLE(TUMBLE(TABLE zone_readings, DESCRIPTOR(reading_time), INTERVAL '30' SECONDS))
  WHERE zone = 'zone2' AND NOT simulated_fault
  GROUP BY window_start, window_end
)
SELECT f.model,
       ROUND(AVG(ABS(f.forecast_mean - a.load_amps)), 1) AS mean_abs_error_amps,
       COUNT(*)                                          AS points_scored
FROM zone_forecasts f
JOIN actual a ON f.forecast_time = CAST(a.window_end AS TIMESTAMP_LTZ(3))
GROUP BY f.model;
```

**How to read it:** one row per model. `mean_abs_error_amps` is how far, on average, its forecasts were from the real half-hour load. **Lower is better.** The numbers keep updating as new half-hours come true.

**How DuneGrid uses it:** the planners use the closest model for tomorrow's plan, and keep scoring all three, because the best model can differ from feeder to feeder and season to season. The dashboard shows the same leaderboard live.

## Watch every feeder with AI_DETECT_ANOMALIES_ADVANCED_PTF

**For DuneGrid:** forecasts help planning, but some faults can't be planned for: a breaker trips, a cable fails, a zone suddenly draws far more than it should. Today they're found when customers call. Checking every reading of every feeder lets operators:

- **Act on the first bad reading**, not the first phone call.
- **Cover the whole fleet with one statement**: each zone is judged against its own normal, so a small zone isn't drowned out by a big one.
- **Trust the alerts**, because daily swings and quiet nights don't fire them.

This statement scores **every reading of every zone**, in real time:

```sql
CREATE OR ALTER MATERIALIZED TABLE zone_anomalies
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT zone, reading_time, load_amps, simulated_fault,
       anomaly_score, tracker_threshold, is_anomaly
FROM AI_DETECT_ANOMALIES_ADVANCED_PTF(
  input        => TABLE zone_readings PARTITION BY zone,
  value_column => DESCRIPTOR(load_amps),
  on_time      => DESCRIPTOR(reading_time),
  config       => '{"contextLength": 512, "warmupLength": 1024, "trackerName": "evt", "trackerArgs": {"q": 0.0001}, "aggregationWindowLength": 8, "snaiveAcfThreshold": 0.8, "statefulRanking": true, "flagTrim": true, "bufferSize": 1}'
);
```

**The SQL, in one line:** a *table function*: you hand it the whole table, `PARTITION BY zone`, and it keeps a separate model and threshold for each zone → every reading gets an `anomaly_score`, and `is_anomaly` when the score crosses `tracker_threshold`.

| Setting | Value | What it means for DuneGrid |
|---|---|---|
| `PARTITION BY zone` | | One independent check per zone, in one statement. Add zones to the stream and they're covered too. |
| `contextLength` | 512 | Each reading is judged against the zone's last 512 readings (3.5 real days) |
| `warmupLength` | 1,024 | Learns what a normal score looks like (7 real days) before trusting its threshold |
| `trackerName` / `trackerArgs` | `evt`, `q` 0.0001 | Sets the threshold with extreme value theory: flags only scores expected about once in 10,000 readings, so normal swings don't page anyone |
| `aggregationWindowLength` | 8 | Smooths the score over 8 readings, so a single noisy reading doesn't raise an alert |
| `bufferSize` | 1 | Scores each reading as soon as it arrives, instead of in batches |

Unlike Lab 4's `AI_DETECT_ANOMALIES`, this doesn't compare each reading with a forecast band. IBM Granite TSPulse turns the recent signal into a score, so a zone whose *pattern* goes wrong is caught even when each value looks plausible.

Flink works through the history first (a few minutes), then keeps up with the live stream. **List the alerts** in a new cell:

```sql no-parse
SELECT zone, reading_time, load_amps, anomaly_score, tracker_threshold, simulated_fault
FROM zone_anomalies
WHERE is_anomaly;
```

**How to read it:** each row is a reading Flink flagged: the zone, its load, and how far the `anomaly_score` is above the `tracker_threshold`. The history already holds a **real outage**, about 3 real days before you deployed: zone 1 drops to zero for over an hour, and when its customers are switched over to zone 2, zone 2 is flagged too. You'll also see a few smaller real events, such as zone 1 running at half load for half an hour, or a meter stuck on one value. About **half an hour after you deploy**, the data replays another real zone 1 outage, live.

> [!TIP]
> **Flink found these outages on its own,** from the load and its timestamp alone: no rules, no thresholds to set per zone. Because the score is smoothed over 8 readings, one outage flags a short run of readings: the first flag comes with the first bad reading, and the run ends a little after the zone recovers.

## Watch it live on the dashboard

1. Open **another new terminal** (keep `lab5-stream` running), go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab5-dashboard
    ```

    It opens http://localhost:8060, DuneGrid's control-room view:

    <img src="./assets/lab5/dashboard-healthy.png" alt="The dashboard with healthy feeders: zone 2's load with three models' day-ahead forecasts, the accuracy leaderboard, and three zone cards all showing Normal">

    **How to read it:**

    - **Dark line (left of "now"):** zone 2's real load, one reading every 10 seconds.
    - **Coloured lines (right of "now"):** each model's forecast for the next real day. The shaded band is the selected model's low-to-high range.
    - **Which model is closest?** Each model's average error over the last real day; the closest is marked. Click a model to show its band.
    - **Feeder zones:** each zone's load, and below it the anomaly score as a share of its threshold. Bars above the dashed **limit** line are flagged.
    - **Dots at the top:** green means data is flowing through that step, amber means it is catching up.

    **How DuneGrid uses it:** one screen shows tomorrow's plan, which model to trust, and the health of every feeder.

> [!NOTE]
> **The first time, the dashboard can take a few minutes to catch up.** The fault buttons turn on when the anomaly check is live.

2. Click **Zone 3 outage**. The data generator drops zone 3's load to zero for the next 6 readings (one real hour), then eases it back. It labels every changed reading `simulated_fault = TRUE` so you can tell a test fault from a real one.

    <img src="./assets/lab5/dashboard-fault-detected.png" alt="The dashboard after a zone 3 outage: the zone 3 card shows Alert, red bars above the limit line, and Flink flagged it about 10 seconds after the reading">

    **How to read it:**

    - **Zone 3's line drops to zero:** the outage. The other zones carry on as normal.
    - **Red dots and red bars:** Flink flagged the readings, only in zone 3.
    - **Alerts panel:** one row per run of flagged readings: the zone, the load, the peak score against the threshold, and how fast Flink caught it (about 10 seconds: Flink scores a reading once the next one arrives).

    **How DuneGrid uses it:** a crew is sent to the right feeder within one reading of the first bad one, not after the first complaint.

3. Back in the workspace, run the alert query again. The same readings show up in **about a minute**: the workspace shows results once Flink commits them, while the dashboard shows them straight away.

Try **Zone 2 overload** too: zone 2's load jumps by 60% for an hour, like a fault drawing current it shouldn't. The leaderboard leaves faulty half-hours out, so a fault never counts against a model.

## Why this matters

- **Pick models with evidence, not opinions:** three foundation models run on the same live data and are scored on what actually happened. Swapping or adding one is one word in SQL.
- **One statement watches the whole fleet:** `PARTITION BY zone` gives every feeder its own model and threshold. Ten feeders or ten thousand, the SQL is the same.

## Clean up

> [!CAUTION]
> **The cloud resources keep billing until you destroy them.** Run this when you're done, even if you plan to come back later; deploy recreates everything in about 10 minutes.

1. Stop `lab5-stream` (or `lab5-demo`) and `lab5-dashboard` with **Ctrl+C**.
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
- **← Previous Lab**: [Lab 4](./Lab4-Walkthrough.md)
