# Lab 5: Grid Feeder Fault Detection with IBM Granite TSPulse

> [!IMPORTANT]
> **Early Access:** `AI_DETECT_ANOMALIES_ADVANCED_PTF` and IBM Granite TSPulse are in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Watch every feeder of a city's grid with one SQL statement, turn the alerts into incidents, and break a feeder on purpose to watch Flink catch it.

**DuneGrid Power** supplies the city of Laayoune, Morocco, through three feeder zones, and every unnoticed outage hurts:

- **Cost:** a dark feeder zone leaves about **20,000 customers** without power, and each hour costs around **$50,000** in penalties and lost sales.
- **Today:** outages are found when customers call, and it takes about **40 minutes** to work out which zone is down and whether its load moved onto a neighbour.
- **Goal:** an alert per zone within seconds, grouped into incidents that say what happened (outage, drop, surge) and how bad it is.

You'll build both from the same live stream: an **anomaly check** on every feeder and an **incident list** for the control room. It's built on **Confluent Cloud for Apache Flink** with `AI_DETECT_ANOMALIES_ADVANCED_PTF`, running **IBM Granite TSPulse**, a pretrained time-series model that Confluent hosts for you, and `MATCH_RECOGNIZE`.

**The data** is real [smart-meter readings from Laayoune](https://archive.ics.uci.edu/dataset/1158), sped up **60×**: one reading per zone every 10 seconds stands for 10 minutes, so a day passes in 24 minutes.

<img src="./assets/lab5/lab5-architecture.png" alt="Lab 5 architecture: a Python producer streams feeder readings into zone_readings; Flink runs AI_DETECT_ANOMALIES_ADVANCED_PTF into zone_anomalies and MATCH_RECOGNIZE into zone_incidents, which the live dashboard reads" />

### What you'll build

In ~30 minutes you'll:

1. **Stream** three feeder zones' load into Confluent Cloud, one reading per zone every 10 seconds.
2. **Score every feeder** with one `AI_DETECT_ANOMALIES_ADVANCED_PTF` statement, so a fault raises an alert on the right zone.
3. **Group alerts into incidents** with `MATCH_RECOGNIZE`, each with a kind and a severity.
4. **Break a feeder on purpose** from a live dashboard and watch Flink catch it.

<img src="./assets/lab5/dashboard-fault-detected.png" alt="Lab 5 live dashboard: three feeder zones, a simulated zone 3 outage flagged by Flink, and the incidents list" />

Everything runs **in real time**, and **no ML expertise is required**: no training, no per-feeder rules. The AI is one function call in Flink SQL.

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
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab5-demo
```

It creates the anomaly and incident tables from this guide, waits until they're running, then starts the data generator. Keep it running, and skip to the [dashboard](#watch-it-live-on-the-dashboard).

</details>

## Start the data generator

Open a **new terminal** and go to the repo folder:

```bash
cd quickstart-ai-ml-functions
uv run lab5-stream
```

These are DuneGrid's feeder meters: one reading per zone every 10 seconds, timestamped now. The 60-day dataset loops, so it never runs out. Real outages arrive about **28 minutes** (zone 1) and **50 minutes** (zone 2) after deploy.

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
    LIMIT 9;
    ```

    <img src="./assets/lab5/readings-query.png" alt="Results with all three zones, their reading times, and loads in amperes" width="750">

    | Column | What it is |
    |---|---|
    | `zone` | The feeder zone: `zone1`, `zone2` or `zone3` |
    | `load_amps` | The zone's load in amperes: **the number DuneGrid watches**. 0 A means the zone is dark. |

> [!TIP]
> Run each new statement in a **new cell** (the **+** at a cell's top left). Click **Stop** on a `SELECT` when you're done with it.

## Catch faults with AI_DETECT_ANOMALIES_ADVANCED_PTF

**For DuneGrid:** each zone has its own daily rhythm, so one fixed rule either misses faults or pages all night. Scoring each zone against its own history lets operators:

- **Know which zone** is down, seconds after its first bad reading.
- **Catch drops and surges**, not only zero load.
- **Trust the alerts**, because each zone's normal swings don't fire them.

Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE zone_anomalies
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

**The SQL, in one line:** `PARTITION BY zone` gives each feeder its own model state → TSPulse scores every reading → `is_anomaly` is true when the score crosses that zone's learned `tracker_threshold`.

| Parameter | Value | What it means for DuneGrid |
|---|---|---|
| `contextLength` | 512 | Scores each reading against the last 512 (85 min, about 3.5 real days), so the daily rhythm counts as normal |
| `warmupLength` | 1024 | Learns each zone for 1,024 readings before alerting. Deploy loads them, so alerts start right away |
| `trackerName` / `q` | `evt` / 0.0001 | Sets each zone's threshold from the extreme tail of its own scores. A smaller `q` means fewer, more serious alerts |
| `aggregationWindowLength` | 8 | Judges the score over 8 readings (80 real minutes), so one noisy reading doesn't page anyone |

Leave the other keys as they are. You'll see *Successfully created materialized table*.

> [!NOTE]
> The history takes a few minutes to score. **Run each `CREATE` only once:** if it says the table already exists, it's already running, so go on.

> [!WARNING]
> **`Function ... does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

**See the alerts.** In a new cell:

```sql no-parse
SELECT zone, reading_time, load_amps, anomaly_score, tracker_threshold, simulated_fault
FROM zone_anomalies
WHERE is_anomaly;
```

<img src="./assets/lab5/alerts-query.png" alt="Flink flags zone 1 at zero amps with a score above its threshold" width="750">

**How to read it:** one row per flagged reading. Look for `zone1` at **0 A**, a real outage from the history: its `anomaly_score` is far above its `tracker_threshold`.

**How DuneGrid uses it:** the alert names the zone, so a crew goes to the right feeder.

## Turn alerts into incidents with MATCH_RECOGNIZE

**For DuneGrid:** an outage flags dozens of readings in a row. Operators need **one incident** per event, saying what happened and how bad it is, so they handle the worst first.

Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE zone_incidents
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT zone, started, ended, flagged_readings,
       normal_amps, lowest_amps, highest_amps, severity,
       CASE
         WHEN severity < 4 THEN 'minor'
         WHEN lowest_amps < 1 THEN 'outage'
         WHEN lowest_amps < 0.7 * normal_amps
          AND (highest_amps <= 1.3 * normal_amps OR first_amps <= normal_amps) THEN 'drop'
         WHEN highest_amps > 1.3 * normal_amps THEN 'surge'
         ELSE 'unusual shape'
       END AS kind,
       simulated
FROM zone_anomalies
MATCH_RECOGNIZE (
  PARTITION BY zone
  ORDER BY `$rowtime`
  MEASURES
    N.load_amps                                            AS normal_amps,
    FIRST(A.load_amps)                                    AS first_amps,
    FIRST(A.reading_time)                                  AS started,
    LAST(A.reading_time)                                   AS ended,
    COUNT(A.reading_time)                                  AS flagged_readings,
    MIN(A.load_amps)                                       AS lowest_amps,
    MAX(A.load_amps)                                       AS highest_amps,
    ROUND(MAX(A.anomaly_score / A.tracker_threshold), 1)   AS severity,
    MAX(CASE WHEN A.simulated_fault THEN 1 ELSE 0 END) = 1 AS simulated
  ONE ROW PER MATCH
  AFTER MATCH SKIP TO LAST B
  PATTERN (N A+ B)
  DEFINE
    N AS NOT N.is_anomaly,
    A AS A.is_anomaly,
    B AS NOT B.is_anomaly
);
```

**The SQL, in one line:** `PATTERN (N A+ B)` matches a normal reading, a run of flagged readings, then a normal one → `MEASURES` sums up the run → `CASE` names the kind.

| Column | How it's set | What it means for DuneGrid |
|---|---|---|
| `normal_amps` | The load just before the run | The baseline to compare the event against |
| `severity` | Peak score ÷ threshold | How far past normal it went. Under 4 is `minor`, so noise and small after-effects stay out of the way |
| `kind` | Under 1 A: `outage`. Below 70% or above 130% of `normal_amps`: `drop` or `surge` | Tells the crew what to expect before they arrive |

An incident is written when the alert **clears**, so it appears a few readings after the event ends.

**See the incidents.** In a new cell:

```sql no-parse
SELECT zone, started, ended, kind, severity, normal_amps, lowest_amps, highest_amps, simulated
FROM zone_incidents
WHERE severity >= 4;
```

<img src="./assets/lab5/incidents-query.png" alt="Incident results: a zone 1 outage, a zone 2 surge at the same time, then a smaller zone 1 drop" width="750">

**How to read it:** a **zone 1 outage** and a **zone 2 surge** at about the same time: when zone 1 went dark, its customers were moved onto zone 2. The smaller zone 1 **drop** right after is its load coming back.

**How DuneGrid uses it:** this table is a live incident feed. Route it to paging or ticketing, worst `severity` first.

## Watch it live on the dashboard

1. Open **another new terminal** (keep `lab5-stream` running), go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab5-dashboard
    ```

    It opens http://localhost:8060, DuneGrid's control-room view:

    <img src="./assets/lab5/dashboard-healthy.png" alt="The dashboard with the three feeder zones, their anomaly scores, the incidents list and the fault buttons">

    **How to read it:**

    - **White line:** each zone's load in amperes. **Red dots** are flagged readings.
    - **Bars under each chart:** score ÷ threshold. A bar above the dashed **limit** line is flagged.
    - **Incidents:** rows from `zone_incidents`, newest first. Durations are in **real time**: 1 minute here is 1 real hour.
    - **Dots at the top:** green means data is flowing through that step, amber means it is catching up.

    **How DuneGrid uses it:** one screen shows every zone, and what went wrong where.

> [!NOTE]
> **The first time, the dashboard can take a couple of minutes to catch up.** The fault buttons turn on when it's ready.

2. Click **Zone 3 outage**. The data generator sets zone 3's next 6 readings to 0 A (one real hour) and labels them `simulated_fault = TRUE`.

    <img src="./assets/lab5/dashboard-fault-detected.png" alt="The dashboard shows a flagged Zone 3 outage with the detection time">

    **How to read it:**

    - **Zone 3 drops to zero** and **Flink flagged Zone 3** shows the detection time, about 10 seconds: Flink scores a reading once the next one arrives.
    - **Only Zone 3 is tagged simulated.** Zone 1 may show its own real outage around now.
    - **Incidents:** an **In progress** row appears, then an **Outage** tagged **simulated** once the alert clears. It lasts longer than the 6 readings, because the alert clears a few readings after the load recovers.

    **How DuneGrid uses it:** the operator knows which zone is dark before the first customer calls.

> [!NOTE]
> **Your numbers depend on how long ago you deployed.** The shape is the same.

3. Back in the workspace, run this in a new cell. The incident shows up **about a minute** after the dashboard: the workspace shows results once Flink commits them.

    ```sql no-parse
    SELECT zone, started, ended, kind, severity
    FROM zone_incidents
    WHERE simulated;
    ```

    <img src="./assets/lab5/simulated-incident-query.png" alt="SQL Workspace shows the simulated zone 3 outage" width="750">

> [!TIP]
> **Flink found this fault on its own,** from the load and its timestamp alone: no rules, no thresholds, and it never sees the `simulated_fault` flag.

Try **Zone 2 overload** too: load ×2.2 for 6 readings. You'll get a **surge** incident on zone 2.

<details>
<summary>Find outages whose load moved to a neighbour</summary>

```sql no-parse
SELECT o.zone AS outage_zone, o.started AS outage_started, o.ended AS outage_ended,
       n.zone AS neighbour_zone, n.kind AS neighbour_kind,
       n.normal_amps AS neighbour_normal_amps, n.highest_amps AS neighbour_highest_amps
FROM zone_incidents o
JOIN zone_incidents n
  ON n.zone <> o.zone
 AND n.started <= o.ended
 AND n.ended >= o.started
WHERE o.kind = 'outage' AND n.severity >= 4;
```

Each row pairs an outage with a major incident on another zone at the same time: a sign its customers were moved there.

</details>

<details>
<summary>Compare alert counts at a looser sensitivity</summary>

Run each query in its own cell and wait for the counts to settle. The second scores the readings again with `q` 0.01, which flags more readings.

```sql no-parse
SELECT zone, COUNT(*) AS alerts
FROM zone_anomalies
WHERE is_anomaly
GROUP BY zone;
```

```sql no-parse
SELECT zone, COUNT(*) AS alerts
FROM AI_DETECT_ANOMALIES_ADVANCED_PTF(
  input        => TABLE zone_readings PARTITION BY zone,
  value_column => DESCRIPTOR(load_amps),
  on_time      => DESCRIPTOR(reading_time),
  config       => '{"contextLength": 512, "warmupLength": 1024, "trackerName": "evt", "trackerArgs": {"q": 0.01}, "aggregationWindowLength": 8, "snaiveAcfThreshold": 0.8, "statefulRanking": true, "flagTrim": true, "bufferSize": 1}'
)
WHERE is_anomaly
GROUP BY zone;
```

</details>

## Why this matters

**It scales with the grid:** add feeders, and `PARTITION BY zone` gives each one its own fault check, with no training and no extra code.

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
- **→ Next Lab**: [Lab 6](./Lab6-Walkthrough.md)
