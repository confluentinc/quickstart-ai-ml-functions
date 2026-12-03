# Lab 5: Grid Feeder Fault Detection with IBM Granite TSPulse

> [!IMPORTANT]
> **Early Access:** `AI_DETECT_ANOMALIES_ADVANCED_PTF` and IBM Granite TSPulse are in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Watch every feeder of a city's grid for faults with one SQL statement, turn the alerts into incidents an operator can act on, and break a feeder on purpose to see how fast it's caught. No model training, no thresholds to set by hand.

**DuneGrid Distribution** runs the feeders that supply a city's neighbourhoods, and every minute an outage goes unnoticed costs money:

- **Cost:** a feeder outage that nobody notices for an hour leaves around **3,000 homes** in the dark and costs about **$40,000** in penalties, overtime and lost sales.
- **Today:** faults are found when customers call. Fixed alarm limits fire every evening peak, so operators have learned to ignore them.
- **Goal:** an alert on the first bad reading of any feeder, judged against that feeder's own normal, with a short list of incidents that are worth sending a crew to.

You'll build that on **Confluent Cloud for Apache Flink** with `AI_DETECT_ANOMALIES_ADVANCED_PTF`, which scores every reading of every feeder with **IBM Granite TSPulse**, a pretrained model Confluent hosts for you.

**The data** is real: load current (in amperes) of three feeder zones in Laayoune, Morocco, every 10 minutes ([UCI smart-meter dataset](https://archive.ics.uci.edu/dataset/1158)), sped up **60×**: one reading every 10 seconds stands for 10 minutes, so a day passes in 24 minutes. It holds real outages, and the moments when one zone's customers are switched onto a neighbouring zone.

<img src="./assets/lab5/lab5-architecture.png" alt="Lab 5 architecture: a Python producer streams three feeder zones into zone_readings; Flink runs AI_DETECT_ANOMALIES_ADVANCED_PTF into zone_anomalies and MATCH_RECOGNIZE into zone_incidents, which the live dashboard reads" />

### What you'll build

In ~40 minutes you'll:

1. **Stream** three feeder zones into Confluent Cloud, one reading per zone every 10 seconds.
2. **Score every reading of every zone** with one `AI_DETECT_ANOMALIES_ADVANCED_PTF` statement.
3. **Turn alerts into incidents** with a kind and a severity, and keep only the ones worth a crew.
4. **Investigate** what happened in the history: a real outage, and its customers moving onto the next zone.
5. **Tune** how sensitive the check is, and see what that does to the number of alerts.
6. **Watch real events arrive live**, then **break a feeder on purpose** from a dashboard and see how fast Flink catches it.

<img src="./assets/lab5/dashboard-fault-detected.png" alt="Lab 5 live dashboard: three feeder zones with their load and anomaly score, a simulated zone 3 outage that Flink flagged, and the incidents list" />

Everything runs **in real time**, and **no ML expertise is required**: no training, no feature engineering, no model hosting. The AI is one function call in Flink SQL.

## The AI model: IBM Granite TSPulse on Confluent

Confluent hosts pretrained **[time-series foundation models](https://docs.confluent.io/cloud/current/ai/builtin-functions/overview.html)**. They already know what patterns like daily cycles look like, so they work on your data with zero training.

`AI_DETECT_ANOMALIES_ADVANCED_PTF` uses **IBM Granite TSPulse** in two steps:

| Step | What it does | Why it matters for DuneGrid |
|---|---|---|
| **Score** | TSPulse looks at the *shape* of each zone's recent load and gives every reading an `anomaly_score`: how unlike that zone's normal behaviour it is | An evening peak scores low because it happens every day. A drop at the wrong time scores high. |
| **Threshold** | A tracker learns how high scores normally go and sets `tracker_threshold` itself, using extreme value theory | Nobody has to pick an alarm limit per feeder, and the limit adjusts as the feeder changes |

A reading is an anomaly (`is_anomaly`) when its score crosses the threshold.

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
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**. It also loads the last 11 days of feeder history (4.6 hours of readings), so TSPulse has each zone's normal to compare against straight away.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab5-demo
```

It creates the anomaly and incident tables from this guide, waits until they're running, then starts the data generator. Keep it running, and skip to the [dashboard](#6-watch-it-live-on-the-dashboard).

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

    <img src="./assets/lab5/select-flink-environment.png" alt="The Navigate to your Flink compute pools dialog with the environment selected" width="450">

2. On your compute pool card, click **SQL Workspace**.

    <img src="./assets/lab5/open-sql-workspace.png" alt="The compute pool card with its SQL Workspace button" width="400">

3. Set **Use database** to the cluster deploy printed (**Use catalog** is usually pre-filled).

    <img src="./assets/lab5/set-catalog-database.png" alt="The SQL workspace with Use catalog and Use database set" width="600">

4. See what the meters send. Replace the cell's contents with this and click **Run**:

    ```sql no-parse
    SELECT zone, reading_time, load_amps
    FROM zone_readings;
    ```

    | Column | What it is |
    |---|---|
    | `zone` | The feeder zone: `zone1`, `zone2` or `zone3` |
    | `load_amps` | The zone's load current in amperes. More current, more demand. |
    | `simulated_fault` | `TRUE` only for readings you change from the dashboard later |

    Three rows every 10 seconds, one per zone. Each zone has its own daily rhythm, which you'll see on the dashboard later: lowest around 2 am, a late-morning peak, an afternoon dip and an evening peak, every 24 minutes here. Zone 2 is the biggest, peaking around 200 A.

    <img src="./assets/lab5/readings-query.png" alt="Flink results: zone_readings with one row per zone every 10 seconds" width="750">


5. **Try a fixed rule first.** This is how most alarms work today: flag a feeder whose load is near zero.

    ```sql no-parse
    SELECT zone, reading_time, load_amps
    FROM zone_readings
    WHERE load_amps < 1;
    ```

    It finds the history's **real outage**: zone 1 at zero for over an hour. But a rule like this misses everything else that goes wrong on a grid: a zone suddenly carrying a neighbour's customers, a feeder at half its usual load, a fault that draws too much current. Each needs its own rule and its own limit, per zone, per time of day. That's what TSPulse replaces.

> [!TIP]
> Run each new statement in a **new cell** (the **+** at a cell's top left). Click **Stop** on a `SELECT` when you're done with it.

## 1. Score every feeder

**For DuneGrid:** one statement checks every reading of every feeder, each against its own normal. Operators can:

- **Act on the first bad reading**, not the first phone call.
- **Cover the whole fleet at once**: a small zone isn't drowned out by a big one.
- **Trust the alerts**, because the daily peaks that set off fixed limits don't fire them.

Run this in a new cell:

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

**The SQL, in one line:** a *table function*: you hand it the whole `zone_readings` table, `PARTITION BY zone`, and it keeps a separate model and threshold for each zone → every reading comes back with an `anomaly_score`, the zone's `tracker_threshold`, and `is_anomaly` when the score crosses it.

| Setting | Value | What it means for DuneGrid |
|---|---|---|
| `PARTITION BY zone` | | One independent check per zone, in one statement. Add zones to the stream and they're covered too. |
| `contextLength` | 512 | Each reading is judged against the zone's last 512 readings (3.5 real days). Allowed: 512 to 1,024. |
| `warmupLength` | 1,024 | Learns what a normal score looks like (7 real days) before it flags anything. At least twice `contextLength`, at most 2,048. |
| `trackerName` / `trackerArgs` | `evt`, `q` 0.0001 | Sets the threshold with extreme value theory: flags only scores expected about once in 10,000 readings, so normal swings don't page anyone |
| `aggregationWindowLength` | 8 | Smooths the score over 8 readings, so a single noisy reading doesn't raise an alert. A multiple of 8, up to 64. |
| `bufferSize` | 1 | Scores each reading as soon as it arrives, instead of in batches |

You'll see *Successfully created materialized table*. Flink works through the history first (**a few minutes**), then keeps up with the live stream.

> [!NOTE]
> **Run each `CREATE` only once.** Running it again restarts the check, which then works through the whole history again.

> [!WARNING]
> **`Function 'AI_DETECT_ANOMALIES_ADVANCED_PTF(...)' does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

**List the alerts** in a new cell:

```sql no-parse
SELECT zone, reading_time, load_amps, anomaly_score, tracker_threshold, simulated_fault
FROM zone_anomalies
WHERE is_anomaly;
```

<img src="./assets/lab5/alerts-query.png" alt="Flink results: zone 1 readings flagged during the history's real outage, with load at 0 A and anomaly scores far above the threshold of about 340" width="750">


**How to read it:** each row is a reading Flink flagged: the zone, its load, and how far the `anomaly_score` is above the `tracker_threshold`. The first rows are the **real outage** in the history, about 3 real days before you deployed. Because the score is smoothed over 8 readings, one event flags a short run of readings: the first flag comes with the first bad reading, and the run ends a little after the zone recovers.

> [!TIP]
> **Flink found the outage on its own,** from the load and its timestamp alone: no rules, no limits to set per zone.

## 2. Turn alerts into incidents

An operator doesn't want 37 flagged readings: they want **one incident**: which zone, when it started and ended, what kind of problem, and how bad. `MATCH_RECOGNIZE` finds that pattern in the stream: a normal reading, a run of flagged ones, then normal again.

```sql
CREATE OR ALTER MATERIALIZED TABLE zone_incidents
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT zone, started, ended, flagged_readings,
       normal_amps, lowest_amps, highest_amps, severity,
       CASE
         WHEN severity < 4                     THEN 'minor'
         WHEN lowest_amps < 1                  THEN 'outage'
         WHEN lowest_amps < 0.7 * normal_amps  THEN 'drop'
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

**The SQL, in one line:** for each zone, `PATTERN (N A+ B)` matches a normal reading `N`, one or more flagged readings `A`, and the normal reading `B` that ends them → `MEASURES` sums the run up in one row → `CASE` names the kind of incident.

**Why ``ORDER BY `$rowtime` ``?** `$rowtime` is the time Flink wrote each score to `zone_anomalies`. The table function scores the three zones in parallel, so their rows arrive slightly out of `reading_time` order. `$rowtime` is always in order, so `MATCH_RECOGNIZE` never skips a reading as "late", and each zone's readings stay in the order they were taken.

| Column | What it means for DuneGrid |
|---|---|
| `normal_amps` | The load just before the incident: what the zone was carrying when it was healthy |
| `started` / `ended` | First and last flagged reading |
| `severity` | The peak score divided by the threshold. 1 means just over the line; real outages reach 15 or more. |
| `kind` | `outage` (load near zero), `drop` (under 70% of normal), `surge` (over 130% of normal), `unusual shape` (the load is in range but behaves oddly), or `minor` for anything with a severity under 4 |
| `simulated` | `TRUE` if any reading in it came from the dashboard's fault buttons |

An incident is written **when it ends**, so the history's incidents show up within a few minutes, and a live one shortly after the zone recovers.

**Keep the incidents that matter:**

```sql no-parse
SELECT zone, started, ended, kind, severity, normal_amps, lowest_amps, highest_amps, simulated
FROM zone_incidents
WHERE severity >= 4;
```

<img src="./assets/lab5/incidents-query.png" alt="Flink results: incidents with severity 4 or more, starting with zone 2's surge, zone 1's outage and zone 1's drop from the history" width="750">


**How to read it:** the history's zone 1 **outage**, a zone 2 **surge** at the same time, and a zone 1 **drop** soon after zone 1 came back. Drop the `WHERE` to see the `minor` incidents too: short, low-severity flags. Some come about one real day (24 minutes) after a big event, when the model's memory of yesterday still includes it.

**How DuneGrid uses it:** this table is the call-out list. Route `severity >= 4` to the on-call crew and send the minor ones to a daily review.

## 3. Investigate: which incidents happened together?

Zone 2 had a `surge` while zone 1 was dark, and zone 2 never lost power. **Find every incident that overlapped an outage on another zone:**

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

**The SQL, in one line:** join the incidents table to itself → keep pairs on different zones whose times overlap, where one of them is an outage.

**How to read it:** one row: zone 1's outage, with zone 2 surging from about 150 A to over 260 A at the same time. When zone 1 went dark, DuneGrid's operators switched its customers onto zone 2. TSPulse flagged both: the outage, and a zone carrying far more than it should for that time of day. A fixed "load near zero" rule would only ever have seen the first.

**How DuneGrid uses it:** incidents that happen together point at one cause. The crew goes to zone 1, and the control room keeps an eye on zone 2, which is running hot until zone 1 is back. Keep this query running: about 50 minutes after you deployed, the same thing happens live (see step 5).

## 4. Tune how sensitive it is

The tracker's `q` sets how rare a score has to be before it's flagged. **Count the alerts per zone** with the setting you deployed:

```sql no-parse
SELECT zone, COUNT(*) AS alerts
FROM zone_anomalies
WHERE is_anomaly
GROUP BY zone;
```

Now run the same check over the same readings with `q` **100 times higher** (0.01). This doesn't change your table: it runs a second copy of the model on the fly.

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

It works through the history in **a few minutes**; watch the counts climb, then compare.

**How to read it:** with `q` at 0.01, each zone gets **three to five times as many alerts**. The extra alerts aren't outages: they're ordinary bumps in the load that are now rare enough to count. Click **Stop** on this statement when you're done.

| `q` | Alerts per zone (14.5 hours of readings, in our test) |
|---|---|
| 0.0001 (deployed) | 63 to 105 |
| 0.001 | 106 to 142 |
| 0.01 | 344 to 385 |

**How DuneGrid uses it:** `q` is the trade-off between catching every fault and crying wolf. Start strict, and loosen it only for feeders where a missed fault costs more than a wasted call-out.

## 5. Watch real events arrive live

The data replays three more real events while you work, at the same point for everyone:

| When (after you deployed) | What happens | What you'll see |
|---|---|---|
| About **28 minutes** | Zone 1 goes dark again | A zone 1 `outage` incident |
| About **50 minutes** | Zone 2 goes dark, and its customers are moved onto zone 3 | A zone 2 `outage`, a zone 3 `surge` at the same time, and a new row in the step 3 query |
| About **1 hour 45 minutes** | Zone 2's load falls to about 60% of its normal | A zone 2 `drop` |

Run the incidents query again after each one, or watch them on the dashboard.

## 6. Watch it live on the dashboard

1. Open **another new terminal** (keep `lab5-stream` running), go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab5-dashboard
    ```

    It opens http://localhost:8060, DuneGrid's control-room view:

    <img src="./assets/lab5/dashboard-healthy.png" alt="The dashboard with healthy feeders: the three zones with their load and anomaly score, all showing Normal, and the incidents found in the history">

    **How to read it:**

    - **Zone cards:** each zone's load over the last real day, and below it the anomaly score as a share of its threshold. Bars above the dashed **limit** line are flagged.
    - **Incidents:** the `zone_incidents` table, newest first. Tick **Show minor** to see the minor ones too.
    - **Dots at the top:** green means data is flowing through that step, amber means it is catching up.

    **How DuneGrid uses it:** one screen shows the health of every feeder and the incidents to act on.

> [!NOTE]
> **The first time, the dashboard can take a few minutes to catch up.** The fault buttons turn on when the anomaly check is live.

2. Click **Zone 3 outage**. The data generator drops zone 3's load to zero for the next 6 readings (one real hour), then eases it back. It labels every changed reading `simulated_fault = TRUE` so you can tell a test fault from a real one.

    <img src="./assets/lab5/dashboard-fault-detected.png" alt="The dashboard after a zone 3 outage: the zone 3 card shows Alert, red bars above the limit line, and Flink flagged it about 10 seconds after the reading">

    **How to read it:**

    - **Zone 3's line drops to zero:** the outage. The other zones carry on as normal.
    - **Red dots and red bars:** Flink flagged the readings, only in zone 3.
    - **Simulate a fault panel:** how fast Flink caught it, about 10 seconds: Flink scores a reading once the next one arrives.
    - **Incidents:** an *In progress* row while zone 3 is flagged. Once zone 3 recovers, `zone_incidents` writes it as an `outage` marked *simulated*.

    **How DuneGrid uses it:** a crew is sent to the right feeder within one reading of the first bad one, not after the first complaint.

3. Back in the workspace, run the incidents query again. The simulated outage shows up in **about a minute**: the workspace shows results once Flink commits them, while the dashboard shows them straight away.

Try **Zone 2 overload** too: zone 2's load jumps by 60% for an hour, like a fault drawing current it shouldn't. It becomes a `surge` incident once zone 2 settles.

## Why this matters

- **One statement watches the whole fleet:** `PARTITION BY zone` gives every feeder its own model and threshold. Ten feeders or ten thousand, the SQL is the same.
- **No limits to maintain:** TSPulse learns each feeder's normal shape and the tracker sets its own threshold, so the evening peak doesn't page anyone and a real fault does.
- **Alerts become decisions:** `MATCH_RECOGNIZE` turns flagged readings into incidents with a kind and a severity, ready for paging, ticketing or a crew schedule.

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
