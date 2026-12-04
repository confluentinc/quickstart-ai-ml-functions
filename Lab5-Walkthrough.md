# Lab 5: Grid Feeder Fault Detection with IBM Granite TSPulse

Use Flink SQL to find outages in [smart-meter data from Laayoune, Morocco](https://archive.ics.uci.edu/dataset/1158). Score each feeder with IBM Granite TSPulse, group alerts into incidents, then simulate an outage on a live dashboard.

![Lab 5 pipeline from feeder readings through anomaly scores and incidents to the dashboard](./assets/lab5/lab5-architecture.png)

> [!IMPORTANT]
> **Early Access is required in the Confluent Cloud organization you deploy to.** [Request Flink AI Early Access](https://events.confluent.io/early-access-flink-features) for `AI_DETECT_ANOMALIES_ADVANCED_PTF` before deploying.

## Deploy

**Already deployed Lab 5 or All labs?** Go to [Getting Started](#getting-started).

Follow the [repo setup](./README.md#prerequisites) and use uv 0.13 or newer. If you use SSO, run `confluent login` first. Then run this from the repo folder.

```bash
uv run deploy lab5
```

Wait for **All deployments completed successfully**. Deployment loads historical readings so you can see results before starting the live stream.

## Getting Started

1. Open [Flink](https://confluent.cloud/go/flink). Select the **environment** from your deployment and click **Continue** if prompted.

   <img src="./assets/lab5/select-flink-environment.png" alt="Flink environment selector with the deployment environment selected" width="500">

2. Click **SQL Workspace** on the compute pool named `confluent-ai-ml_standard_compute_pool_…`. If you land on **New workspace**, click **Create new workspace**.

   <img src="./assets/lab5/open-sql-workspace.png" alt="SQL Workspace button on the Flink compute pool card" width="540">

3. Check **Use catalog** (your environment). Under **Use database**, select the Kafka cluster from your deployment.

   <img src="./assets/lab5/set-catalog-database.png" alt="The Use database menu lists the Kafka cluster for the selected catalog" width="850">

## 1. Preview feeder readings

Replace the sample SQL with this query and click **Run**.

```sql no-parse
SELECT zone, reading_time, load_amps
FROM zone_readings
LIMIT 9;
```

Look for `zone1`, `zone2`, and `zone3`. Click **Stop** once you see rows. Use **+** to add a cell for each new SQL block. If `zone_readings` is missing, check **Use catalog** and **Use database**.

![Results with all three zones, their reading times, and loads in amperes](./assets/lab5/readings-query.png)

## 2. Detect anomalies with TSPulse

`PARTITION BY zone` lets TSPulse score each feeder against its own recent readings. Flink flags a reading when its score crosses the learned threshold.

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

Wait for **Successfully created materialized table**. Flink keeps filling `zone_anomalies` in the background. If the table already exists, continue to the preview.

> [!TIP]
> **Function does not exist or you do not have permission?** Check that the workspace uses the organization with [Flink AI Early Access](https://events.confluent.io/early-access-flink-features).

Run this in a new cell. The seeded history can take a few minutes to score. Look for `zone1` at **0 A**, then stop the preview.

```sql no-parse
SELECT zone, reading_time, load_amps, anomaly_score, tracker_threshold, simulated_fault
FROM zone_anomalies
WHERE is_anomaly;
```

![Flink flags zone 1 at zero amps with a score above its threshold](./assets/lab5/alerts-query.png)

## 3. Group alerts into incidents

`MATCH_RECOGNIZE` groups consecutive flagged readings into one incident when the alert clears. Severity is the peak score divided by its threshold. When a run crosses both load limits, the first flagged reading sets its direction.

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

Once `zone_incidents` exists, run the preview below. Look for a **zone 1 outage** and a **zone 2 surge** at about the same time. Stop the preview once you see them.

```sql no-parse
SELECT zone, started, ended, kind, severity, normal_amps, lowest_amps, highest_amps, simulated
FROM zone_incidents
WHERE severity >= 4;
```

![Incident results showing the historical zone 1 outage and zone 2 surge](./assets/lab5/incidents-query.png)

## 4. Simulate an outage on the dashboard

1. In a terminal at the repo root, start the live stream. If it’s already running, use that terminal.

   ```bash
   uv run lab5-stream
   ```

   Leave it running. One reading per zone every 10 seconds represents 10 minutes of meter data.

2. Open a second terminal at the repo root and run the dashboard. It opens at [localhost:8060](http://localhost:8060).

   ```bash
   uv run lab5-dashboard
   ```

   Wait for **Pick a fault above**. If the buttons are dimmed, follow the message below them.

   ![Live dashboard with feeder charts, incidents, and the Zone 3 outage button ready](./assets/lab5/dashboard-healthy.png)

3. Click **Zone 3 outage**. Watch the load drop to zero and look for **Flink flagged Zone 3**. Give the alert a few minutes to clear, then look for an **Outage** tagged **simulated** in **Incidents**.

   ![The dashboard shows a flagged Zone 3 outage with the detection time](./assets/lab5/dashboard-fault-detected.png)

4. Return to **SQL Workspace** and run this in a new cell. Look for the `zone3` outage, then stop the preview. The result can take another minute to show up in the SQL workspace results after it appears on the dashboard.

```sql no-parse
SELECT zone, started, ended, kind, severity
FROM zone_incidents
WHERE simulated;
```

![SQL Workspace shows the simulated zone 3 outage](./assets/lab5/simulated-incident-query.png)

## Try more

On the dashboard, try **Zone 2 overload** to see how TSPulse flags a surge.

<details>
<summary>Find incidents that overlap across feeders</summary>

Run this to find the zone 2 surge during the zone 1 outage, then stop the preview. An overlap can point to load moving to a neighboring feeder.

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

</details>

<details>
<summary>Compare a fixed rule with TSPulse</summary>

A load below 1 A finds the outage. Compare the rows with the TSPulse alerts to see which changes the fixed rule misses. Stop the preview when you’re done.

```sql no-parse
SELECT zone, reading_time, load_amps
FROM zone_readings
WHERE load_amps < 1;
```

</details>

<details>
<summary>Compare alert counts at two sensitivities</summary>

Run each query in its own cell. The first reads your existing scores. The second scores the readings in a separate preview with a higher `q`, which generally flags more readings. Wait for the counts to settle before comparing, then stop both previews.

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

<details>
<summary>Start the pipeline from the terminal</summary>

On a fresh deployment, `uv run lab5-demo` creates both materialized tables and starts the live stream. Leave it running and open the dashboard in a second terminal.

</details>

## Clean up

Stop the stream and dashboard with **Ctrl+C**. When you’re done with **all deployed labs**, use the [repo cleanup instructions](./README.md#cleanup) to remove the cloud resources.

[Back to the overview](./README.md) · [Previous lab](./Lab4-Walkthrough.md)
