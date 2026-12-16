# Lab 7: Launch-Day Review Sentiment with AI_SENTIMENT

> [!IMPORTANT]
> **Early Access:** `AI_SENTIMENT` is in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Score every product review the second it's posted, per aspect, and get an alert the minute customers turn on one. Then post bad reviews yourself and watch the alert fire.

**NimbusCart** just launched four products of its own, the **Nimbus Buds**, **Watch**, **Speaker** and **Pad**, and reviews pour in from its web store, mobile app, marketplace and social media:

- **Cost:** a launch problem caught on day 5 instead of hour 1 means about 3,000 more units shipped and returned at $40 each: **about $120,000 per day of delay**, plus the star rating.
- **Today:** someone reads a sample of reviews once a day.
- **Goal:** know within minutes which product, and which part of it (battery, sound, price or delivery), customers are unhappy about.

You'll build a **live sentiment score for every review** and **an alert per product and aspect**. It's built on **Confluent Cloud for Apache Flink** with [`AI_SENTIMENT`](https://docs.confluent.io/cloud/current/ai/builtin-functions/sentiment.html), which runs **DeBERTa**, a sentiment model that Confluent hosts for you.

**The data** is NimbusCart's reviews, one a second, generated inside Flink by the built-in [Faker connector](https://docs.confluent.io/cloud/current/flink/how-to-guides/custom-sample-data.html).

<img src="./assets/lab7/lab7-architecture.png" alt="Lab 7 architecture: Flink Faker writes reviews into product_reviews; AI_SENTIMENT scores each one into review_sentiment; a one-minute window turns those into aspect_alerts; the live dashboard reads all three" />

### What you'll build

In ~30 minutes you'll:

1. **Explore** the live review stream.
2. **Score every review per aspect** with one `AI_SENTIMENT` call.
3. **Alert every minute** on any product and aspect customers turn on.
4. **Post your own reviews** from a live dashboard, good or bad, and trigger an alert.

<img src="./assets/lab7/dashboard-alert.png" alt="Lab 7 live dashboard: the four products with sentiment per aspect, the live alerts, sentiment by platform, the live review feed, and a box to post your own review" />

Everything runs **in real time**, and **no ML expertise is required**: no training, no keyword lists. The AI is one function call in Flink SQL.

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

3. Deploy Lab 7:

    ```bash
    uv run deploy lab7
    ```

    | Prompt | Answer |
    |---|---|
    | `Email` and `Password` (first run only, email-and-password accounts) | Your Confluent Cloud login. Deploy saves it to `credentials.env` so it can sign you back in. |
    | `Select cloud provider` | `1` (**aws**, us-east-1) or `2` (**azure**, eastus2) |
    | `Ready to deploy? (y/n)` | `y` |

> [!NOTE]
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**. Reviews start streaming as soon as it finishes: there's nothing else to run.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab7-demo
```

It creates both tables from this guide, waits until they're running, then starts the dashboard. Skip to [step 2 of the dashboard](#watch-it-live-on-the-dashboard).

</details>

## Connect to Flink and explore the data

1. Go to the [Flink UI](https://confluent.cloud/go/flink), select the **environment** deploy printed, and click **Continue**.

    <img src="./assets/lab4/select-flink-environment.png" alt="The Navigate to your Flink compute pools dialog with the environment selected" width="450">

2. On your compute pool card, click **SQL Workspace**.

    <img src="./assets/lab4/open-sql-workspace.png" alt="The compute pool card with its SQL Workspace button" width="400">

3. Set **Use database** to the cluster deploy printed (**Use catalog** is usually pre-filled).

    <img src="./assets/lab4/set-catalog-database.png" alt="The SQL workspace with Use catalog and Use database set" width="600">

4. See what customers are posting. Replace the cell's contents with this and click **Run**:

    ```sql no-parse
    SELECT posted_at, product, platform, review
    FROM product_reviews
    LIMIT 10;
    ```

    <img src="./assets/lab7/reviews-query.png" alt="Results with ten reviews of the four Nimbus products from the web store, mobile app, marketplace and social" width="750">

    | Column | What it is |
    |---|---|
    | `product` | Which launch product the review is about |
    | `platform` | Where it was posted: web store, mobile app, marketplace or social |
    | `review` | What the customer wrote: **what NimbusCart needs to understand, fast** |

> [!TIP]
> Run each new statement in a **new cell** (the **+** at a cell's top left). Click **Stop** on a `SELECT` when you're done with it.

## Score every review with AI_SENTIMENT

**For NimbusCart:** "3.8 stars" doesn't tell the product team what to fix. `AI_SENTIMENT` scores each review **per aspect** you name, so a review about a dead battery counts against the battery, not the whole product. Run this in a new cell:

```sql no-parse
SELECT r.product, s.aspect, s.label, s.score, r.review
FROM product_reviews AS r
CROSS JOIN UNNEST(
  AI_SENTIMENT(r.review, ARRAY['battery', 'sound', 'price', 'delivery']).sentiment
) AS s (aspect, label, score)
WHERE s.label <> 'UNKNOWN';
```

**The SQL, in one line:** `AI_SENTIMENT` scores the review once per aspect → `CROSS JOIN UNNEST` gives one row per aspect → `UNKNOWN` (the review doesn't mention it) is dropped.

<img src="./assets/lab7/sentiment-query.png" alt="One row per review and aspect, each with a label and a confidence score: a Nimbus Watch battery review comes back Negative, the sound, delivery and price reviews Positive" width="750">

| Column | What it means for NimbusCart |
|---|---|
| `aspect` | The part of the product the review talks about. **You choose the list**, in plain words: the product team's own vocabulary. |
| `label` | `Positive`, `Negative` or `Neutral` for that aspect |
| `score` | How sure the model is, from 0 to 1 |

**How to read it:** look at the **Nimbus Watch** rows: battery comes back `Negative` again and again. That's the launch problem, found without reading a single review.

> [!WARNING]
> **`Function 'AI_SENTIMENT' does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

## Keep a live sentiment table

**For NimbusCart:** the product, support and marketing teams all need the scores, always up to date. Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE review_sentiment
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT r.review_id, r.product, r.platform, r.posted_at, r.simulated, r.review,
       s.aspect,
       LOWER(s.label) AS sentiment,
       s.score
FROM product_reviews AS r
CROSS JOIN UNNEST(
  AI_SENTIMENT(r.review, ARRAY['battery', 'sound', 'price', 'delivery']).sentiment
) AS s (aspect, label, score)
WHERE s.label <> 'UNKNOWN';
```

**The SQL, in one line:** the query you just ran, kept running forever → every new review is scored within a second.

You'll see *Successfully created materialized table*.

> [!NOTE]
> Flink scores the reviews already in `product_reviews` first, which takes about a minute. **Run each `CREATE` only once:** if it says the table already exists, it's already running, so go on.

## Alert when customers turn on an aspect

**For NimbusCart:** one angry review is noise; several in a minute is a problem someone must look at **now**. Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE aspect_alerts
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT window_start, window_end, product, aspect,
       COUNT(*)                                AS reviews,
       COUNT(*) FILTER (WHERE sentiment = 'negative') AS negative
FROM TABLE(TUMBLE(TABLE review_sentiment, DESCRIPTOR($rowtime), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, product, aspect
HAVING COUNT(*) FILTER (WHERE sentiment = 'negative') >= 4
   AND COUNT(*) FILTER (WHERE sentiment = 'negative') * 2 >= COUNT(*);
```

**The SQL, in one line:** `TUMBLE` groups the scores into one-minute windows → per product and aspect, count the reviews and the negative ones → keep the windows that cross the alert rule.

| Setting | Value | What it means for NimbusCart |
|---|---|---|
| Window | `1 MINUTE` | The product team hears about a problem within a minute of it starting |
| `negative >= 4` | 4 reviews | A few unhappy customers in a minute don't page anyone |
| `negative * 2 >= reviews` | half or more | A popular product with many happy reviews doesn't alert on a few complaints |

**See the alerts.** In a new cell (the first ones appear about a minute after the table starts):

```sql no-parse
SELECT window_end, product, aspect, negative, reviews
FROM aspect_alerts;
```

<img src="./assets/lab7/alerts-query.png" alt="Alerts almost every minute for Nimbus Watch battery and Nimbus Pad price" width="750">

**How to read it:** an alert almost every minute for **Nimbus Watch battery** and **Nimbus Pad price**, and none for the Buds or Speaker.

**How NimbusCart uses it:** the Watch battery alert goes to the hardware team on launch day, and the Pad price alert to pricing, hours before anyone would have read the reviews.

## Watch it live on the dashboard

1. Open a **new terminal**, go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab7-dashboard
    ```

    It opens http://localhost:8070, NimbusCart's launch view:

    <img src="./assets/lab7/dashboard-live.png" alt="The dashboard with the four products and their sentiment per aspect, the live alerts, sentiment by platform, the live reviews, and the post box">

    **How to read it:**

    - **Products:** one card each, with the share of positive (green) and negative (red) reviews per aspect. A red badge means an alert is live.
    - **Alerts:** each minute an aspect crossed the alert rule.
    - **By platform:** where the unhappy customers post.
    - **Live reviews:** each review with the aspect and sentiment Flink gave it.

> [!NOTE]
> **The first time, the dashboard can take a minute to catch up.** The **Post** buttons turn on when it's ready.

2. Pick **Nimbus Speaker**, click a **bad sound** sample, then **Post review**. It's scored in about a second, labelled `simulated`.
3. Now click **Post 5 sound complaints**. Within a minute, **Nimbus Speaker** gets a red **sound** badge and a new alert, while one bad review alone didn't.

    <img src="./assets/lab7/dashboard-alert.png" alt="Nimbus Speaker with a red sound badge and the new alert, after posting 5 sound complaints">

    **How NimbusCart uses it:** a sudden wave of complaints about one thing, on one product, reaches the right team within a minute.

4. Write your own review, good or bad, about any aspect.

> [!TIP]
> **Write about one aspect at a time.** A review mixing praise and complaints ("great sound, but the battery dies") can confuse the model about which is which.

## Tune it for NimbusCart

**A stricter rule means fewer, surer alerts.** Run this to see which alerts survive **8** negative reviews instead of 4:

```sql no-parse
SELECT window_end, product, aspect, negative, reviews
FROM aspect_alerts
WHERE negative >= 8;
```

**How to read it:** only the worst minutes of Watch battery and Pad price are left, and your 5 Speaker complaints are gone. NimbusCart keeps 4 in launch week, when catching a problem early matters most, and raises it once sales settle.

## Why this matters

**Customer feedback becomes a live signal:** every review is scored the second it's posted, and the right team hears about a problem within a minute, not at tomorrow's review meeting.

## Clean up

> [!CAUTION]
> **The cloud resources keep billing until you destroy them.** Run this when you're done, even if you plan to come back later; deploy recreates everything in about 10 minutes.

1. Stop `lab7-dashboard` (or `lab7-demo`) with **Ctrl+C**.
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
- **← Previous Lab**: [Lab 6](./Lab6-Walkthrough.md)
