# Lab 7: Realtime Sentiment Analysis with Confluent Intelligence

> [!IMPORTANT]
> **Early Access:** `AI_SENTIMENT` is in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Score every product review as it's posted, per aspect, and get an alert when customers turn on one. Then post tricky reviews yourself and compare `AI_SENTIMENT` alone with `AI_COMPLETE` + `AI_SENTIMENT`.

**NimbusCart** just launched four products of its own, the **Nimbus Buds**, **Watch**, **Speaker** and **Pad**, and reviews pour in from its web store, mobile app, marketplace and social media:

- Launch day is when ads run and orders ship. Every hour a problem goes unnoticed means more paid traffic to a faulty product, more orders that come back as returns (about **$120,000 a day**), and more public posts that set the star rating.
- Today, someone reads a sample of reviews once a day.
- NimbusCart wants to catch a problem within the hour, and know which product and which part of it customers are unhappy about.

Built on **Confluent Cloud for Apache Flink** with [`AI_SENTIMENT`](https://docs.confluent.io/cloud/current/ai/builtin-functions/sentiment.html), a sentiment model Confluent hosts for you. Reviews arrive one every 10 seconds from Flink's built-in [Faker connector](https://docs.confluent.io/cloud/current/flink/how-to-guides/custom-sample-data.html).

<img src="./assets/lab7/lab7-architecture.png" alt="Lab 7 architecture: from product_reviews, one Flink statement scores every review with AI_SENTIMENT into review_sentiment and raises aspect_alerts; another scores the reviews you post with AI_COMPLETE and AI_SENTIMENT into review_sentiment_llm" />

### What you'll build

In ~30 minutes you'll:

1. **Explore** the live review stream.
2. **Score every review per aspect** with one `AI_SENTIMENT` call.
3. **Alert** on any product and aspect customers turn on, checked every minute.
4. **Post your own reviews** from a live dashboard and see them scored.
5. **Understand tricky reviews with AI_COMPLETE**: an LLM finds the aspects, `AI_SENTIMENT` scores them.

<img src="./assets/lab7/dashboard-live.png" alt="Lab 7 live dashboard: red alert widgets for Nimbus Watch battery and Nimbus Pad price, and a sentiment pie per product" />

No training and no keyword lists: the AI is a function call in Flink SQL.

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
    | `Email` and `Password` (first run only, email-and-password accounts) | Your Confluent Cloud login, if you're not logged in |
    | `Ready to deploy? (y/n)` | `y` |

> [!NOTE]
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**. Reviews start streaming as soon as it finishes: there's nothing else to run.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab7-demo
```

It creates the three tables from this guide, waits until they're running, then starts the dashboard. Skip to [step 2 of the dashboard](#watch-it-live-on-the-dashboard).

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

"3.8 stars" doesn't tell NimbusCart what to fix. `AI_SENTIMENT` scores each review per aspect you name. Run this in a new cell:

```sql no-parse
SELECT r.product, s.aspect, s.label, s.score, r.review
FROM product_reviews AS r
CROSS JOIN UNNEST(
  AI_SENTIMENT(r.review, ARRAY['battery', 'sound', 'price', 'delivery']).sentiment
) AS s (aspect, label, score)
WHERE s.label <> 'UNKNOWN';
```

`AI_SENTIMENT` scores each aspect, `CROSS JOIN UNNEST` makes one row per aspect, and `UNKNOWN` (not mentioned) is dropped.

<img src="./assets/lab7/sentiment-query.png" alt="One row per review and aspect, each with a label and a confidence score: a Nimbus Watch battery review comes back Negative, the sound, delivery and price reviews Positive" width="750">

| Column | What it means for NimbusCart |
|---|---|
| `aspect` | The part of the product the review talks about. **You choose the list.** |
| `label` | `Positive`, `Negative` or `Neutral` for that aspect |
| `score` | How sure the model is, from 0 to 1 |

Nimbus Watch battery comes back `Negative` again and again: that's the launch problem, found without reading a review.

> [!WARNING]
> **`Function 'AI_SENTIMENT' does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

## Keep a live sentiment table

Every team needs these scores, always current. Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE review_sentiment (
  WATERMARK FOR posted_at AS posted_at - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
AS
SELECT r.review_id, r.product, r.platform, r.posted_at, r.simulated, r.review,
       s.aspect,
       LOWER(s.label) AS sentiment,
       s.score
FROM product_reviews AS r
CROSS JOIN UNNEST(
  AI_SENTIMENT(r.review, ARRAY['battery', 'sound', 'price', 'delivery']).sentiment
) AS s (aspect, label, score);
```

This keeps the query above running, so every new review is scored within a second. It also keeps `unknown` rows (aspects a review doesn't mention), so a review with no aspect still shows up. The watermark lets later steps group reviews by when they were posted.

You'll see *Successfully created materialized table*.

> [!NOTE]
> Flink scores the reviews already in `product_reviews` first, which takes about a minute. **Run each `CREATE` only once:** if it says the table already exists, it's already running, so go on.

## Alert when customers turn on an aspect

One angry review is noise; several in 10 minutes is a problem someone must look at now. Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE aspect_alerts
DISTRIBUTED INTO 1 BUCKETS
AS
SELECT window_start, window_end, product, aspect,
       COUNT(*)                                AS reviews,
       COUNT(*) FILTER (WHERE sentiment = 'negative') AS negative
FROM TABLE(HOP(TABLE review_sentiment, DESCRIPTOR(posted_at), INTERVAL '1' MINUTE, INTERVAL '10' MINUTES))
WHERE sentiment <> 'unknown'
GROUP BY window_start, window_end, product, aspect
HAVING COUNT(*) FILTER (WHERE sentiment = 'negative') >= 4
   AND COUNT(*) FILTER (WHERE sentiment = 'negative') * 2 >= COUNT(*);
```

Every minute, `HOP` looks at the last 10 minutes, counts the reviews and the negative ones per product and aspect, and keeps those that cross the rule.

| Setting | Value | What it means for NimbusCart |
|---|---|---|
| Window | last `10 MINUTES`, every `1 MINUTE` | Enough reviews to judge, and a fresh answer every minute |
| `negative >= 4` | 4 reviews | One or two unhappy customers don't page anyone |
| `negative * 2 >= reviews` | half or more | Many happy reviews outweigh a few complaints |

**See the alerts.** In a new cell (the first ones appear about a minute after the table starts):

```sql no-parse
SELECT window_end, product, aspect, negative, reviews
FROM aspect_alerts;
```

<img src="./assets/lab7/alerts-query.png" alt="An alert every minute for Nimbus Watch battery and Nimbus Pad price, the counts growing as the first 10 minutes of reviews fill in" width="750">

Two problems show up every minute. Customers are unhappy with the **Nimbus Watch battery** and the **Nimbus Pad price**. The Buds and Speaker have no alerts, because most of their reviews are positive.

NimbusCart acts on these the same hour. The Watch battery alert pauses the Watch ad campaign and holds the next shipment. The Pad price alert sends the pricing team to check the listing.

## Watch it live on the dashboard

1. Open a **new terminal**, go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab7-dashboard
    ```

    It opens http://localhost:8070 on the **Launch overview** tab:

    <img src="./assets/lab7/dashboard-live.png" alt="The dashboard with alerts for Nimbus Watch battery and Nimbus Pad price, a sentiment pie per product, the live reviews, and the post box">

    What you see:

    - **Alerts:** one red widget per product and aspect customers turned on in the last 10 minutes.
    - **Pies:** each product's positive, neutral and negative scores, and its biggest problem. Click a pie to see only its reviews.
    - **Live reviews:** each review with the aspect and sentiment Flink gave it.

> [!NOTE]
> **The first time, the dashboard can take a minute to catch up.**

2. Open the **Try it** tab. In **Try a sample**, click **Post** next to *The battery is dead by lunchtime.* It's scored in about a second, under **Result**.

## Understand tricky reviews with AI_COMPLETE

Customers don't write reviews like product teams. They often complain about something without naming it. For example, they say the order was left out in the rain, not that delivery was bad. See what `AI_SENTIMENT` does with that.

1. On the dashboard, open the **Try it** tab.
2. Under **Try a sample**, open **Tricky**.
3. Click **Post** next to *The order was left outside and it was raining.*

<img src="./assets/lab7/before-llm.png" alt="The order was left outside and it was raining: AI_SENTIMENT alone says no aspect named; the AI_COMPLETE column is locked until review_sentiment_llm is created" width="560">

`AI_SENTIMENT` alone falls short in two ways:

- **It only scores an aspect the review names.** The rain review is a delivery complaint but never says *delivery*, so it comes back as *no aspect*.
- **It blurs mixed opinions.** In *Love the sound, but the battery barely lasts two hours*, the battery comes back *positive*.

`AI_COMPLETE` sends each review to Claude Sonnet, a [managed model](https://docs.confluent.io/cloud/current/ai/managed-model.html) hosted by Confluent, which rewrites it as one `aspect: opinion` line per aspect, with `other - <topic>` for anything else and `overall` for the product as a whole.

Back in the Flink SQL workspace, run this in a new cell:

```sql
CREATE MATERIALIZED TABLE review_sentiment_llm
DISTRIBUTED INTO 1 BUCKETS
AS
SELECT x.review_id, x.product, x.platform, x.posted_at, x.review,
       TRIM(l.line) AS llm_line,
       REGEXP_EXTRACT(LOWER(TRIM(l.line)), '^([^:]+):', 1) AS aspect,
       LOWER(s.label) AS sentiment,
       s.score
FROM (
  SELECT r.review_id, r.product, r.platform, r.posted_at, r.review, c.`response` AS llm_lines
  FROM product_reviews AS r,
  LATERAL TABLE(AI_COMPLETE(`system.anthropic.claude-sonnet-4-6`, CONCAT(
    'Rewrite this product review as one line per aspect it talks about, using only these aspects: battery, sound, price, delivery, other, overall. ',
    'Opinions are about this product: praising a competitor or another brand means the customer is unhappy with this one. ',
    'Pick the closest aspect: chargers and charging are battery, shipping, couriers and packaging are delivery. Use other for a specific thing outside those four and name it, like other - customer service. ',
    'Use overall only for a verdict on the whole product, like everything is great or terrible, or if the review has no opinion at all. Skip anything the customer says they have no comment on. ',
    'Write each line as the aspect, a colon, happy, unhappy or neutral, a comma, then the customer''s words, for example: battery: unhappy, it dies by lunch. Output only those lines. Review: ', r.review))) AS c
  WHERE r.simulated
) AS x
CROSS JOIN UNNEST(SPLIT(x.llm_lines, CHR(10))) AS l (line)
CROSS JOIN UNNEST(
  AI_SENTIMENT(IF(TRIM(l.line) = '', 'overall: neutral', l.line), ARRAY['battery', 'sound', 'price', 'delivery', 'other', 'overall']).sentiment
) AS s (aspect, label, score)
WHERE s.label <> 'UNKNOWN'
  AND LOWER(TRIM(l.line)) LIKE CONCAT(s.aspect, '%')
```

> [!NOTE]
> `SPLIT` turns the LLM's answer into one row per line, and `AI_SENTIMENT` scores each one. `WHERE r.simulated` limits it to reviews you post, to keep the workshop cheap.

Now post the same review again:

<img src="./assets/lab7/compare-rain.png" alt="The order was left outside and it was raining: AI_SENTIMENT alone says no aspect; AI_COMPLETE plus AI_SENTIMENT finds delivery negative in about a second" width="560">

Then paste this into **Write your own** and click **Post review**:

```text
I received the order after 3 weeks and my friend got it in a day.
```

<img src="./assets/lab7/compare-3weeks.png" alt="I received the order after 3 weeks and my friend got it in a day: AI_SENTIMENT alone says no aspect; AI_COMPLETE plus AI_SENTIMENT finds delivery negative" width="560">

Here's how the two compare on the tricky reviews:

| Review | `AI_SENTIMENT` alone | `AI_COMPLETE` + `AI_SENTIMENT` |
|---|---|---|
| The order was left outside and it was raining. | no aspect | delivery: negative |
| I received the order after 3 weeks and my friend got it in a day. | no aspect | delivery: negative |
| Everything is terrible. | no aspect | overall: negative |
| Love the sound, but the battery barely lasts two hours. | battery: positive (wrong)<br>sound: positive | battery: negative<br>sound: positive |

Each method comes with trade-offs:

| | `AI_SENTIMENT` alone | `AI_COMPLETE` + `AI_SENTIMENT` |
|---|---|---|
| What it gets right | Reviews that name the aspect, one opinion each | Also reviews that only hint at the aspect, or mix praise and complaints |
| Speed | Under a second | 1–2 seconds |
| Cost | Built-in function | One LLM call per review |
| Same answer every time | Yes | Yes for clear reviews; borderline ones can vary |

NimbusCart uses `AI_SENTIMENT` alone for the live alerts, where speed and repeatable results matter, and `AI_COMPLETE` where reading between the lines matters.

## Why this matters

Every review is scored as it's posted, so NimbusCart catches a launch problem within the hour, while it can still pause ads and hold shipments, not at tomorrow's review meeting.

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
    | `Are you sure you want to proceed? (y/n)` | `y` |
    | `Also delete saved credentials in credentials.env? (y/N)` | `y` if you're done with all labs |

    Destroy also deletes the API key that deploy created.

## Navigation

- **← Back to Overview**: [Main README](./README.md)
- **← Previous Lab**: [Lab 6](./Lab6-Walkthrough.md)
