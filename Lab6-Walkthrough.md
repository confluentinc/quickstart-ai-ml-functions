# Lab 6: Support Chat PII Redaction with AI_DETECT_PII

> [!IMPORTANT]
> **Early Access:** `AI_DETECT_PII` is in Early Access. [Request access](https://events.confluent.io/early-access-flink-features) for your organization before the workshop.

Find and redact personal data in every live chat message with one SQL function, then type your own card number into the chat and watch Flink hide it.

**NimbusCart** is an online retailer whose support agents handle about **40,000 chats a day**, and customers paste in whatever they're asked for:

- **Cost:** every card number, SSN or address that reaches analytics, logs or an AI assistant is an exposed record, and each one costs about **$150** in breach handling and fines.
- **Today:** a nightly job scrubs the transcripts, hours after every downstream team and tool has already read them.
- **Goal:** redact every message within seconds, before anyone else sees it, and know what kinds of PII customers share.

You'll build a **redacted copy of the chat stream** that other teams can safely use. It's built on **Confluent Cloud for Apache Flink** with [`AI_DETECT_PII`](https://docs.confluent.io/cloud/current/ai/builtin-functions/pii-detection.html), which runs **Piiranha**, a PII detection model that Confluent hosts for you.

**The data** is NimbusCart's support chat, one message a second, generated inside Flink by the built-in [Faker connector](https://docs.confluent.io/cloud/current/flink/how-to-guides/custom-sample-data.html). About 3 in 10 messages contain PII.

<img src="./assets/lab6/lab6-architecture.png" alt="Lab 6 architecture: Flink Faker writes chat messages into chat_messages; AI_DETECT_PII redacts each one into chat_messages_redacted, which the live dashboard reads" />

### What you'll build

In ~30 minutes you'll:

1. **Explore** NimbusCart's live chat stream.
2. **Find the PII** in every message with `AI_DETECT_PII`: what it is, where it is, and how sure the model is.
3. **Redact every message** into a table that analytics and AI can use safely.
4. **Send your own message** from a live dashboard and see what Flink hides, and how fast.
5. **Choose how to hide PII** for each team (mask, hash or remove), and see what a confidence threshold costs you.

<img src="./assets/lab6/dashboard-sent.png" alt="Lab 6 live dashboard: messages per minute with the share that contained PII, the PII types found, the live chat with each message beside its redacted copy, and a box to send your own message" />

Everything runs **in real time**, and **no ML expertise is required**: no regular expressions, no training. The AI is one function call in Flink SQL.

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

3. Deploy Lab 6:

    ```bash
    uv run deploy lab6
    ```

    | Prompt | Answer |
    |---|---|
    | `Email` and `Password` (first run only, email-and-password accounts) | Your Confluent Cloud login. Deploy saves it to `credentials.env` so it can sign you back in. |
    | `Select cloud provider` | `1` (**aws**, us-east-1) or `2` (**azure**, eastus2) |
    | `Ready to deploy? (y/n)` | `y` |

> [!NOTE]
> Deploy takes 5–10 minutes. Wait for **✓ All deployments completed successfully**. NimbusCart's chat starts streaming as soon as it finishes: there's nothing else to run.

<details>
<summary>Demo shortcut: run the whole pipeline with one command</summary>

Running a demo and want to skip the SQL? After deploy finishes, run:

```bash
uv run lab6-demo
```

It creates the redacted table from this guide, waits until it's running, then starts the dashboard. Skip to [step 2 of the dashboard](#watch-it-live-on-the-dashboard).

</details>

## Connect to Flink and explore the data

1. Go to the [Flink UI](https://confluent.cloud/go/flink), select the **environment** deploy printed, and click **Continue**.

    <img src="./assets/lab4/select-flink-environment.png" alt="The Navigate to your Flink compute pools dialog with the environment selected" width="450">

2. On your compute pool card, click **SQL Workspace**.

    <img src="./assets/lab4/open-sql-workspace.png" alt="The compute pool card with its SQL Workspace button" width="400">

3. Set **Use database** to the cluster deploy printed (**Use catalog** is usually pre-filled).

    <img src="./assets/lab4/set-catalog-database.png" alt="The SQL workspace with Use catalog and Use database set" width="600">

4. See what customers are typing. Replace the cell's contents with this and click **Run**:

    ```sql no-parse
    SELECT sent_at, chat_id, message
    FROM chat_messages
    LIMIT 10;
    ```

    <img src="./assets/lab6/messages-query.png" alt="Results with ten chat messages: orders, returns, refunds and stock questions" width="750">

    | Column | What it is |
    |---|---|
    | `chat_id` | The conversation the message belongs to |
    | `message` | What the customer typed: **what NimbusCart must not leak**. Look for names, emails, card numbers and addresses. |

> [!TIP]
> Run each new statement in a **new cell** (the **+** at a cell's top left). Click **Stop** on a `SELECT` when you're done with it.

## Find the PII with AI_DETECT_PII

**For NimbusCart:** before hiding anything, the privacy team wants to know what customers share. `AI_DETECT_PII` reads each message like a person would, so it:

- **Finds PII in any wording**, with no regular expressions to maintain: "my email is jon dot reyes at gmail dot com" counts too.
- **Names each item's type**: card number, SSN, email, street, given name, and more.
- **Says how sure it is**, so you can see the borderline cases.

Run this in a new cell:

```sql no-parse
SELECT m.message, e.entity_type, e.text, e.score
FROM (
  SELECT message, AI_DETECT_PII(message) AS pii
  FROM chat_messages
) AS m
CROSS JOIN UNNEST(m.pii.entities) AS e (entity_type, text, start_pos, end_pos, score);
```

**The SQL, in one line:** `AI_DETECT_PII` returns each message's findings as an array → `CROSS JOIN UNNEST` turns the array into one row per finding.

<img src="./assets/lab6/findings-query.png" alt="One row per PII item found: given names, surnames, emails, a building number, street and city, each with its confidence score" width="750">

**How to read it:** one row per PII item. Messages without PII don't appear.

| Column | What it means for NimbusCart |
|---|---|
| `entity_type` | What kind of PII it is: `CREDITCARDNUMBER`, `SOCIALNUM`, `EMAIL`, `GIVENNAME`, `STREET`… The privacy team reports on these. |
| `text` | The exact words that are PII. **This is the data you're about to hide**, so don't store it anywhere. |
| `score` | How sure the model is, from 0 to 1. Most are above 0.9; lower scores are the borderline cases. |

> [!WARNING]
> **`Function 'AI_DETECT_PII' does not exist or you do not have permission to access it`?** Your SQL is fine; Early Access isn't on for your organization yet. [Request it](https://events.confluent.io/early-access-flink-features), then run the statement again.

## Redact every message into a safe table

**For NimbusCart:** analytics, the AI assistant and every other team should read a copy of the chat with the PII already gone. One table that stays current gives them that, with nothing to schedule:

- **Safe by default:** teams subscribe to the redacted table, never the raw one.
- **Still useful:** each item is replaced by its type, so "My card `<CREDITCARDNUMBER>` was charged twice" still reads as a billing problem.
- **Countable:** `has_pii` and `pii_found` show how much PII customers share, without keeping any of it.

Run this in a new cell:

```sql
CREATE MATERIALIZED TABLE chat_messages_redacted
DISTRIBUTED INTO 1 BUCKETS
WITH ('kafka.retention.time' = '0')
AS
SELECT message_id, chat_id, sent_at, simulated,
       pii.has_pii               AS has_pii,
       CARDINALITY(pii.entities) AS pii_found,
       pii.redacted_text         AS redacted_message
FROM (
  SELECT *,
         AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact', 'redaction_strategy' VALUE 'mask')) AS pii
  FROM chat_messages
);
```

**The SQL, in one line:** `AI_DETECT_PII` in `redact` mode finds the PII and rewrites the message → the table keeps the rewritten message and the counts, and **never the original text**.

| Setting | Value | What it means for NimbusCart |
|---|---|---|
| `mode` | `redact` | Returns `redacted_text` as well as the findings. The default, `detect`, only finds. |
| `redaction_strategy` | `mask` | Replaces each item with its type, `<EMAIL>`, so agents' notes and AI summaries still make sense |
| `model` | not set: `piiranha-v1-pii` | Confluent's hosted PII model. No key, no endpoint to manage. |

You'll see *Successfully created materialized table*.

> [!NOTE]
> Flink redacts the messages already in `chat_messages` first, which takes about a minute. **Run each `CREATE` only once:** if it says the table already exists, it's already running, so go on.

**See the result.** In a new cell:

```sql no-parse
SELECT sent_at, has_pii, pii_found, redacted_message
FROM chat_messages_redacted
WHERE has_pii;
```

<img src="./assets/lab6/redacted-query.png" alt="Redacted messages with SURNAME, GIVENNAME, EMAIL, SOCIALNUM, BUILDINGNUM, STREET and CITY tags in place of the PII" width="750">

**How to read it:** every PII item is now a tag such as `<CREDITCARDNUMBER>` or `<EMAIL>`. You can still tell what each customer needed, but not who they are.

**How NimbusCart uses it:** point analytics, search and the AI assistant at `chat_messages_redacted`, and restrict `chat_messages` to the support team.

## Watch it live on the dashboard

1. Open a **new terminal**, go to the repo folder and start the dashboard:

    ```bash
    cd quickstart-ai-ml-functions
    uv run lab6-dashboard
    ```

    It opens http://localhost:8070, NimbusCart's privacy view:

    <img src="./assets/lab6/dashboard-live.png" alt="The dashboard with messages per minute, the PII types found, the live chat side by side, and the send box">

    **How to read it:**

    - **Tiles:** messages redacted in the last 30 minutes, how many contained PII, the exposure that cost NimbusCart nothing ($150 per record), and how long redaction takes.
    - **Messages per minute:** grey bars are all messages, **red** is the part that contained PII.
    - **PII types found:** what customers share most, counted from the tags in `redacted_message`.
    - **Live chat:** left, what the customer typed; right, what every other team sees, with each tag highlighted in **green**.
    - **Dots at the top:** green means data is flowing through that step, amber means it is catching up.

    **How NimbusCart uses it:** one screen shows how much PII customers share and what every other team sees instead.

> [!NOTE]
> **The first time, the dashboard can take a minute to catch up.** The **Send** button turns on when it's ready.

2. Click the **Name + card** sample, then **Send to chat_messages**. The dashboard sends it as a customer message, labelled `simulated = TRUE`.

    <img src="./assets/lab6/dashboard-sent.png" alt="The result box: the message as typed, the redacted copy with GIVENNAME, SURNAME and CREDITCARDNUMBER tags, and the redaction time">

    **How to read it:**

    - **Redacted in** is the time from your click until the redacted copy reached Kafka: **under a second**.
    - **Everyone else sees** the message with `<GIVENNAME> <SURNAME>` and `<CREDITCARDNUMBER>` in place of the name and card.
    - Your message also shows at the top of **Live chat**, tagged **simulated**.

    **How NimbusCart uses it:** the card number never reaches analytics or the AI assistant, not even for a second.

3. Type your own message with PII, in your own words, and send it. Try a phone number, a street address, or an email spelled out.

4. Back in the workspace, run this in a new cell. Your messages show up **about a minute** after the dashboard: the workspace shows results once Flink commits them.

    ```sql no-parse
    SELECT sent_at, pii_found, redacted_message
    FROM chat_messages_redacted
    WHERE simulated;
    ```

    <img src="./assets/lab6/simulated-query.png" alt="The redacted copies of the Name + card and Address + phone samples sent from the dashboard" width="750">

> [!TIP]
> **Flink found the PII on its own,** from the words alone: no rules and no list of formats. The `simulated` flag only tells you which messages you sent.

## Choose how to hide PII

**For NimbusCart:** not every team needs the same view of a chat. `redaction_strategy` picks what replaces the PII. Run this in a new cell to see all three on one message:

```sql no-parse
WITH chat AS (
  SELECT 'Hi, this is Daniel Okafor. My card 4532 7781 0923 4410 was charged twice for NC-118204.' AS message
)
SELECT 'mask' AS strategy,
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact', 'redaction_strategy' VALUE 'mask')).redacted_text AS what_teams_see
FROM chat
UNION ALL
SELECT 'hash',
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact', 'redaction_strategy' VALUE 'hash')).redacted_text
FROM chat
UNION ALL
SELECT 'remove',
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact', 'redaction_strategy' VALUE 'remove')).redacted_text
FROM chat;
```

<img src="./assets/lab6/strategies-query.png" alt="One row per strategy: mask shows GIVENNAME, SURNAME and CREDITCARDNUMBER tags, hash shows 16-character codes, remove leaves blanks" width="750">

| Strategy | The card becomes | Who at NimbusCart uses it |
|---|---|---|
| `mask` | `<CREDITCARDNUMBER>` | **Analytics and the AI assistant:** they still see it's a billing complaint, never whose card |
| `hash` | `679920fec06a8f23` | **Fraud team:** the same card always gives the same code, so they spot one card in many complaints without seeing the number |
| `remove` | *(blank)* | **Data shared outside NimbusCart:** no trace that PII was there, at the cost of readability |

**How NimbusCart uses it:** `mask` for the shared table you built, and a second materialized table with `hash` for the fraud team.

## Tune it for NimbusCart

**Raising the confidence bar leaks data.** `score_threshold` drops findings the model is less sure of. Run this to see what 0.9 lets through:

```sql no-parse
SELECT message,
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact')).redacted_text                                AS default_threshold,
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact', 'score_threshold' VALUE 0.9)).redacted_text AS threshold_0_9
FROM chat_messages
WHERE message LIKE '%call me back%';
```

**How to read it:** with 0.9, first names the model was less sure of ("ask for Hayley") stay in the text. For privacy, NimbusCart keeps the default of 0.0: a few extra tags cost less than one leaked name.

<details>
<summary>Compare with the second built-in model</summary>

`AI_DETECT_PII` also runs `presidio`. It catches some names Piiranha misses, but also tags ordinary words: "SSN" as an organization, or an order number as a driver's licence.

```sql no-parse
SELECT message,
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact')).redacted_text                         AS piiranha,
       AI_DETECT_PII(message, JSON_OBJECT('mode' VALUE 'redact', 'model' VALUE 'presidio')).redacted_text AS presidio
FROM chat_messages
WHERE message LIKE 'Hi, this is%';
```

</details>

## Why this matters

**Privacy moves upstream:** redact once, in the stream, and every team, dashboard and AI tool downstream gets safe data by default.

## Clean up

> [!CAUTION]
> **The cloud resources keep billing until you destroy them.** Run this when you're done, even if you plan to come back later; deploy recreates everything in about 10 minutes.

1. Stop `lab6-dashboard` (or `lab6-demo`) with **Ctrl+C**.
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
- **← Previous Lab**: [Lab 5](./Lab5-Walkthrough.md)
- **→ Next Lab**: [Lab 7](./Lab7-Walkthrough.md)
