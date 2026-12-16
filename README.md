# ML Functions on Confluent Cloud Quickstart

[![Sign up for Confluent Cloud](https://img.shields.io/badge/Sign%20up%20for%20Confluent%20Cloud-007BFF?style=for-the-badge&logo=apachekafka&logoColor=white)](https://www.confluent.io/get-started/?utm_campaign=tm.pmm_cd.q4fy25-quickstart-ai-ml-functions&utm_source=github&utm_medium=demo)

Build real-time ML pipelines on [Confluent Cloud](https://www.confluent.io/confluent-cloud/) with Flink's built-in ML functions. Deploy sets up Kafka, Flink and Schema Registry for you.

<table>
<tr>
<th width="25%">Lab</th>
<th width="75%">Description</th>
</tr>
<tr>
<td><a href="./Lab1-Walkthrough.md"><strong>Lab 1 – Predictive Maintenance</strong></a></td>
<td>Flags failing CNC machine bearings from vibration data, before they break.<br><br><img src="./assets/lab1/lab1-architecture.png" alt="Lab 1 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab2-Walkthrough.md"><strong>Lab 2 – Payment Fraud Detection</strong></a></td>
<td>Flags card payments far above a customer's normal spend, the moment they happen.<br><br><img src="./assets/lab2/Lab2-architecture.png" alt="Lab 2 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab3-Walkthrough.md"><strong>Lab 3 – Network Capacity Forecasting</strong></a></td>
<td>Forecasts each cell tower's load, so you're alerted before congestion hits customers.<br><br><img src="./assets/lab3/lab3-architecture.png" alt="Lab 3 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab4-Walkthrough.md"><strong>Lab 4 – Transformer Load Forecasting</strong></a></td>
<td>Forecasts a power transformer's load and catches faults within seconds with IBM Granite models. Includes a live dashboard where you break it on purpose. <em>Requires Early Access.</em><br><br><img src="./assets/lab4/lab4-architecture.png" alt="Lab 4 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab5-Walkthrough.md"><strong>Lab 5 – Grid Feeder Fault Detection</strong></a></td>
<td>Watches every feeder of a city's grid with one IBM Granite TSPulse statement, turns the alerts into incidents classified by type and severity, and catches real outages in smart-meter data. Includes a live dashboard where you break a feeder on purpose. <em>Requires Early Access.</em><br><br><img src="./assets/lab5/lab5-architecture.png" alt="Lab 5 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab6-Walkthrough.md"><strong>Lab 6 – Support Chat PII Redaction</strong></a></td>
<td>Finds and redacts names, card numbers, SSNs and addresses in every live support chat message with one <code>AI_DETECT_PII</code> call. Includes a live dashboard where you send your own message and watch it redacted in under a second. <em>Requires Early Access.</em><br><br><img src="./assets/lab6/lab6-architecture.png" alt="Lab 6 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab7-Walkthrough.md"><strong>Lab 7 – Launch-Day Review Sentiment</strong></a></td>
<td>Scores every review of four new products per aspect (battery, sound, price, delivery) with one <code>AI_SENTIMENT</code> call, and alerts within a minute when customers turn on one. Includes a live dashboard where you post complaints and trigger an alert. <em>Requires Early Access.</em><br><br><img src="./assets/lab7/lab7-architecture.png" alt="Lab 7 architecture diagram"></td>
</tr>
</table>


## Prerequisites

1. A [Confluent Cloud](https://www.confluent.io/get-started/?utm_campaign=tm.pmm_cd.q4fy25-quickstart-ai-ml-functions&utm_source=github&utm_medium=demo) account with a [payment method](https://confluent.cloud/settings/billing/payment) (free credit is used first). Don't create a cluster: deploy does.
2. Your Confluent Cloud user must be an **OrganizationAdmin**. It is if you created the organization.
3. [Git](https://github.com/git/git), [uv](https://github.com/astral-sh/uv), [Terraform](https://github.com/hashicorp/terraform), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html).

    <details>
    <summary>for Mac</summary>

    No Homebrew yet? Install it from [brew.sh](https://brew.sh) first.

    ```bash
    brew install uv git && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli
    ```

    </details>

    <details>
    <summary>for Windows</summary>

    1. Open **PowerShell** (not as Administrator, and not *PowerShell ISE*): Start menu → type **PowerShell** → **Windows PowerShell**.
    2. Install the tools. If winget asks you to accept its terms, enter `Y`.

        ```powershell
        winget install --id Git.Git -e --scope user --source winget --accept-source-agreements --accept-package-agreements
        winget install --id astral-sh.uv -e --source winget --accept-package-agreements
        winget install --id Hashicorp.Terraform -e --source winget --accept-package-agreements
        winget install --id ConfluentInc.Confluent-CLI -e --source winget --accept-package-agreements
        ```

    3. Close **all** PowerShell and Terminal windows, then open a new one.
    4. Run `cd $env:USERPROFILE` before cloning. Avoid OneDrive and network drives.

    **Problems?**

    - **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
    - **winget fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
    - **uv install fails asking for admin rights** (Visual C++ Redistributable): add `--skip-dependencies` to the uv install.
    - **winget is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages (pick the **AMD64** Terraform build, even on Windows on Arm). Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.
    - **Certificate errors on a company network** (`SSL certificate problem`, `UnknownIssuer`): run `git config --global http.sslBackend schannel` and `git config --global http.schannelCheckRevoke false` for git and `$env:UV_SYSTEM_CERTS = 1` for uv. If deploy still can't reach Schema Registry or Kafka, your company proxy or VPN blocks it: use another network.

    </details>

4. uv 0.13 or newer (`uv --version`). To upgrade: `brew upgrade uv` or `winget upgrade astral-sh.uv`.

## Quick Start

**1. Clone the repo:**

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

**2. Only if you signed up to Confluent Cloud with SSO:** sign in to the Confluent CLI first.

```bash
confluent login
```

**3. Deploy** (it asks which lab, or All):

```bash
uv run deploy
```

## Cleanup

```bash
uv run destroy
```

This removes everything, including the API key deploy created.

**Early Access:** Labs 4 to 7 need Flink AI Early Access. [Request it here](https://events.confluent.io/early-access-flink-features).
