# ML Functions on Confluent Cloud Quickstart

[![Sign up for Confluent Cloud](https://img.shields.io/badge/Sign%20up%20for%20Confluent%20Cloud-007BFF?style=for-the-badge&logo=apachekafka&logoColor=white)](https://www.confluent.io/get-started/?utm_campaign=tm.pmm_cd.q4fy25-quickstart-ai-ml-functions&utm_source=github&utm_medium=demo)

Build real-time ML pipelines with [Confluent Cloud](https://www.confluent.io/confluent-cloud/). This quickstart provisions core Confluent infrastructure (Kafka, Flink, Schema Registry) and includes hands-on labs using Confluent's built-in Flink ML functions.

<table>
<tr>
<th width="25%">Lab</th>
<th width="75%">Description</th>
</tr>
<tr>
<td><a href="./Lab1-Walkthrough.md"><strong>Lab 1 – Predictive Maintenance</strong></a></td>
<td>Real-time CNC machine anomaly detection using per-machine ARIMA models on vibration signals — flags bearing degradation before failure occurs.<br><br><img src="./assets/lab1/lab1-architecture.png" alt="Lab 1 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab2-Walkthrough.md"><strong>Lab 2 – Payment Fraud Detection</strong></a></td>
<td>Real-time fraud detection on a synthetic card-transaction stream using <code>ML_DETECT_ANOMALIES</code> with per-customer ARIMA models to flag spike transactions the moment they exceed each customer's normal spending ceiling.<br><br><img src="./assets/lab2/Lab2-architecture.png" alt="Lab 2 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab3-Walkthrough.md"><strong>Lab 3 – Network Capacity Forecasting</strong></a></td>
<td>Real-time per-tower capacity forecasting using <code>ML_FORECAST</code> with per-tower ARIMA models to alert before network congestion impacts customers.<br><br><img src="./assets/lab3/lab3-architecture.png" alt="Lab 3 architecture diagram"></td>
</tr>
<tr>
<td><a href="./Lab4-Walkthrough.md"><strong>Lab 4 – Transformer Load Forecasting</strong></a></td>
<td>Short-term load forecasts and real-time fault detection for a power transformer using <code>AI_FORECAST</code> and <code>AI_DETECT_ANOMALIES</code> with the pretrained IBM Granite PatchTST-FM model, plus a live dashboard where you can simulate a fault and watch Flink flag it within seconds. <em>Requires Early Access.</em><br><br><img src="./assets/lab4/lab4-architecture.png" alt="Lab 4 architecture diagram"></td>
</tr>
</table>


## Prerequisites

1. A [Confluent Cloud](https://www.confluent.io/get-started/?utm_campaign=tm.pmm_cd.q4fy25-quickstart-ai-ml-functions&utm_source=github&utm_medium=demo) account with a payment method, so deploy can create your cluster. Add one under **[Billing & payment](https://confluent.cloud/settings/billing/payment)** → **Payment details and contacts** → **Add credit card / bank account**. Free credit is used first. Don't create a cluster: deploy does.
2. Deploy creates an API key that belongs to you, so your Confluent Cloud user must be an OrganizationAdmin (it is if you created the organization).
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
    4. Before you clone the repo, run `cd $env:USERPROFILE`. Avoid OneDrive, Documents and network drives: file syncing locks Terraform's files, and `credentials.env` holds your login and API key.

    **Problems?**

    - **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
    - **winget fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
    - **uv install fails asking for admin rights** (Visual C++ Redistributable): add `--skip-dependencies` to the uv install.
    - **winget is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages (pick the **AMD64** Terraform build, even on Windows on Arm). Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.
    - **Certificate errors on a company network** (`SSL certificate problem`, `UnknownIssuer`): run `git config --global http.sslBackend schannel` and `git config --global http.schannelCheckRevoke false` for git and `$env:UV_SYSTEM_CERTS = 1` for uv. If deploy still can't reach Schema Registry or Kafka, your company proxy or VPN blocks it: use another network.

    </details>

4. uv version 0.13 or newer. Check with `uv --version`. To upgrade, run `brew upgrade uv` on Mac, `winget upgrade astral-sh.uv` on Windows, or `uv self update` if you used uv's standalone installer.

## Quick Start

**1. Clone the repository and navigate to the Quickstart directory:**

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

**3. Deploy:**

```bash
uv run deploy
```

`uv run deploy` asks which lab to deploy (or All). To skip the question: `uv run deploy lab1`

## Directory Structure

```
quickstart-ai-ml-functions/
├── terraform/
│   ├── core/              # Shared Confluent Cloud infra for all labs
│   ├── lab1/              # Lab 1 resources
│   ├── lab2/              # Lab 2 resources
│   ├── lab3/              # Lab 3 resources
│   └── lab4/              # Lab 4 resources (source table)
├── scripts/deploy.py      # Start here with uv run deploy
├── scripts/lab4/          # Lab 4 live data stream, Flink runner and dashboard
└── scripts/               # Python utilities invoked with uv
```

## Cleanup

```bash
uv run destroy
```

Destroy deletes the API key that deploy created. It asks "Also delete saved credentials in credentials.env? (y/N)".

## Sign up for early access to Flink AI features

For early access to exciting new Flink AI features, [fill out this form and we'll add you to our early access previews.](https://events.confluent.io/early-access-flink-features)
