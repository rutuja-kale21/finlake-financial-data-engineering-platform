# FinLake – Financial Data Engineering Platform

**End-to-end financial data pipeline using Python, PySpark, SQL, AWS S3, and Medallion Architecture.**

![Python](https://img.shields.io/badge/Python-3.x-blue)
![PySpark](https://img.shields.io/badge/PySpark-4.3.0-orange)
![AWS](https://img.shields.io/badge/AWS-S3-yellow)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-green)
![Status](https://img.shields.io/badge/Project-In%20Progress-orange)

## Overview

FinLake is an end-to-end financial data engineering project designed to ingest, store, process, and transform financial market and economic datasets into structured, analytics-ready data.

The platform follows the **Medallion Architecture (Bronze, Silver, and Gold)** to organize raw data ingestion, data cleansing, transformation, and analytical data preparation.

The project demonstrates practical implementation of data engineering concepts including API integration, cloud storage, distributed data processing, data validation, deduplication, and ETL pipeline development.

## Architecture

```mermaid
flowchart TD
    A[External Data Sources] --> B[Python Ingestion]
    B --> C[Bronze Layer]
    C --> D[AWS S3]
    D --> E[Silver Layer]
    E --> F[PySpark Transformations]
    F --> G[Gold Layer]
    G --> H[Analytics and Reporting]

    A1[Alpha Vantage] --> A
    A2[SEC EDGAR] --> A
    A3[World Bank API] --> A
    A4[IBM Stock Data] --> A
```

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python |
| Data Processing | PySpark, Apache Spark |
| Query Language | SQL |
| Cloud Storage | AWS S3 |
| Data Sources | Alpha Vantage, SEC EDGAR, World Bank |
| Architecture | Medallion Architecture |
| Version Control | Git, GitHub |

## Data Sources

The platform currently ingests financial and economic data from:

| Source | Dataset | Description |
|---|---|---|
| Alpha Vantage | Stock Prices | Historical stock market data |
| Alpha Vantage | IBM Stock Data | IBM financial market data |
| SEC EDGAR | Company Facts | Company financial information |
| World Bank | Economic Indicators | Macroeconomic indicators |

## Medallion Architecture

### 1. Bronze Layer – Raw Data

The Bronze layer stores raw data extracted from external APIs.

**Implementation:**
- Integrated external financial and economic APIs using Python.
- Ingested raw JSON datasets.
- Organized data using source, dataset, symbol, and ingestion-date partitions.
- Uploaded Bronze datasets to AWS S3.

### 2. Silver Layer – Cleansed Data

The Silver layer processes raw datasets into structured and validated data.

**Implementation:**
- Built PySpark transformation workflows.
- Applied data cleaning and standardization.
- Removed duplicate records.
- Handled null and invalid values.
- Validated financial data quality.

**Completed pipeline:** Stock price transformation using PySpark.

Validation results from the current stock-price processing run:

| Validation | Result |
|---|---:|
| Processed records | 100 |
| Duplicate records | 0 |
| Null records | 0 |

Output: `data/silver/stock_prices/stock_prices.csv`

### 3. Gold Layer – Analytics Ready Data

The Gold layer is intended to contain curated, business-ready financial datasets.

Planned capabilities:
- Financial KPI calculations.
- Aggregated stock market metrics.
- Economic indicator analysis.
- Analytics-ready datasets for reporting.

## Project Structure

The project is organized into separate ingestion, processing, and storage components.

- `ingestion/` – API ingestion and AWS S3 upload scripts.
- `spark/` – PySpark data transformation workflows.
- `data/bronze/` – Raw ingested datasets.
- `data/silver/` – Cleaned and transformed datasets.
- `data/gold/` – Planned analytical datasets.
- `.env.example` – Environment configuration template.
- `.gitignore` – Excludes sensitive and generated files.

## Getting Started

### Prerequisites

- Python
- Java (required by PySpark)
- Apache Spark / PySpark
- AWS account
- Alpha Vantage API key

### 1. Clone the Repository

```bash
git clone https://github.com/rutuja-kale21/finlake-financial-data-engineering-platform.git

cd finlake-financial-data-engineering-platform
```

### 2. Create Virtual Environment

```bash
python -m venv venv
```

Activate on Windows:

```powershell
.\venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Environment Variables

Create a local `.env` file using `.env.example` and configure the API credentials and AWS settings expected by the project.

Never commit API keys or credentials to GitHub.

### 5. Upload Bronze Data to AWS S3

```bash
python -m ingestion.s3_uploader
```

### 6. Execute Silver Stock Transformation

```bash
python spark/silver/stock_prices.py
```

## Data Quality and Validation

The stock-price transformation currently implements:

- Duplicate record detection and removal.
- Null value validation.
- Invalid and non-positive financial value filtering.
- Record count validation.
- Structured output generation.

## Future Enhancements

- Complete Silver transformations for SEC EDGAR and World Bank datasets.
- Develop Gold-layer financial aggregations and KPIs.
- Implement automated data quality and reconciliation framework.
- Introduce pipeline orchestration using Apache Airflow.
- Add automated testing and CI/CD.
- Optimize cloud storage and data processing.

## Key Learning Outcomes

- Building API-based data ingestion pipelines.
- Implementing AWS S3 cloud storage.
- Working with PySpark for distributed data processing.
- Applying Medallion Architecture.
- Implementing data cleaning, deduplication, and validation.
- Managing source code using Git and GitHub.

## Author

**Rutuja Kale**

Data Engineering | Python | PySpark | SQL | AWS

[GitHub Profile](https://github.com/rutuja-kale21)

---

*FinLake is an evolving hands-on Data Engineering portfolio project. Features described as planned or future enhancements are not yet implemented.*