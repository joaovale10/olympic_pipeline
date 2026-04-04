# Olympic Data Pipeline

A batch data pipeline built for the International Olympic Committee (IOC) analytics platform case study.

Implements a **Medallion Architecture (Bronze → Silver → Gold)** locally in Python, mirroring the proposed production stack on **Azure + Databricks**.

## Architecture Diagram

```mermaid
flowchart TB
    subgraph Sources["DATA SOURCES"]
        S1["CSV / API / IoT"]
    end

    subgraph Orchestration["ORCHESTRATION"]
        DW["Databricks Workflows<br/>(batch scheduling + DAGs)"]
        ADF["ADF<br/>(external source ingestion)"]
    end

    subgraph Storage["STORAGE — ADLS Gen2 (IOC Tenant)"]
        B["Bronze<br/>Raw Parquet"]
        SV["Silver<br/>Clean Parquet"]
        G["Gold<br/>Delta Tables"]
        DL["Delta Lake format<br/>(ACID · Time Travel · Schema Enforcement)"]
    end

    subgraph Processing["PROCESSING"]
        SPARK["Azure Databricks<br/>(PySpark) + dbt"]
    end

    subgraph Analytics["ANALYTICS"]
        SQLWH["Databricks SQL<br/>Warehouse"]
        SS["Apache Superset<br/>Azure Container Apps"]
    end

    subgraph MLDL["ML / DL"]
        ML["Databricks MLflow<br/>+ AutoML / PyTorch<br/>(GPU clusters)"]
    end

    subgraph Governance["GOVERNANCE LAYER"]
        UC["Unity Catalog<br/>Data Catalog · Lineage · ACL · Data Quality · Audit Logs"]
    end

    S1 --> DW
    S1 -.->|external sources| ADF
    ADF -.-> B
    DW --> B
    B --> SPARK
    SPARK --> SV
    SV --> SPARK
    SPARK --> G
    G --> SQLWH
    SQLWH --> SS
    G --> ML
    G --- UC
    SV --- UC
    B --- UC

    style Sources fill:#e8f4fd,stroke:#2196F3
    style Orchestration fill:#fff3e0,stroke:#FF9800
    style Storage fill:#e8f5e9,stroke:#4CAF50
    style Processing fill:#fce4ec,stroke:#E91E63
    style Analytics fill:#f3e5f5,stroke:#9C27B0
    style MLDL fill:#fff9c4,stroke:#FFC107
    style Governance fill:#e0f2f1,stroke:#009688
```

> **Nota:** Databricks Workflows orquestra as transformações. ADF permanece disponível como
> conector para ingestão de fontes externas (APIs REST, SFTP, bases relacionais) se necessário.

---

## Pipeline Architecture (Local ↔ Azure)

```
┌──────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                              │
│         athlete_events.csv          noc_regions.csv              │
└─────────────────────────┬────────────────────────────────────────┘
                          │
                     [ Extract ]
                          │
┌─────────────────────────▼────────────────────────────────────────┐
│  BRONZE  —  Raw Parquet, zero transformations                    │
│  data/bronze/athlete_events.parquet                              │
│  data/bronze/noc_regions.parquet                                 │
└─────────────────────────┬────────────────────────────────────────┘
                          │
                     [ Silver ]
                          │
┌─────────────────────────▼────────────────────────────────────────┐
│  SILVER  —  Cleaned, validated, cast to correct types            │
│  data/silver/athlete_events.parquet                              │
│  data/silver/noc_regions.parquet                                 │
└─────────────────────────┬────────────────────────────────────────┘
                          │
                      [ Gold ]
                          │
┌─────────────────────────▼────────────────────────────────────────┐
│  GOLD  —  Star Schema (fact + dimension tables)                  │
│  data/gold/dim_athlete.parquet    ← SCD Type 2 on NOC field      │
│  data/gold/dim_event.parquet                                     │
│  data/gold/dim_edition.parquet                                   │
│  data/gold/dim_country.parquet                                   │
│  data/gold/fact_result.parquet                                   │
└──────────────────────────────────────────────────────────────────┘
```

```
┌──────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                              │
│         athlete_events.csv          noc_regions.csv              │
└─────────────────────────┬────────────────────────────────────────┘
                          │
                     [ Extract ]
                          │
┌─────────────────────────▼────────────────────────────────────────┐
│  BRONZE  —  Raw Parquet, zero transformations                    │
│  data/bronze/athlete_events.parquet                              │
│  data/bronze/noc_regions.parquet                                 │
└─────────────────────────┬────────────────────────────────────────┘
                          │
                     [ Silver ]
                          │
┌─────────────────────────▼────────────────────────────────────────┐
│  SILVER  —  Cleaned, validated, cast to correct types            │
│  data/silver/athlete_events.parquet                              │
│  data/silver/noc_regions.parquet                                 │
└─────────────────────────┬────────────────────────────────────────┘
                          │
                      [ Gold ]
                          │
┌─────────────────────────▼────────────────────────────────────────┐
│  GOLD  —  Star Schema (fact + dimension tables)                  │
│  data/gold/dim_athlete.parquet    ← SCD Type 2 on NOC field      │
│  data/gold/dim_event.parquet                                     │
│  data/gold/dim_edition.parquet                                   │
│  data/gold/dim_country.parquet                                   │
│  data/gold/fact_result.parquet                                   │
└──────────────────────────────────────────────────────────────────┘
```

### Production equivalent (Azure)

| Local (this repo) | Azure + Databricks |
|---|---|
| `data/bronze/` folder | ADLS Gen2 — Bronze container |
| `data/silver/` folder | ADLS Gen2 — Silver container |
| `data/gold/` folder | Unity Catalog — managed Delta tables |
| pandas + pyarrow | Apache Spark (PySpark) |
| Python scripts | Databricks Workflows (batch jobs) |
| Parquet files | Delta Lake format (ACID, time travel) |
| SQL transforms in `gold.py` | dbt (dbt-databricks adapter) — tests, docs, lineage |
| — | Databricks SQL Warehouse (serverless BI queries) |
| — | Unity Catalog (lineage, access control, data quality) |

> Azure Databricks is **PaaS** — the IOC retains full data sovereignty.  
> Data resides in ADLS Gen2 under the IOC's own Azure tenant.  
> No SaaS solutions are used.

---

## Star Schema

```mermaid
erDiagram
    fact_result {
        int result_key PK
        int athlete_key FK
        int event_key FK
        int edition_key FK
        int country_key FK
        string medal
        float age
        float height
        float weight
    }

    dim_athlete {
        int athlete_key PK
        int athlete_id "SCD 0 — Natural key"
        string name "SCD 1 — Overwrite"
        string sex "SCD 0 — Immutable"
        string noc "SCD 2 — Historical"
        int valid_from "SCD 2"
        int valid_to "SCD 2"
        bool is_current "SCD 2"
    }

    dim_event {
        int event_key PK
        string sport "SCD 1 — Overwrite"
        string event "SCD 1 — Overwrite"
        string gender_category "SCD 0 — Derived"
    }

    dim_edition {
        int edition_key PK
        string games "SCD 0 — Immutable"
        int year "SCD 0 — Immutable"
        string season "SCD 0 — Immutable"
        string city "SCD 0 — Immutable"
    }

    dim_country {
        int country_key PK
        string NOC "SCD 0 — Immutable"
        string country_name "SCD 1 — Overwrite"
        string notes "SCD 1 — Overwrite"
    }

    fact_result ||--o{ dim_athlete : "athlete_key"
    fact_result ||--o{ dim_event : "event_key"
    fact_result ||--o{ dim_edition : "edition_key"
    fact_result ||--o{ dim_country : "country_key"
```

---

## Slowly Changing Dimensions (SCD)

### `dim_athlete`

| Column | SCD Type | Rationale |
|---|---|---|
| `athlete_id` | **SCD 0** | Natural key. Assigned once, never changes. |
| `name` | **SCD 1** | Typo corrections overwrite the previous value. No history required. |
| `sex` | **SCD 0** | Immutable for analytical purposes. |
| `noc` | **SCD 2** ✅ | An athlete can represent a different country across editions (e.g. URS → RUS after 1991). A new row is inserted for each NOC change, preserving the full history. |
| `valid_from` | **SCD 2** | First Olympic year competing under this NOC. |
| `valid_to` | **SCD 2** | Last Olympic year under this NOC (`None` = still active). |
| `is_current` | **SCD 2** | `True` only for the athlete's most recent NOC record. |

### `dim_event`

| Column | SCD Type | Rationale |
|---|---|---|
| `sport` | **SCD 1** | Organisational renames overwrite; no historical analysis needed. |
| `event` | **SCD 1** | Same rationale as sport. |
| `gender_category` | **SCD 0** | Derived at event creation, fixed thereafter. |

### `dim_edition`

| Column | SCD Type | Rationale |
|---|---|---|
| All fields | **SCD 0** | An Olympic edition is a historical fact. Nothing changes retroactively. |

### `dim_country`

| Column | SCD Type | Rationale |
|---|---|---|
| `NOC` | **SCD 0** | IOC-assigned 3-letter code. Immutable. |
| `country_name` | **SCD 1** | Official country name changes (e.g. renames) overwrite. |
| `notes` | **SCD 1** | Informational field. Overwrite is sufficient. |

---

## SCD Type 2 Implementation — `dim_athlete`

The pipeline scans each athlete's appearances sorted by year and detects consecutive NOC changes.  
For each uninterrupted run of the same NOC, one dimension row is created:

```
athlete competing as URS (1988) → RUS (1996, 2000):

 athlete_key | athlete_id | noc | valid_from | valid_to | is_current
 ──────────────────────────────────────────────────────────────────
      1      |    12345   | URS |    1988    |   1996   |   False
      2      |    12345   | RUS |    1996    |   None   |   True
```

valid_to = year the next record starts (Kimball convention).
Query "who competed as URS in 1988?": WHERE valid_from <= 1988 AND (valid_to > 1988 OR valid_to IS NULL)

---

## Project Structure

```
olympic_pipeline/
├── pipeline/
│   ├── __init__.py        # Package marker
│   ├── models.py          # Dataclasses + constants (schema definitions)
│   ├── extract.py         # Read source CSVs into DataFrames
│   ├── bronze.py          # Persist raw data as Parquet (Bronze layer)
│   ├── silver.py          # Clean and validate data (Silver layer)
│   ├── gold.py            # Build star schema with SCD2 (Gold layer)
│   └── load.py            # Write Gold tables to Parquet
├── main.py                # Pipeline entry point
├── pyproject.toml         # mypy configuration
├── requirements.txt       # Python dependencies
└── README.md
```

---

## Setup & Run

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Place source CSVs one level above the project folder:
#    ../athlete_events.csv
#    ../noc_regions.csv

# 3. Run the pipeline
python main.py

# 4. Type check
mypy pipeline/ main.py
```

### Expected output

```
============================================================
  Olympic Data Pipeline — Medallion Architecture
============================================================

[Extract] Loading source CSVs ...
  athlete_events :  271,116 rows
  noc_regions    :      230 rows

[Bronze] Persisting raw data (no transformations) ...
[Bronze]  271,116 rows  →  athlete_events.parquet
[Bronze]      230 rows  →  noc_regions.parquet

[Silver] Cleaning and validating ...
[Silver]  271,116 rows  →  athlete_events.parquet
[Silver]      229 rows  →  noc_regions.parquet

[Gold] Building star schema ...
[Gold]       222 rows  →  dim_edition.parquet
[Gold]     1,312 rows  →  dim_event.parquet
[Gold]       229 rows  →  dim_country.parquet
[Gold]   136,XXX rows  →  dim_athlete.parquet   (SCD2)
[Gold]   271,116 rows  →  fact_result.parquet

============================================================
  Pipeline complete — Gold layer summary
============================================================
```

---

## Dependencies

| Package | Version | Purpose |
|---|---|---|
| `pandas` | ≥ 2.0 | Data processing |
| `pyarrow` | ≥ 14.0 | Parquet read/write |
| `mypy` | ≥ 1.8 | Static type checking |
