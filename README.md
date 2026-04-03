# Olympic Data Pipeline

A batch data pipeline built for the International Olympic Committee (IOC) analytics platform case study.

Implements a **Medallion Architecture (Bronze → Silver → Gold)** locally in Python, mirroring the proposed production stack on **Azure + Databricks**.

---

## Architecture Justification

The IOC analytics platform is built on a **Modern Data Lakehouse** over Microsoft Azure, combining the flexibility
of a data lake with the governance of a data warehouse — without any SaaS dependency.

**Storage — ADLS Gen2**: All data resides in the IOC's own Azure tenant in Azure Data Lake Storage Gen2.
The organisation retains full ownership and sovereignty over its data; there is no vendor lock-in on storage.

**Orchestration — Azure Data Factory**: ADF provides managed, serverless batch orchestration with native
connectors to 100+ sources. Pipelines are version-controlled and monitored through Azure Monitor.

**Processing — Azure Databricks (PySpark)**: Databricks is a PaaS compute layer; the IOC controls the
infrastructure while benefiting from auto-scaling Spark clusters. GPU-enabled clusters support ML and
deep learning workloads (PyTorch, TensorFlow) alongside traditional batch analytics — all on the same
platform. MLflow, natively integrated, provides experiment tracking and model registry.

**Governance — Unity Catalog**: Provides a unified governance layer across all data assets: fine-grained
access control (column- and row-level), automated data lineage, data quality rules, and a searchable
data catalogue. This is critical for regulatory compliance and auditability.

**Visualisation — Apache Superset on Azure Container Apps**: An open-source BI layer deployed as a
container, avoiding SaaS BI costs and keeping dashboards within the IOC's own infrastructure.

**Data Format — Delta Lake**: ACID transactions, schema enforcement, and time-travel capabilities on
top of Parquet files in ADLS Gen2. The Medallion Architecture (Bronze → Silver → Gold) ensures data
quality improves progressively through each layer.

This architecture gives the IOC full data ownership, enterprise-grade governance, and a single platform
that scales from batch analytics to deep learning — without ceding control to any SaaS provider.

---

## Architecture Diagram

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        S1["CSV / API / IoT"]
    end

    subgraph Orchestration["Azure Data Factory"]
        ADF["ADF Pipelines<br/>(batch scheduling)"]
    end

    subgraph Storage["ADLS Gen2 — IOC Tenant"]
        B["Bronze<br/>Raw Parquet"]
        SV["Silver<br/>Clean Parquet"]
        G["Gold<br/>Delta Tables"]
    end

    subgraph Compute["Azure Databricks"]
        SPARK["PySpark<br/>Batch Jobs"]
        UC["Unity Catalog<br/>Governance · Lineage · ACL"]
        ML["MLflow + GPU Clusters<br/>ML / Deep Learning"]
    end

    subgraph BI["Visualisation"]
        SS["Apache Superset<br/>Azure Container Apps"]
    end

    S1 --> ADF
    ADF --> B
    B --> SPARK
    SPARK --> SV
    SV --> SPARK
    SPARK --> G
    G --> UC
    UC --> SS
    UC --> ML

    style Sources fill:#e8f4fd,stroke:#2196F3
    style Orchestration fill:#fff3e0,stroke:#FF9800
    style Storage fill:#e8f5e9,stroke:#4CAF50
    style Compute fill:#fce4ec,stroke:#E91E63
    style BI fill:#f3e5f5,stroke:#9C27B0
```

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
| Parquet files | Delta Lake format |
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
