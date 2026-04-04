# Olympic Data Pipeline

A batch data pipeline built for the International Olympic Committee (IOC) analytics platform case study.

Implements a **Medallion Architecture (Bronze → Silver → Gold)** locally in Python, mirroring the proposed production stack on **Azure + Databricks**.

## Architecture Diagram

![Architecture](diagrams/architecture.drawio.svg)

> Editable version: [architecture.drawio](diagrams/architecture.drawio)

> **Note:** Databricks Workflows orquestra as transformações. ADF permanece disponível como
> conector para ingestão de fontes externas (APIs REST, SFTP, bases relacionais) se necessário.

---
Architecture Justification: A Sovereign Lakehouse for the IOC

The proposed platform is built on a fully-owned Microsoft Azure PaaS ecosystem, ensuring total digital sovereignty. Unlike opaque SaaS solutions, every byte of IOC data remains within the IOC’s tenant, processed by Azure Databricks and stored in open-standard Delta/Parquet formats. This eliminates vendor lock-in and ensures the Committee retains 100% control over its historical assets.

Data integrity is guaranteed through a Medallion Architecture. Raw telemetry and event data are preserved in the Bronze layer, refined and validated in Silver, and transformed into high-performance Star Schemas in Gold. This layered approach, supported by SCD (Slowly Changing Dimensions), allows for precise historical tracking of athlete and NOC performance over decades.

The platform unifies BI and AI on a single engine. From standard batch reporting to GPU-accelerated Deep Learning for biomechanical analysis, the environment scales elastically. Integrated MLflow ensures rigorous experiment tracking, while Apache Superset on Azure Container Apps provides enterprise-grade visualization without recurring SaaS licensing overhead.

Governance is native, not an afterthought. Unity Catalog provides a unified interface for fine-grained access control, automated data lineage, and audit logs. This ensures compliance with global data regulations while providing a "Single Source of Truth" that is transparent, secure, and ready for the future of Olympic intelligence.
## Architecture Justification: A Sovereign Lakehouse for the IOC

The proposed platform is built on a **fully-owned Microsoft Azure PaaS ecosystem**, ensuring total digital sovereignty. Unlike opaque SaaS solutions, every byte of IOC data remains within the IOC’s tenant, processed by **Azure Databricks** and stored in open-standard Delta/Parquet formats. This eliminates vendor lock-in and ensures the Committee retains 100% control over its historical assets.

Data integrity is guaranteed through a **Medallion Architecture**. Raw telemetry and event data are preserved in the Bronze layer, refined and validated in Silver, and transformed into high-performance Star Schemas in Gold. This layered approach, supported by **SCD (Slowly Changing Dimensions)**, allows for precise historical tracking of athlete and NOC performance over decades.

The platform unifies BI and AI on a single engine. From standard batch reporting to **GPU-accelerated Deep Learning** for biomechanical analysis, the environment scales elastically. Integrated **MLflow** ensures rigorous experiment tracking, while **Apache Superset** on Azure Container Apps provides enterprise-grade visualization without recurring SaaS licensing overhead.

Governance is native, not an afterthought. **Unity Catalog** provides a unified interface for fine-grained access control, automated data lineage, and audit logs. This ensures compliance with global data regulations while providing a "Single Source of Truth" that is transparent, secure, and ready for the future of Olympic intelligence.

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
├── tests/
│   └── test_scd2.py       # Unit tests for SCD Type 2 logic
├── diagrams/
│   └── architecture.drawio # Architecture diagram (draw.io)
├── main.py                # Pipeline entry point
├── pyproject.toml         # Project metadata + mypy strict config
├── requirements.txt       # Python dependencies
└── README.md
```

---

## Setup & Run

```bash
# 1. Install in editable mode (includes dependencies)
pip install -e ".[dev]"

# 2. Place source CSVs one level above the project folder:
#    ../athlete_events.csv
#    ../noc_regions.csv

# 3. Run the pipeline
python main.py

# 4. Type check
mypy pipeline/ main.py

# 5. Run tests
pytest tests/ -v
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

## Tests

9 unit tests validate the SCD Type 2 logic in `dim_athlete`, independent of pipeline execution (no CSVs or disk I/O required):

| Test Class | Scenario | Tests |
|---|---|---|
| `TestSCD2SingleNOC` | Athlete who never changed nationality | Single row, `is_current=True`, `valid_to=None` |
| `TestSCD2NOCChange` | Nationality change (e.g. URS → RUS) | Two rows, old record closed (`valid_to` set), new record current |
| `TestSCD2Bounceback` | Return to original NOC (A → B → A) | Three rows, only the last is `is_current=True` |
| `TestSCD2SurrogateKeys` | Surrogate key integrity | Keys are unique and sequential across athletes |

```bash
pytest tests/ -v
# ========================= 9 passed =========================
```

---

## Dependencies

| Package | Version | Purpose |
|---|---|---|
| `pandas` | ≥ 2.0 | Data processing |
| `pyarrow` | ≥ 14.0 | Parquet read/write |
| `mypy` | ≥ 1.8 | Static type checking |
| `pytest` | ≥ 8.0 | Unit testing |
