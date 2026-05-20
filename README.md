# UnitFlow Analytics: Multi-Tenant Lakehouse Engine 🚜💨

UnitFlow Analytics is a cloud-scale, data lakehouse platform designed to ingest, process, and optimize high-volume multi-tenant activity streams. This repository showcases production-grade data engineering patterns for decoupled, cost-efficient data infrastructure on modern distributed stacks (AWS/Trino/Spark).

## 🏗️ System Architecture & Data Flow

┌───────────────────────┐
│ Raw Multi-Tenant SaaS │ (Streaming events generated via Python)
└───────────┬───────────┘
│
▼
┌───────────────────────┐
│  Bronze Layer (Raw)   │ (Append-only storage formatted as raw JSON Lines)
└───────────┬───────────┘
│
▼  [ Apache Spark Engine ]
│  - Aggregations & Text Standardization
│  - Programmatic Data Quality Assertions (pytest)
▼
┌───────────────────────┐
│   Gold Layer (Prod)   │ (Performance-optimized, compressed Parquet files)
└───────────┬───────────┘
│
▼  [ Dynamic Columnar Partitioning by Date ]
┌───────────────────────┐
│ Trino Query Platform  │ (Direct, federated high-speed SQL analytics)
└───────────────────────┘


The system separates computing power from storage by utilizing **Apache Spark** to pull messy, high-throughput JSON data from an ingestion stream, enforce business logic constraints, and write the output into highly compressed, date-partitioned **Parquet** formats. This ensures that downstream analytic operations via **Trino (Presto)** can selectively scan targeted files, dramatically reducing cloud compute runtime and cost.

---

### 📈 Architectural Design Patterns

* **The Medallion Pipeline:**
  * **Bronze Layer (`data/raw/`):** Low-cost, append-only storage capturing messy, semi-structured JSON Lines streaming data.
  * **Gold Layer (`data/gold/`):** High-performance, schema-enforced business-ready data compressed into Parquet formats and partitioned dynamically by date.
* **Distributed Compute Optimization:** Built using **PySpark DataFrames** instead of traditional single-node pandas, allowing operations to scale horizontally across server clusters (e.g., AWS EMR or Glue).
* **Cost-Efficient Querying:** Tailored specifically for federated query engines like **Trino/Presto**, enabling users to run complex analytical SQL directly over object storage without incurring massive warehouse compute overhead.

---

## 🛠️ Tech Stack & Ecosystem
* **Distributed Execution:** Apache Spark (PySpark)
* **Workflow Orchestration:** Apache Airflow (DAG Design)
* **Query Optimization:** Trino / Presto SQL Optimization
* **Infrastructure Context:** AWS (S3, Glue Catalog, EMR)
* **Programmatic Testing:** Pytest (Data Quality Framework)

---

## 🚦 Automated Data Quality & Governance
To ensure that corruption or anomalies in the streaming source don't break downstream business dashboards, the platform implements strict programmatic testing via `pytest`:
* **Schema Validation:** Verifies existence of required keys (`tenant_id`, `event_id`).
* **Value Boundary Invariants:** Asserts that transaction amounts are positive non-zero values before data promotion.

---

## 🚀 Getting Started (Local Development)

1. **Clone the repository and initialize your environment:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
Simulate high-throughput streaming data landing in Bronze:

Bash
python3 src/ingestion/activity_generator.py
Execute the Spark distributed engine to build the Gold tables:

Bash
python3 src/processing/lakehouse_builder.py
Verify the data lakehouse integrity using the validation suite:

Bash
pytest tests/test_lakehouse.py
