# FDA Medical Device Pharmacovigilance Lakehouse (Microsoft Fabric)

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-OneLake%20%7C%20Direct%20Lake-0078D4?style=flat-square&logo=microsoft)
![PySpark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?style=flat-square&logo=apachespark)
![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Parquet-00ADD8?style=flat-square)
![Power BI](https://img.shields.io/badge/BI-Power%20BI-F2C811?style=flat-square&logo=powerbi)
![Domain](https://img.shields.io/badge/Domain-U.S.%20Pharma%20%26%20MedTech%20(FDA%20MAUDE)-0F2C59?style=flat-square)

An end-to-end enterprise **Medallion Architecture** data engineering and clinical analytics solution built in **Microsoft Fabric**. This project ingests, parses, and models real-world post-market surveillance reports from the **U.S. Food and Drug Administration (FDA) MAUDE** database to detect failure modes and patient safety signals across drug-delivery medical devices (insulin pumps and infusion systems).

---

## Business Problem & Regulatory Context

Under **FDA 21 CFR Part 803**, medical device manufacturers and healthcare facilities must submit Medical Device Reports (MDRs) for device-related deaths, serious injuries, and malfunctions. However, raw regulatory payloads present major analytical bottlenecks:
* **Deeply Nested JSON Payloads:** Multi-level nested arrays (`device`, `patient`, `mdr_text`) exceed hundreds of megabytes per quarterly partition.
* **Unstructured Clinical Narratives:** Root-cause failure details are buried inside free-text physician and patient descriptions (`mdr_text`).
* **Data Duplication & Latency:** Legacy BI workflows rely on scheduled data imports that duplicate storage and delay safety signal detection.

---

## Key Analytical Insights

Analyzing **7,445 filtered adverse event reports** for insulin pumps and infusion devices revealed critical post-market safety patterns:

| Failure Mode Category | Primary Outcome Driver | Clinical & Operational Impact |
| :--- | :--- | :--- |
| **Occlusion / Delivery** | **Serious Injuries (280) & Deaths (5)** | Leading cause of severe patient harm due to interrupted insulin/drug delivery. |
| **Software / Alarm** | **Technical Malfunctions (1,528)** | Highest overall alert volume, driving device replacements and support burden. |
| **Battery / Power & Physical Leakage** | **Secondary Malfunctions** | Hardware degradation and reservoir/cartridge integrity issues. |
| **Overall Clinical Severity Rate** | **14.92% (1,111 Serious Events)** | Proportion of total reports resulting in FDA-classified `Injury` or `Death`. |

---

## Enterprise Architecture (Medallion + Direct Lake)

```text
+-----------------------+      +-------------------------------------------------------+
|   openFDA REST API    |      |              Microsoft Fabric (OneLake)               |
|  (MAUDE JSON .zip)    | ---> |                                                       |
+-----------------------+      |  [Bronze Layer]                                       |
                               |   Files/bronze/maude/*.json.zip (Immutable Raw)       |
                               |          |                                            |
                               |          v  (PySpark + /tmp Local Decompression)      |
                               |  [Silver Layer]                                       |
                               |   silver_maude_devices (Delta Parquet)                |
                               |          |                                            |
                               |          v  (Clinical NLP Regex + Star Schema)        |
                               |  [Gold Layer]                                         |
                               |   gold_dim_device  <--(1:*)--> gold_fact_adverse_events|
                               |          |                                            |
                               +----------|--------------------------------------------+
                                          |  (Zero-Copy Direct Lake Mode)
                                          v
                               +-------------------------------------------------------+
                               |          Power BI Semantic Model & Dashboard          |
                               |   DAX KPIs | Root-Cause Breakdown | Narrative Audit   |
                               +-------------------------------------------------------+
```

### Architectural Highlights
1. **Bronze Layer (Raw Auditability):** Stores immutable, compressed openFDA JSON partitions in OneLake (`Files/bronze/maude/`) to preserve original source records in alignment with **FDA 21 CFR Part 11 / ALCOA+** data integrity principles.
2. **Silver Layer (Memory-Safe PySpark Ingestion):** Decompresses large `.json.zip` archives in local driver storage (`/tmp`) to eliminate OneLake I/O overhead, filters target drug-delivery devices (`infusion pump`, `insulin pen`), and writes a cleansed **Delta Parquet** table (`silver_maude_devices`).
3. **Gold Layer (Clinical NLP & Star Schema):** Extracts unstructured clinical narratives (`mdr_text`), classifies root-cause failure modes via domain-tuned regular expressions, and models a normalized **Star Schema** (`gold_dim_device` and `gold_fact_adverse_events`).
4. **Semantic & BI Layer (Direct Lake):** Connects Power BI directly to V-Order optimized Gold Delta files via **Direct Lake**—achieving sub-second query performance with zero data duplication.

---

## Repository Structure

```text
fda-maude-pharmacovigilance-fabric/
├── README.md                          # Project overview, architecture & setup instructions
├── notebooks/
│   ├── 01_bronze_openfda_ingestion.py # Automated openFDA manifest downloader to OneLake
│   ├── 02_silver_maude_parsing.py     # Local /tmp decompression & Silver Delta persistence
│   └── 03_gold_clinical_nlp_star.py   # mdr_text NLP classification & Gold Star Schema
├── semantic_model/
│   └── dax_measures.dax               # Total Reports, Serious Events & Severity Rate %
└── docs/
    ├── architecture_diagram.png       # Medallion -> Direct Lake -> Power BI workflow
    └── dashboard_preview.png          # Executive Power BI report screenshot
```

---

## Core Implementation Snippets

### 1. Gold Layer Clinical NLP & Star Schema (`PySpark`)

```python
from pyspark.sql.functions import to_date, col, monotonically_increasing_id, when, lower

df_enriched = df_silver.join(df_narratives, on="report_id", how="left") \
    .withColumn("event_date", to_date(col("date_received"), "yyyyMMdd")) \
    .withColumn("failure_category", 
        when(lower(col("narrative_text")).rlike("battery|power|charge"), "Battery / Power")
        .when(lower(col("narrative_text")).rlike("occlusion|block|flow|deliver"), "Occlusion / Delivery")
        .when(lower(col("narrative_text")).rlike("crack|leak|break|cartridge|reservoir"), "Physical / Leakage")
        .when(lower(col("narrative_text")).rlike("alarm|error|screen|software|bluetooth"), "Software / Alarm")
        .otherwise("Other / Unspecified")
    )
```

### 2. Pharmacovigilance Semantic KPIs (`DAX`)

```dax
Total Reports = COUNT(gold_fact_adverse_events[report_id])

Serious Events = 
CALCULATE(
    COUNT(gold_fact_adverse_events[report_id]),
    gold_fact_adverse_events[event_type] IN {"Injury", "Death"}
)

Severity Rate % = DIVIDE([Serious Events], [Total Reports], 0)
```

---

## How to Reproduce in Microsoft Fabric

1. **Provision Workspace & Lakehouse:** Create a Fabric-enabled workspace and a Lakehouse named `fdafarma`. Create the subfolder `Files/bronze/maude`.
2. **Ingest Data:** Run `01_bronze_openfda_ingestion.py` (or upload a partition from [openFDA Device Event Downloads](https://open.fda.gov/apis/device/event/download/)) into `Files/bronze/maude/`.
3. **Run ETL Notebooks:** Execute `02_silver_maude_parsing.py` followed by `03_gold_clinical_nlp_star.py` attached to `fdafarma`.
4. **Build Direct Lake Semantic Model:** Create a new semantic model from `fdafarma` selecting `gold_dim_device` and `gold_fact_adverse_events`, link them via `device_key` (`1:*`), and add the three DAX measures.
5. **Explore Power BI Dashboard:** Create a report with top-level KPI cards, a stacked bar chart (`failure_category` by `event_type`), a Top-5 `brand_name` bar chart, and an interactive clinical narrative audit table.

---

## Future Production Enhancements

* **Orchestration:** Schedule weekly automated ingestion via **Fabric Data Factory Pipelines** synchronized with the FDA's weekly MAUDE release cycle using incremental Delta `MERGE` upserts.
* **Predictive Machine Learning:** Train a binary classification model using **Fabric Data Science & MLflow** to predict the probability of serious injury (`Injury/Death`) from early device malfunction narratives.
* **Data Governance:** Integrate **Microsoft Purview** for automated data lineage tracking and sensitivity labeling.

---

*Data Source: U.S. Food and Drug Administration (FDA) openFDA Device Adverse Event API (`https://api.fda.gov/device/event.json`). This project uses public regulatory data for educational and analytical portfolio demonstration purposes.*
