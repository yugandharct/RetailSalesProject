# 🛒 Retail Sales ETL & Analytics Pipeline (Bronze → Silver → Gold)

A small but **enterprise-style** Retail Sales project built with **Python + PySpark**, showing how to move data from raw CSV files into curated **analytics-ready tables** using a layered **Bronze → Silver → Gold** architecture.

This repo is designed as a **portfolio project** to demonstrate practical data engineering skills: ingestion, cleansing, joins, and sales aggregations.

---

## 🔧 Tech Stack

- **Language**: Python 3.x  
- **Processing**: PySpark  
- **Execution**: Local Spark / GCP Dataproc-compatible  
- **Storage Format**: CSV (input), Parquet/Delta/CSV (output – depending on how you save)  
- **Domain**: Retail customers, products, and sales transactions  


---

## 📂 Project Structure

```bash
.
├── data/
│   ├── customer.csv        # Customer master data
│   ├── products.csv        # Product catalog
│   └── sales_data.csv      # Sales transactions
├── dataproc/
│   ├── bronze_ingest.py    # Raw → Bronze layer
│   ├── silver_ingest.py    # Bronze → Silver layer
│   └── gold_ingest.py      # Silver → Gold layer2
└── README.md


Raw CSVs (data/)
   |
   v
[ Bronze Layer ]   - Raw but structured
   |
   v
[ Silver Layer ]   - Cleaned, validated, conformed
   |
   v
[  Gold Layer  ]   - Aggregated, analytics-ready sales tables
