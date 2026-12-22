# Automated Data Cleaning Pipeline

This project provides a scripted pipeline for cleaning, transforming, and analyzing COVID-19 data using Python. It includes integration with Power BI for advanced visualization.

## 📌 Overview

The goal of this project is to:

- Automatically clean and preprocess raw COVID-19 data (from source : Johns Hopkins COVID‑19 Time Series).
- Handle missing values, standardize column names, and transform key fields.
- Generate derived metrics such as Case Fatality Ratio (CFR).
- Load the cleaned data into a format ready for business intelligence tools like Power BI.
- Produce insightful visualizations of global and country-level COVID-19 trends.

 ## 🧰 Technologies Used

- **Python**
- **Power BI** for dashboarding
- **Git** & **GitHub** for version control
- **Jupyter Notebooks / Scripts** for automation

## 🗃️ Data Source

The dataset used is based on:
- **Johns Hopkins COVID‑19 Time Series** COVID-19 dataset.
- Last update included: `09/03/2023`.

## Pipeline architecture

```mermaid
flowchart LR
    A[Raw COVID-19 data] --> B[Data cleaning]
    B --> C[Transformation]
    C --> D[Derived metrics]
    D --> E[BI-ready datasets]
    E --> F[Power BI]
```

## Engineering objectives

- Standardize raw time-series data.
- Handle missing values and inconsistent formats.
- Generate derived epidemiological indicators.
- Prepare structured datasets for analytical reporting.

## Dataset scope

This project uses historical Johns Hopkins COVID-19 data. It is a data engineering demonstration, not a live epidemiological monitoring service.

## Run it

```bash
cd etl-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python src/extract.py        # download the latest raw files
python -m src.transform      # writes data/processed/covid_global_cleaned.csv
```

`src/load.py` optionally loads the result into a local PostgreSQL database named `covid_data`. The Power BI report is `CFR_Covid.pbix`.
