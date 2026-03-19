# 🍀 End-to-end Carbon Intensity ETL Pipeline with Airflow & Docker

This project builds an **ETL pipeline** with Apache Airflow to collect **UK Carbon Intensity** data from the [Official Carbon Intensity API](https://carbon-intensity.github.io/api-definitions/#carbon-intensity-api-v2-0-0) developed by the National Energy System Operator, transform it and load it into a PostgreSQL and Google BigQuery database. 

The pipeline runs in **Docker** containers, orchestrated via `docker-compose`. 
The processed data powers a **Looker Studio dashboard** for real-time insights. 

---

## ⭐️ Features

- **Extract**: 
    - Fetch current and forecasted carbon intensity data on an hourly basis.
    - Retrieve hourly generation mix data to understand the breakdown of different energy sources in powering electricity generation.
- **Transform**: Clean and structure data with pandas.
- **Load**: Persist data into BigQuery project table for querying via batch processing. Data is also available for querying from PostgreSQL via pgAdmin.
- **Visualize**: Analyse trends and derive real-time insights through a connection with Looker Studio.

## 🎯 Getting Started

### Prerequisites
- Docker
- Google Cloud credentials (service account key with admin access to BigQuery project)

### Installation

```bash
# Clone repo
git clone https://github.com/trashmitiff/Carbon-Intensity-ETL.git
cd Carbon-Intensity-ETL

# Python Example
pip install -r requirements.txt

# Start Airflow & services
docker-compose up -d
```

## 📊 Dashboard
<img width="1395" height="975" alt="carbon_etl" src="https://github.com/user-attachments/assets/466d5be0-d638-4a4a-ab3b-168dbe20fd32" />

- Actual vs Forecasted trendline comparison
- Trend analysis of different energy sources - customise view with interactive filter
- Granular table to monitor latest Carbon Intensity scores

## Acknowledgements
- Carbon Intensity API by the National Energy System Operator
- Apache Airflow
- Docker
- Google BigQuery
- pgAdmin
- Looker Studio
