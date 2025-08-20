from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator, BigQueryCreateEmptyTableOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.models import Variable
from datetime import datetime
import tempfile
import csv
from google.cloud import bigquery
from google.oauth2 import service_account
import pandas as pd

def extract_gmix():
    hook = HttpHook(method='GET', http_conn_id='carbon_gmix_api')
    endpoint = 'generation'
    response = hook.run(endpoint)
    return response.json()

def extract_carbon():
    hook = HttpHook(method='GET', http_conn_id='carbon_intensity_api')
    endpoint = 'intensity'
    response = hook.run(endpoint)
    return response.json()

def transform_carbon_data(ti):
    gmix_response = ti.xcom_pull(task_ids = 'extract_gmix')
    intensity_response = ti.xcom_pull(task_ids = 'extract_carbon')
    gmix_dict = gmix_response['data']
    intensity_dict = intensity_response.get('data')[0].get('intensity')

    date = datetime.strptime(gmix_dict['from'], "%Y-%m-%dT%H:%MZ")
    gmix_dist = gmix_dict.get("generationmix", [])

    df = pd.DataFrame([{item['fuel']: item['perc'] for item in gmix_dist}]).add_suffix('_pct')
    df['date'] = date.isoformat()
    
    result = {}
    result.update(intensity_dict)
    result.update(df.to_dict(orient='records')[0])
    return result

def load_to_postgres(ti):
    transformed_data = ti.xcom_pull(task_ids = 'transform')
    pg_hook = PostgresHook(postgres_conn_id='airflow_pg')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS carbon_data_uk (
            forecast INT,
            actual INT,
            index VARCHAR(45),
            biomass_pct FLOAT,
            coal_pct FLOAT,
            imports_pct FLOAT,
            gas_pct FLOAT,
            nuclear_pct FLOAT,
            other_pct FLOAT,
            hydro_pct FLOAT,
            solar_pct FLOAT,
            wind_pct FLOAT,
            date TIMESTAMP
        );
    """)
    cursor.execute("""
        INSERT INTO carbon_data_uk (forecast, actual, index, biomass_pct, coal_pct, imports_pct, gas_pct, nuclear_pct, other_pct, hydro_pct, solar_pct, wind_pct, date)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            transformed_data.get('forecast', 0),
            transformed_data.get('actual', 0),
            transformed_data.get('index', 0),
            transformed_data.get('biomass_pct', 0),
            transformed_data.get('coal_pct', 0),
            transformed_data.get('imports_pct', 0),
            transformed_data.get('gas_pct', 0),
            transformed_data.get('nuclear_pct', 0),
            transformed_data.get('other_pct', 0),
            transformed_data.get('hydro_pct', 0),
            transformed_data.get('solar_pct', 0),
            transformed_data.get('wind_pct', 0),
            transformed_data.get('date', None)
        ))
    conn.commit()
    cursor.close()


def load_to_bigquery(ti):
    
    transformed_data = ti.xcom_pull(task_ids='transform')
    
    """ 
    Create BigQuery Service Account with admin permissions
    Download the JSON Key file and set it as an Airflow Variable in the UI titled 'gcp_service_account_key' 
    Create credentials and BQ client
    """
    key_dict = Variable.get("gcp_service_account_key", deserialize_json=True)
    credentials = service_account.Credentials.from_service_account_info(key_dict)
    client = bigquery.Client(credentials=credentials, project='carbon-data-469204')
    
    """
    Free tier GCP Account does not allow streaming inserts, so a workaround is to create temporary csv files
    and load them into BQ project
    """
    with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False, newline='') as temp_file:
        columns = ['forecast', 'actual', 'index', 'biomass_pct', 'coal_pct', 'imports_pct', 'gas_pct', 'nuclear_pct', 'other_pct', 'hydro_pct', 'solar_pct', 'wind_pct', 'date']
        writer = csv.DictWriter(temp_file, fieldnames=columns)
        writer.writeheader()
        writer.writerow(transformed_data) # Write transformed data in CSV
        temp_file_path = temp_file.name
    
    # Configure load job for CSV
    table_id = "carbon-data-469204.carbon_analytics.carbon_data_uk"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        autodetect=False,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        schema=[
            bigquery.SchemaField("forecast", "INTEGER"),
            bigquery.SchemaField("actual", "INTEGER"),
            bigquery.SchemaField("index", "STRING"),
            bigquery.SchemaField("biomass_pct", "FLOAT"),
            bigquery.SchemaField("coal_pct", "FLOAT"),
            bigquery.SchemaField("imports_pct", "FLOAT"),
            bigquery.SchemaField("gas_pct", "FLOAT"),
            bigquery.SchemaField("nuclear_pct", "FLOAT"),
            bigquery.SchemaField("other_pct", "FLOAT"),
            bigquery.SchemaField("hydro_pct", "FLOAT"),
            bigquery.SchemaField("solar_pct", "FLOAT"),
            bigquery.SchemaField("wind_pct", "FLOAT"),
            bigquery.SchemaField("date", "TIMESTAMP")
        ]
    )
    
    # Load CSV file to BigQuery (FREE!)
    with open(temp_file_path, 'rb') as source_file:
        load_job = client.load_table_from_file(
            source_file, 
            table_id, 
            job_config=job_config
        )
    
    # Wait for job to complete
    load_job.result()
    
    # Clean up temp file
    import os
    os.unlink(temp_file_path)

BIGQUERY_TABLE_SCHEMA = [
    {"name": "forecast", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "actual", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "index", "type": "STRING", "mode": "NULLABLE"},
    {"name": "biomass_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "coal_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "imports_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "gas_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "nuclear_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "other_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "hydro_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "solar_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "wind_pct", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "date", "type": "TIMESTAMP", "mode": "NULLABLE"},
]

with DAG(
    dag_id = 'carbon_etl_pipeline',
    start_date = datetime(2025, 1, 1),
    schedule_interval = '@hourly',
    catchup = False,
) as dag:

    create_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id='create_bigquery_dataset',
        dataset_id='carbon_analytics',
        project_id='carbon-data-469204', 
        gcp_conn_id='google_cloud_default',
        exists_ok=True,
    )

    create_table = BigQueryCreateEmptyTableOperator(
        task_id='create_bigquery_table',
        dataset_id='carbon_analytics',
        table_id='carbon_data_uk',
        project_id='carbon-data-469204',  
        schema_fields=BIGQUERY_TABLE_SCHEMA,
        gcp_conn_id='google_cloud_default',
        exists_ok=True,
    )

    extract_gmix_task = PythonOperator(
        task_id='extract_gmix',
        python_callable=extract_gmix
    )
    
    extract_carbon_task = PythonOperator(
        task_id='extract_carbon',
        python_callable=extract_carbon
    )

    transform = PythonOperator(
        task_id = 'transform',
        python_callable = transform_carbon_data
    )

    load_postgres = PythonOperator(
        task_id = 'load',
        python_callable = load_to_postgres
    )

    load_bigquery = PythonOperator(
        task_id='load_bigquery',
        python_callable=load_to_bigquery
    )

    create_dataset >> create_table
    [extract_gmix_task, extract_carbon_task] >> transform >> [load_postgres, load_bigquery]
    create_table >> load_bigquery
