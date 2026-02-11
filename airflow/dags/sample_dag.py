from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import requests
import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import create_engine

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# need to use NYC yellow taxi trip records
# need to download january 2022 data
# need to delete nulls and load data into staging table in postgres

############
# full transparency: i'm not very familiar with airflow so I'm relying a bit on github copilot for the DAG structure
# i'm sure there is a better way to structure this code, but my goal is to get something working and onto the SQL step
############

# download data
def download_data():
    '''function to download data from URL, load parquet file, and print basic info'''
    url = 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2022-01.parquet'
    response = requests.get(url)
    with open('/tmp/yellow_tripdata_2022-01.parquet', 'wb') as f:
        f.write(response.content)
    print("Data downloaded successfully!")
    
    # pandas to read/preprocess
    print("Loading parquet file with pandas...")
    df = pd.read_parquet('/tmp/yellow_tripdata_2022-01.parquet')
    
    # check for nulls in important columns
    null_counts = df[['passenger_count', 'trip_distance', 'total_amount']]
    print("Null counts in important columns:")
    print(null_counts.isnull().sum())
    
    # drop nulls
    df = df.dropna(subset=['passenger_count', 'trip_distance', 'total_amount'])
    print(f"Data after dropping nulls: {len(df):,} rows")
    
    # check all dates are in january 2022
    df['tpep_pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
    df['tpep_dropoff_datetime'] = pd.to_datetime(df['tpep_dropoff_datetime'])
    print("Date range in data:")
    print(f"Pickup datetime: {df['tpep_pickup_datetime'].min()} to {df['tpep_pickup_datetime'].max()}")
    print(f"Dropoff datetime: {df['tpep_dropoff_datetime'].min()} to {df['tpep_dropoff_datetime'].max()}")

    # drop rides ending after january 2022
    df = df[df['tpep_dropoff_datetime'] < '2022-02-01']
    print(f"Data after filtering dropoffs after Jan 2022: {len(df):,} rows")

    # postgres connection not working and no further time to debug, will use pandas to create views required
    df.to_parquet('/tmp/staging_yellow_taxi.parquet', index=False)

    # create df for unique pickup and dropoff locations
    unique_pickup_df = df[['PULocationID']].drop_duplicates()
    unique_dropoff_df = df[['DOLocationID']].drop_duplicates()
    unique_pickup_df.to_parquet('/tmp/unique_pickup_locations.parquet', index=False)
    unique_dropoff_df.to_parquet('/tmp/unique_dropoff_locations.parquet', index=False)
    print("Unique pickup and dropoff location data saved to parquet files.")
    print("number of unique pickup locations:", len(unique_pickup_df))
    print("number of unique dropoff locations:", len(unique_dropoff_df))

    # create df for fact table with trip metrics
    fact_df = df[['tpep_pickup_datetime', 'tpep_dropoff_datetime', 'passenger_count', 'trip_distance', 'total_amount']]
    fact_df.to_parquet('/tmp/fact_yellow_taxi.parquet', index=False)
    print("Fact table data saved to parquet file.")
    print("number of rows in fact table:", len(fact_df))
    print("Sample rows from fact table:")
    print(fact_df.head())

# 

# simple task to print date
def print_date():
    print(f"Current date: {datetime.now()}")
    return datetime.now()






with DAG(
    'sample_assessment_dag',
    default_args=default_args,
    description='A simple sample DAG for assessment preparation',
    schedule_interval=timedelta(days=1),
    catchup=False,
    tags=['sample', 'assessment'],
) as dag:

    start_task = BashOperator(
        task_id='start',
        bash_command='echo "Starting DAG execution"',
    )

    # download data task
    download_task = PythonOperator(
        task_id='download_data',
        python_callable=download_data,
    )
    # # simple task to print current date
    # date_task = BashOperator(
    #     task_id='print_date',
    #     bash_command='date',
    # )

    end_task = BashOperator(
        task_id='end',
        bash_command='echo "DAG execution completed"',
    )

    start_task >> download_task >> end_task
