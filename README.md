# Citian Data Assessment - Sr. Data Engineer

The goal of this assignment was to use Airflow for data ETL, load into postgres db, and use that to write analytical queries. I ran into some issues with my airflow DAG and postgres connection, so I wasn't able to showcase my SQL skills as I had hoped. In the interest of showing _something_, I created a couple of tables using Pandas within my DAG to show unique pickup/dropoff locations and a fact table with trip metrics (DAG output shown below)

This repository contains all Airflow, Postgres, and DBT artifacts from my initial setup. It should be possible to replicate what I've done by spinning up the docker images included.

```[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Data downloaded successfully!
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Loading parquet file with pandas...
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Null counts in important columns:
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - passenger_count    71503
trip_distance          0
total_amount           0
dtype: int64
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Data after dropping nulls: 2,392,428 rows
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Date range in data:
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Pickup datetime: 2008-12-31 22:23:09 to 2022-05-18 20:41:57
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Dropoff datetime: 2008-12-31 23:06:56 to 2022-05-18 20:47:45
[2026-02-11, 22:02:44 UTC] {logging_mixin.py:190} INFO - Data after filtering dropoffs after Jan 2022: 2,391,913 rows
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO - Unique pickup and dropoff location data saved to parquet files.
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO - number of unique pickup locations: 256
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO - number of unique dropoff locations: 261
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO - Fact table data saved to parquet file.
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO - number of rows in fact table: 2391913
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO - Sample rows from fact table:
[2026-02-11, 22:02:45 UTC] {logging_mixin.py:190} INFO -   tpep_pickup_datetime tpep_dropoff_datetime  ...  trip_distance  total_amount
0  2022-01-01 00:35:40   2022-01-01 00:53:29  ...           3.80         21.95
1  2022-01-01 00:33:43   2022-01-01 00:42:07  ...           2.10         13.30
2  2022-01-01 00:53:21   2022-01-01 01:02:19  ...           0.97         10.56
3  2022-01-01 00:25:21   2022-01-01 00:35:23  ...           1.09         11.80
4  2022-01-01 00:36:48   2022-01-01 01:14:20  ...           4.30         30.30
[5 rows x 5 columns]```