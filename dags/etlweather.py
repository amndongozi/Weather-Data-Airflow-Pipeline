# Import tools from Airflow and Python
#-------------------------------------
from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from airflow.utils.dates import days_ago
import requests

# Setting up variables
#---------------------
LATITUDE = '51.5074'
LONGITUDE = '-0.1278'
POSTGRES_CONN_ID = 'postgres_default'
API_URL = f"https://api.open-meteo.com/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"

# Set up basic rules for the pipeline
default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),  # When it should start running
}

# DAG Pipeline
#-------------
with DAG(
        dag_id='weather_etl_pipeline',
        default_args=default_args,
        schedule_interval='@daily',  # Pipeline runs once every day
        catchup=False  # This avoids running in past days
) as dag:
    # Task 1: Extract weather data from the internet
    @task(task_id='extract_weather_data')
    def extract_weather_data():
        """
        Retrieves live weather data from the Open-Meteo website.
        """
        response = requests.get(API_URL)
        # Stop if the internet request fails
        response.raise_for_status()
        # Send the weather data to the next step
        return response.json()


    # Task 2: Transforming weather data
    @task(task_id='transform_weather_data')
    def transform_weather_data(weather_data: dict):
        """
        Changes the raw data into a cleaner format.
        """
        current_weather = weather_data.get('current_weather', {})

        transformed_data = {
            'latitude': weather_data.get('latitude'),
            'longitude': weather_data.get('longitude'),
            'temperature': current_weather.get('temperature'),
            'windspeed': current_weather.get('windspeed'),
            'winddirection': current_weather.get('winddirection'),
            'weathercode': current_weather.get('weathercode'),
        }
        # Send cleaned-up data to the next step
        return transformed_data


    # Task 3: This task saves the data in the database
    @task(task_id='load_weather_data')
    def load_weather_data(transformed_data: dict):
        """
        Puts the cleaned-up weather data into a PostgreSQL database.
        """
        # Use a special Airflow tool to talk to the database
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        # Create a table in the database if it's not already there
        create_table_sql = """
            CREATE TABLE IF NOT EXISTS weather_data (
                latitude FLOAT,
                longitude FLOAT,
                temperature FLOAT,
                windspeed FLOAT,
                winddirection FLOAT,
                weathercode INT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """

        # Put the data into the table
        insert_data_sql = """
            INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode)
            VALUES (%s, %s, %s, %s, %s, %s);
        """

        # Run commands in the database
        pg_hook.run(create_table_sql)
        pg_hook.run(
            insert_data_sql,
            parameters=(
                transformed_data['latitude'],
                transformed_data['longitude'],
                transformed_data['temperature'],
                transformed_data['windspeed'],
                transformed_data['winddirection'],
                transformed_data['weathercode']
            )
        )

    # Process steps: get data, clean data, save data in database.
    extracted_data = extract_weather_data()
    transformed_data = transform_weather_data(extracted_data)
    load_weather_data(transformed_data)
