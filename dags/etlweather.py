from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime

# Constants
LATITUDE = "51.5074"
LONGITUDE = "-0.1278"

POSTGRES_CONN_ID = "postgres_default"
API_CONN_ID = "open_meteo_api"

with DAG(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["weather", "etl"],
) as dag:

    @task()
    def extract_weather_data():
        """Extract weather data from Open-Meteo API using Airflow Connection."""

        http_hook = HttpHook(
            http_conn_id=API_CONN_ID,
            method="GET"
        )

        endpoint = (
            f"/v1/forecast?"
            f"latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"
        )

        response = http_hook.run(endpoint)

        if response.status_code != 200:
            raise Exception(
                f"Failed to fetch weather data: {response.status_code}"
            )

        return response.json()

    @task()
    def transform_weather_data(weather_data):
        """Transform the extracted weather data."""
        current_weather = weather_data["current_weather"]

        return {
            "latitude": float(LATITUDE),
            "longitude": float(LONGITUDE),
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"],
        }

    @task()
    def load_weather_data(transformed_data):
        """Load transformed data into PostgreSQL."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS weather_data (
                        latitude FLOAT,
                        longitude FLOAT,
                        temperature FLOAT,
                        windspeed FLOAT,
                        winddirection FLOAT,
                        weathercode INT,
                        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    );
                """)

                cursor.execute("""
                    INSERT INTO weather_data (
                        latitude,
                        longitude,
                        temperature,
                        windspeed,
                        winddirection,
                        weathercode
                    )
                    VALUES (%s, %s, %s, %s, %s, %s);
                """, (
                    transformed_data["latitude"],
                    transformed_data["longitude"],
                    transformed_data["temperature"],
                    transformed_data["windspeed"],
                    transformed_data["winddirection"],
                    transformed_data["weathercode"],
                ))

    # DAG dependencies
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)
