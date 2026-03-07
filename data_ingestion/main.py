import requests
import pandas as pd
from google.cloud import bigquery
import os

# CLASE 1: Para descargar de la API
class APIDownloader:
    def __init__(self, latitude, longitude):
        self.base_url = "https://api.open-meteo.com/v1/forecast"
        self.params = {
            "latitude": latitude,
            "longitude": longitude,
            "hourly": "temperature_2m,relative_humidity_2m",
            "past_days": 5  # Esto nos asegura más de 100 registros horarios
        }

    def fetch_weather_data(self):
        print("Descargando datos de Open-Meteo...")
        response = requests.get(self.base_url, params=self.params)
        response.raise_for_status()
        data = response.json()
        
        # Convertimos el JSON anidado de Open-Meteo en una lista de diccionarios (filas)
        hourly_data = data['hourly']
        records = []
        # Solo tomamos los primeros 100 para cumplir el requisito exacto
        for i in range(100):
            records.append({
                "timestamp": hourly_data['time'][i],
                "temperature": hourly_data['temperature_2m'][i],
                "humidity": hourly_data['relative_humidity_2m'][i],
                "city": "Madrid" # O la ciudad que elijas
            })
        return records

# CLASE 2: Para subir a BigQuery
class BigQueryUploader:
    def __init__(self, project_id, dataset_id, table_id):
        # El cliente busca automáticamente la variable GOOGLE_APPLICATION_CREDENTIALS
        self.client = bigquery.Client(project=project_id)
        self.table_path = f"{project_id}.{dataset_id}.{table_id}"

    def upload(self, data):
        print(f"Subiendo {len(data)} registros a BigQuery...")
        df = pd.DataFrame(data)
        
        # Configuramos la carga: WRITE_TRUNCATE para sobrescribir si ya existe
        job_config = bigquery.LoadJobConfig(
            write_disposition="WRITE_TRUNCATE",
        )
        
        job = self.client.load_table_from_dataframe(df, self.table_path, job_config=job_config)
        job.result()  # Espera a que termine
        print(f"¡Éxito! Datos cargados en {self.table_path}")

# --- EJECUCIÓN DEL SCRIPT ---
if __name__ == "__main__":
    # 1. Configuración (Cambia esto por tus datos de GCP)
    PROJECT = "genial-wonder-295516"
    DATASET = "SANDBOX_meteo"
    TABLE = "bronze_weather"
    
    # 2. Instanciar clases
    downloader = APIDownloader(latitude=40.41, longitude=-3.70) # Madrid
    uploader = BigQueryUploader(PROJECT, DATASET, TABLE)
    
    # 3. Flujo
    datos = downloader.fetch_weather_data()
    uploader.upload(datos)