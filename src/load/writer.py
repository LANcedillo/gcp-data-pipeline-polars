from abc import ABC, abstractmethod
from asyncio import exceptions
from google.cloud import bigquery, storage
import io
import polars as pl

# Interfaz base
class LoadStrategy(ABC):
    @abstractmethod
    def load(self, df: pl.DataFrame, destination: str):
        pass

# Estrategia 1: Carga Directa a BigQuery
class BigQueryDirectStrategy(LoadStrategy):
    def __init__(self, project_id: str, dataset_id: str, region: str = "us-west1"):
        self.client = bigquery.Client(project=project_id, location=region)
        self.dataset_id = dataset_id

    def load(self, df: pl.DataFrame, destination: str):
        table_id = f"{self.client.project}.{self.dataset_id}.{table_name}"
        total_rows = df.height
        num_batches = math.ceil(total_rows / batch_size)
        
        print(f"📦 Iniciando carga por lotes: {total_rows} registros en {num_batches} batches.")
        dead_letter_queue = [] 
        for i in range(num_batches):
            start = i * batch_size
            end = min((i + 1) * batch_size, total_rows)
            
            batch_df = df.slice(start, end - start)
            disposition = "WRITE_TRUNCATE" if i == 0 else "WRITE_APPEND"
            
            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=disposition,
                time_partitioning=bigquery.TimePartitioning(field="partition_date")
            )

            try:
                print(f"🚀 Enviando batch {i+1}/{num_batches} (Registros {start} a {end})...")
                
                # Convertimos a Arrow -> Pandas para el envío
                arrow_table = batch_df.to_arrow()
                
                print(f"Cargando {df.height} filas directamente a BigQuery: {destination}")
                job = self.client.load_table_from_dataframe(
                    arrow_table.to_pandas(),
                    table_id,
                    job_config=job_config
                )
                
                job.result()
                print(f"✅ Batch {i+1} cargado.")

            except exceptions.GoogleAPIError as e:
                print(f"❌ Error en batch {i+1}: {e}")
                dead_letter_queue.append(str(e))
                raise 

        print(f"✨ Carga total completada exitosamente en {table_id}")

# Estrategia 2: Carga a Local (Para debugear sin internet)
class LocalParquet(LoadStrategy):
    def load(self, df: pl.DataFrame, destination: str):
        path = f"./debug_{destination}.parquet"
        df.write_parquet(path)
        print(f"Archivo de depuración guardado en: {path}")

# Estrategia 3: Carga a Cloud Storage (Para debugear sin internet)
class GCSLoadStrategy(LoadStrategy):
    def __init__(self, project_id: str, bucket_name: str, region: str = "us-west1"):
        self.storage_client = storage.Client(project=project_id)
        self.bucket_name = bucket_name

    def load(self, df: pl.DataFrame, destination: str):
        bucket = self.storage_client.bucket(self.bucket_name)
        blob = bucket.blob(f"staging/{destination}.parquet")
        
        print(f"📦 Subiendo a GCS: gs://{self.bucket_name}/staging/{destination}.parquet")
        
        # Convertimos a Parquet en memoria para evitar el 503 de la API de BQ
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        buffer.seek(0)
        
        blob.upload_from_file(buffer, content_type="application/octet-stream")
        print("✅ Archivo disponible en Google Cloud Storage.")

#Estrategia 4: Carga intercambio de bigstorage a bigquery
class GCSStagingToBigQueryStrategy(LoadStrategy):
    def __init__(self, project_id: str, bucket_name: str, dataset_id: str):
        # Forzamos el ID del proyecto en la creación de los clientes
        self.project_id = project_id
        self.bq_client = bigquery.Client(project=project_id)
        self.storage_client = storage.Client(project=project_id)
        self.bucket_name = bucket_name
        self.dataset_id = dataset_id

    def load(self, df: pl.DataFrame, table_name: str):
        # 1. Subir a GCS (Igual que antes)
        file_name = f"staging/{table_name}.parquet"
        uri = f"gs://{self.bucket_name}/{file_name}"
        
        bucket = self.storage_client.bucket(self.bucket_name)
        blob = bucket.blob(file_name)
        
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        buffer.seek(0)
        
        print(f"📤 Subiendo a GCS: {uri}...")
        blob.upload_from_file(buffer, content_type="application/octet-stream")

        # 2. Trigger BigQuery Load Job (Ajuste Senior)
        # Aseguramos que el table_id use el self.project_id que pasamos por constructor
        table_id = f"{self.project_id}.{self.dataset_id}.{table_name}"
        
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition="WRITE_TRUNCATE",
            time_partitioning=bigquery.TimePartitioning(field="partition_date")
        )

        print(f"🔄 BigQuery importando desde GCS a {table_id}...")
        
        print(f"--- Metadata de Carga ---")
        print(f"ID Proyecto: {self.project_id}")
        print(f"Dataset: {self.dataset_id}")
        print(f"Tabla: {table_name}")
        print(f"URI GCS: {uri}")

        load_job = self.bq_client.load_table_from_uri(
            uri, 
            table_id, 
            job_config=job_config,
            project=self.project_id  # <--- ESTO garantiza que el v2/projects/{project_id} no vaya vacío
        )
        
        print("⏳ Esperando que BigQuery procese el Job...")
        load_job.result()  # Aquí es donde realmente se ejecuta
        print(f"✅ Carga finalizada exitosamente.")


# El Contexto que usa la estrategia
class DataWriter:
    def __init__(self, strategy: LoadStrategy):
        self._strategy = strategy

    def set_strategy(self, strategy: LoadStrategy):
        self._strategy = strategy

    def write(self, df: pl.DataFrame, destination: str):
        self._strategy.load(df, destination)



