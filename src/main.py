from extract.extract import LocalParquetStrategy, SAPHanaStrategy, DataExtractor
from transform.transform_data import DataProcessor
from load.writer import *
import argparse
import sys

def run_pipeline(args):
    # --- 1. Configuración de Propiedades de Origen ---
    # Esto permite que el pipeline sea consciente del contexto
    origin_metadata = {
        "env": "local_dev" if args.origin == "local-parquet" else "cloud_prod",
        "source_format": "parquet",
        "batch_enabled": True if args.strategy == "direct-bigquery" else False
    }

    print(f"🚀 Iniciando Pipeline en entorno: {origin_metadata['env']}")

    # --- 2. Selección de Estrategia de Extracción ---
    if origin_metadata["env"] == "local_dev":
        extract_strategy = LocalParquetStrategy(str(args.input_file))
    elif origin_metadata["env"] == "cloud_prod":
        # Aquí podrías agregar SAPHanaStrategy en el futuro
        extract_strategy = SAPHanaStrategy(args.input_file)
    
    extractor = DataExtractor(extract_strategy)
    raw_df = extractor.execute_extraction()

    # --- 3. Transformación ---
    processed_df = DataProcessor.clean_and_optimize(raw_df)

    # --- 4. Selección de Estrategia de Carga (Writer) ---
    if args.strategy == "direct-bigquery":
        load_strategy = BigQueryDirectStrategy(args.project_id, args.dataset_id)
    elif args.strategy == "gcp-staging":
        # Esta es la estrategia robusta que diseñamos (GCS -> BQ)
        load_strategy = GCSStagingToBigQueryStrategy(
            project_id=args.project_id,
            bucket_name=args.bucket_name,
            dataset_id=args.dataset_id
        )
    else:
        load_strategy = LocalDebugStrategy()

    writer = DataWriter(load_strategy)
    writer.write(processed_df, args.table_name)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DataBridge GCP Pipeline")
    
    # Argumentos Posicionales
    parser.add_argument("strategy",default="direct-bigquery", choices=["direct-bigquery", "gcp-staging", "local-parquet"], 
                        help="Estrategia de ejecución")
    # Argumentos Nombrados (con valores por defecto profesionales)
    parser.add_argument("--project-id", help="ID del Proyecto GCP")
    parser.add_argument("--origin",  help="Origne de la informacion")
    parser.add_argument("--dataset-id",  help="ID del Dataset en BQ")
    parser.add_argument("--table-name",  help="Nombre de la tabla destino")
    parser.add_argument("--input-file",  help="Ruta del archivo de origen")
    parser.add_argument("--bucket-name", help="Nombre del bucket GCS (requerido para gcp-staging)")

    args = parser.parse_args()

    # Validación Senior: Si la estrategia es staging, el bucket es obligatorio
    if args.strategy == "gcp-staging" and not args.bucket_name:
        print("❌ Error: La estrategia 'gcp-staging' requiere el parámetro --bucket-name")
        sys.exit(1)

    run_pipeline(args)

