# DataBridge GCP: SAP-to-BigQuery Pipeline

Este proyecto implementa un pipeline de ingeniería de datos robusto y escalable para la extracción, transformación y carga (ETL) de datos transaccionales simulados de SAP HANA hacia Google BigQuery utilizando Python y Polars.

## 🚀 Arquitectura y Patrones de Diseño

El sistema se basa en principios **SOLID** para garantizar la mantenibilidad:
- **Strategy Pattern:** Implementado para permitir múltiples fuentes de extracción (Local Parquet, SAP HANA) y destinos de carga (Direct BQ, GCS Staging).
- **Staging Pattern:** Se utiliza Google Cloud Storage (GCS) como zona de aterrizaje intermedia para desacoplar el procesamiento de la carga, evitando errores de red (503) y optimizando la ingesta en BigQuery.
- **Polars Engine:** Procesamiento multihilo de alto rendimiento, optimizando el uso de RAM mediante *Lazy Evaluation*.

## 🛠️ Stack Tecnológico
- **Lenguaje:** Python 3.9+
- **Procesamiento:** Polars (Parquet support)
- **Nube:** Google Cloud Platform (BigQuery, Cloud Storage)
- **Infraestructura:** ADC (Application Default Credentials) para seguridad sin llaves JSON.

## 📊 Optimizaciones de BigQuery
- **Particionamiento:** Tablas particionadas por día (`partition_date`) para reducir costos de consulta.
- **Clustering:** Preparado para optimizar el escaneo de datos por dimensiones críticas.

## 🔧 Ejecución
```bash
python src/main.py gcp-staging \
  --bucket-name [TU_BUCKET] \
  --project-id [TU_ID_EN_MINUSCULAS] \
  --dataset-id sap_analytics