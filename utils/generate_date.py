import polars as pl
import numpy as np
from datetime import datetime, timedelta

def generate_mock_sap_data(n_rows: int = 1_000_000):
    print(f"--- Generando {n_rows} registros simulando SAP HANA ---")
    
    # Generamos datos aleatorios usando NumPy para velocidad
    data = {
        "transaction_id": np.arange(n_rows),
        "product_id": np.random.randint(1000, 5000, size=n_rows),
        "customer_id": np.random.randint(10000, 99999, size=n_rows),
        "store_id": np.random.randint(1, 50, size=n_rows),
        "amount": np.random.uniform(10.5, 500.0, size=n_rows).round(2),
        "date": [datetime(2025, 1, 1) + timedelta(minutes=np.random.randint(0, 525600)) for _ in range(n_rows)]
    }
    
    # Creamos el DataFrame de Polars
    df = pl.DataFrame(data)
    
    # Guardamos en Parquet (Mejor práctica que CSV para Data Engineering)
    df.write_parquet("mock_sap_data.parquet")
    print("--- Archivo 'mock_sap_data.parquet' creado exitosamente ---")

if __name__ == "__main__":
    generate_mock_sap_data()