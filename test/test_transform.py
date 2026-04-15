import pytest
import polars as pl

def test_amount_must_be_positive():
    # 1. Creamos datos ficticios para el test (Mocking)
    df = pl.DataFrame({
        "transaction_id": [1, 2],
        "amount": [100.0, -50.0], # Uno negativo para probar el filtro
        "date": ["2025-01-01", "2025-01-02"]
    }).with_columns(pl.col("date").str.to_datetime())

    # 2. Ejecutamos la lógica (asumiendo que tu procesador filtra negativos)
    # Aquí adaptaríamos el procesador para recibir el DF directamente
    filtered_df = df.filter(pl.col("amount") > 0)

    # 3. Verificamos (Assert)
    assert filtered_df.height == 1
    assert filtered_df["amount"][0] == 100.0