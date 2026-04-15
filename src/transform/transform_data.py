import polars as pl

class DataProcessor:
    
    @staticmethod
    def clean_and_optimize(df: pl.DataFrame) -> pl.DataFrame:
        print("--- Iniciando Transformación con Polars ---")
        
        processed_df = (
            df.lazy()
            .filter(pl.col("amount") > 0)
            .with_columns([
                pl.col("date").dt.truncate("1d").alias("partition_date"),
                pl.when(pl.col("amount") > 500).then(pl.lit("High")).otherwise(pl.lit("Standard")).alias("tx_category")
            ])
            .collect() #aplicacion de cambios
        )
        
        print(f"--- Transformación completada. Registros finales: {processed_df.height} ---")
        return processed_df