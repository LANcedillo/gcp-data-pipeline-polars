from abc import ABC, abstractmethod
import polars as pl
from hdbcli import dbapi   # Cliente oficial de SAP HANA (Pendiente de implementación real)

# 1. Definimos la Interfaz (Contrato)
class ExtractionStrategy(ABC):
    @abstractmethod
    def extract(self) -> pl.DataFrame:
        pass

# 2. Implementación para Archivos
class LocalParquetStrategy(ExtractionStrategy):
    
    def __init__(self, file_path: str, strict_schema: bool = True):
        self.file_path = file_path
        self.strict_schema = strict_schema

    def extract(self) -> pl.DataFrame:
        df = pl.read_parquet(self.file_path)
        if self.strict_schema:
            # Validamos que columnas críticas existan
            required = ["transaction_id", "amount", "date"]
            if not all(c in df.columns for c in required):
                raise ValueError(f"Faltan columnas requeridas: {required}")
        return df

# 3. Implementación para SAP HANA
class SAPHanaStrategy(ExtractionStrategy):
    def __init__(self, connection_config: dict):
        self.server_ip = connection_config.get("server_ip")
        self.port = connection_config.get("port", 30015)
        self.username = connection_config.get("username")
        self.password = connection_config.get("password")
        if not bool(connection_config.get("connection")):
            self.connection = dbapi.connect(
                address=self.server_ip,
                port=self.port,
                user=self.username,
                password=self.password
            )
        else:
            self.connection = connection_config.get("connection")
        if not self.connection:
            raise ValueError("No se pudo establecer conexión con SAP HANA. Verifique las credenciales y la red.")
        self.cursor = self.connection.cursor()
        # self.config = connection_config

    def extract(self) -> pl.DataFrame:
        # Aquí iría el código real con hdbcli
        print(f"Conectado a SAP HANA en {self.server_ip}:{self.port} como {self.username}")
        query = "SELECT transaction_id, product_id, customer_id, store_id, amount, date FROM sales_transactions"
        self.cursor.execute(query)
        # Aquí se procesaría el resultado para devolver un DataFrame de Polars
        pass

class DataExtractor:
    def __init__(self, strategy: ExtractionStrategy):
        self._strategy = strategy

    def execute_extraction(self) -> pl.DataFrame:
        return self._strategy.extract()