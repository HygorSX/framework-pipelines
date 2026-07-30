import logging
from dataclasses import dataclass
from pathlib import Path

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


@dataclass
class MySQLConfig:
    host: str
    port: int
    user: str
    pswrd: str
    db: str
    dataset: str = "db_mysql"


class OriginLoader:
    def __init__(self, config: MySQLConfig):
        self.config = config
        self._conn: duckdb.DuckDBPyConnection | None = None

    def __enter__(self):
        self._conn = duckdb.connect()
        self._setup_mysql_extension()
        logger.info("Conexão DuckDB estabelecida")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._conn:
            if exc_type is None:
                self._conn.commit()
            else:
                self._conn.rollback()
                logger.error(
                    "Erro durante execução, rollback realizado: %s",
                    exc_val,
                )
            self._conn.close()
            logger.info("Conexão DuckDB encerrada")

        return False

    def load(self, table_name: str, parquet_path: str):
        self._attach_mysql()
        self._create_table(table_name, parquet_path)
        self._insert_data(table_name, parquet_path)
        logger.info('Carga da tabela "%s" concluída com sucesso', table_name)

    def _setup_mysql_extension(self):
        self._conn.execute("INSTALL mysql; LOAD mysql;")
        logger.info("Extensão MySQL instalada e carregada")

    def _attach_mysql(self):
        self._conn.execute(f"""
            ATTACH 'host={self.config.host}
            port={self.config.port}
            db={self.config.db}
            user={self.config.user}
            passwd={self.config.pswrd}'
            AS {self.config.dataset} (TYPE mysql)
        """)
        logger.info('MySQL atachado como "%s"', self.config.dataset)

    def _create_table(self, table_name: str, parquet_path: str):
        if not Path(parquet_path).exists():
            raise FileNotFoundError(f"Arquivo não encontrado: {parquet_path}")

        self._conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.config.dataset}."{table_name}" AS
            SELECT * FROM read_parquet('{parquet_path}')
            LIMIT 0;
        """)
        logger.info('Tabela "%s" criada', table_name)

    def _insert_data(self, table_name: str, parquet_path: str):
        self._conn.execute(f"""
            INSERT INTO {self.config.dataset}.{table_name}
            SELECT * FROM read_parquet('{parquet_path}')
        """)
        logger.info('Dados inseridos na tabela "%s"', table_name)


if __name__ == "__main__":
    config = MySQLConfig(
        host="localhost",
        port=3306,
        user="root",
        pswrd="mysql_pswrd",
        db="origin-mysql-db",
    )
    with OriginLoader(config) as loader:
        loader.load(
            table_name="yellow_trip",
            parquet_path="loader/data/yellow_tripdata_2026-02.parquet",
        )
