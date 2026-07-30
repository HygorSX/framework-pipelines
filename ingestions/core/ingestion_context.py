from pyspark.sql import DataFrame

from ingestions.core.config.settings import Settings
from ingestions.core.factory.spark_session_factory import SparkSessionFactory
from ingestions.core.loader.base import BaseLoader


class IngestionContext:
    def __init__(
        self,
        app_name: str,
        datasource_name: str,
        loader_class: type[BaseLoader],
    ) -> None:
        settings = Settings.load()
        datasource = settings.datasource(datasource_name)
        self.spark = SparkSessionFactory.create_session(app_name, loader_class)
        self.loader = loader_class(self.spark, datasource.jdbc_properties)

    def load(self, table: str) -> DataFrame:
        return self.loader.load(table)
