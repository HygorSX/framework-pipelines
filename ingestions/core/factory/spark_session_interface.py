from abc import ABC, abstractmethod

from pyspark.sql import SparkSession


class SparkSessionInterface(ABC):
    @abstractmethod
    def create_spark_session(
        self, app_name: str, extra_configs: dict[str, str] | None = None
    ) -> SparkSession:
        pass
