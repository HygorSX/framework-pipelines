from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, SparkSession


class BaseLoader(ABC):
    PACKAGES: list[str] = []

    def __init__(self, spark: SparkSession, config: dict[str, str]) -> None:
        self.spark = spark
        self.config = config

    @abstractmethod
    def load(self, table: str) -> DataFrame:
        pass
