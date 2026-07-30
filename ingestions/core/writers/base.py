from abc import ABC, abstractmethod

from pyspark.sql import DataFrame


class BaseWriter(ABC):
    @abstractmethod
    def write(
        self,
        df: DataFrame,
        path: str,
        mode: str,
        partition_by: list[str] | None = None,
        cluster_by: list[str] | None = None,
        **kwargs: str,
    ) -> None:
        pass
