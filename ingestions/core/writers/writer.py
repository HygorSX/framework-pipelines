from typing import override

from pyspark.sql import DataFrame

from ingestions.core.writers.base import BaseWriter


class DeltaWriter(BaseWriter):
    @override
    def write(
        self,
        df: DataFrame,
        path: str,
        mode: str = 'append',
        partition_by: list[str] | None = None,
        cluster_by: list[str] | None = None,
        **kwargs: str,
    ) -> None:
        writer = df.write.format('delta').mode(mode)
        if partition_by:
            writer.partitionBy(*partition_by)
        if cluster_by:
            writer.clusterBy(*cluster_by)
        writer.save(path)
