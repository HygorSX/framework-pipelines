from typing import override

from pyspark.sql import SparkSession

from ingestions.core.factory.spark_session_interface import (
    SparkSessionInterface,
)


class SparkSessionLocal(SparkSessionInterface):
    @override
    def create_spark_session(
        self, app_name: str, extra_configs: dict[str, str] | None = None
    ) -> SparkSession:
        builder = SparkSession.builder.appName(app_name).master('local[*]')

        if extra_configs:
            for key, value in extra_configs.items():
                builder = builder.config(key, value)

        return builder.getOrCreate()


class SparkSessionCluster(SparkSessionInterface):
    @override
    def create_spark_session(
        self, app_name: str, extra_configs: dict[str, str] | None = None
    ) -> SparkSession:
        builder = (
            SparkSession.builder
            .appName(app_name)
            .config('spark.executor.memory', '8g')
            .config('spark.driver.memory', '4g')
        )

        if extra_configs:
            for key, value in extra_configs.items():
                builder = builder.config(key, value)

        return builder.getOrCreate()
