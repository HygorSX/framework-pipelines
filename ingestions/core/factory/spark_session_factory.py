from pyspark.sql import SparkSession

from ingestions.core.config.settings import Settings
from ingestions.core.factory.spark_session import (
    SparkSessionCluster,
    SparkSessionLocal,
)
from ingestions.core.loader.base import BaseLoader

_BASE_PACKAGES = [
    'org.apache.hadoop:hadoop-aws:3.4.1',
    'io.delta:delta-spark_2.13:4.0.0',
]

_DELTA_CONFIGS = {
    'spark.sql.extensions': 'io.delta.sql.DeltaSparkSessionExtension',
    'spark.sql.catalog.spark_catalog': 'org.apache.spark.sql.delta.catalog.DeltaCatalog',  # ruff:ignore[line-too-long]
    'spark.sql.sources.partitionOverwriteMode': 'dynamic',
}

_S3A_CONFIGS = {
    'spark.hadoop.fs.s3a.path.style.access': 'true',
    'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
}


class SparkSessionFactory:
    @staticmethod
    def create_session(
        app_name: str, loader: type[BaseLoader], env: str = 'local'
    ) -> SparkSession:
        settings = Settings.load()
        spark_cfg = settings.spark
        storage = spark_cfg.storage

        if env == 'local':
            session = SparkSessionLocal()
        elif env == 'cluster':
            session = SparkSessionCluster()
        else:
            raise ValueError(f'Ambiente "{env}" não suportado.')

        configs = {
            **_DELTA_CONFIGS,
            **_S3A_CONFIGS,
            'spark.driver.memory': spark_cfg.driver_memory,
            'spark.sql.shuffle.partitions': str(spark_cfg.shuffle_partitions),
            'spark.hadoop.fs.s3a.endpoint': storage.endpoint,
            'spark.hadoop.fs.s3a.access.key': storage.access_key,
            'spark.hadoop.fs.s3a.secret.key': storage.secret_key,
            'spark.jars.packages': ','.join(_BASE_PACKAGES + loader.PACKAGES),
        }

        return session.create_spark_session(app_name, configs)
