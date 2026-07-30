from dataclasses import dataclass
from pathlib import Path

import yaml

_DEFAULT_PATH = Path(__file__).parents[3] / 'config' / 'settings.yaml'


@dataclass(frozen=True)
class StorageSettings:
    endpoint: str
    access_key: str
    secret_key: str


@dataclass(frozen=True)
class SparkSettings:
    driver_memory: str
    shuffle_partitions: int
    storage: StorageSettings


@dataclass(frozen=True)
class DatasourceSettings:
    name: str
    type: str
    host: str
    port: int
    dataset: str
    user: str
    password: str
    tables: list[str]

    @property
    def url(self) -> str:
        return f'jdbc:{self.type}://{self.host}:{self.port}/{self.dataset}'

    @property
    def jdbc_properties(self) -> dict[str, str]:
        return {
            'user': self.user,
            'password': self.password,
            'url': self.url,
            'fetchsize': '10000',
        }


class Settings:
    def __init__(
        self, spark: SparkSettings, datasources: list[DatasourceSettings]
    ) -> None:
        self.spark = spark
        self.datasources = datasources

    @classmethod
    def load(cls, path: Path | None = None) -> 'Settings':
        config_path = path or _DEFAULT_PATH

        with config_path.open() as f:
            data = yaml.safe_load(f)

        spark_data = data['spark']
        storage_data = spark_data['storage']

        spark = SparkSettings(
            driver_memory=spark_data['driver_memory'],
            shuffle_partitions=spark_data['shuffle_partitions'],
            storage=StorageSettings(
                endpoint=storage_data['endpoint'],
                access_key=storage_data['access_key'],
                secret_key=storage_data['secret_key'],
            ),
        )

        datasources = [
            DatasourceSettings(
                name=ds['name'],
                type=ds['type'],
                host=ds['host'],
                port=int(ds['port']),
                dataset=ds['dataset'],
                user=ds['user'],
                password=ds['password'],
                tables=ds.get('tables', []),
            )
            for ds in data.get('datasources', [])
        ]

        return cls(spark=spark, datasources=datasources)

    def datasource(self, name: str) -> DatasourceSettings:
        for ds in self.datasources:
            if ds.name == name:
                return ds
        raise ValueError(
            f"Datasource '{name}' não encontrado no settings.yaml."
        )
