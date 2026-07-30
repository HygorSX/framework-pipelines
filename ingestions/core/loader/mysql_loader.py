from typing import override

from pyspark.sql import DataFrame

from ingestions.core.loader.base import BaseLoader


class MySQLLoader(BaseLoader):
    PACKAGES = ['mysql:mysql-connector-java:8.0.33']

    @override
    def load(self, table: str) -> DataFrame:
        return (
            self.spark.read
            .format('jdbc')
            .option('url', self.config['url'])
            .option('dbtable', table)
            .option('user', self.config['user'])
            .option('password', self.config['password'])
            .option('driver', 'com.mysql.cj.jdbc.Driver')
            .option('fetchsize', self.config['fetchsize'])
            .load()
        )
