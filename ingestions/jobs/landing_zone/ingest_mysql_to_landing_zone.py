from ingestions.core.ingestion_context import IngestionContext
from ingestions.core.loader.mysql_loader import MySQLLoader
from ingestions.core.writers.writer import DeltaWriter

ctx = IngestionContext('landing_yellow_trip', 'origin', MySQLLoader)
df = ctx.load('yellow_trip')

df.createOrReplaceTempView('temp_yellow_trip')

query_sql = """
    SELECT *,
        current_date() as _extract_date,
        'mysql' as _source_system
    FROM temp_yellow_trip
"""

df = ctx.spark.sql(query_sql)

DeltaWriter().write(
    df,
    's3a://pipeline-bucket/landing/nyc_trip',
    partition_by=['_extract_date'],
)
