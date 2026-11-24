from pyspark import pipelines as dp
from pyspark.sql import functions as F

from trading_pipeline_e2e import bronze

CATALOG = spark.conf.get("catalog")
SCHEMA = spark.conf.get("ingestion_schema")


def _define(ds: bronze.Dataset) -> None:
    @dp.table(
        name=ds.table,
        comment=f"Bronze: raw Trading 212 {ds.name} payloads, as landed (Auto Loader).",
        table_properties={"quality": "bronze"},
    )
    @dp.expect_all(bronze.expectations(ds))
    def _t():
        return (
            spark.readStream.format("cloudFiles")
            .options(**bronze.autoloader_options())
            .load(bronze.landing_path(CATALOG, SCHEMA, ds.name))
            .select(
                "*",
                F.col("_metadata.file_path").alias("_source_file"),
                F.col("_metadata.file_modification_time").alias("_file_modified_at"),
                F.current_timestamp().alias("_ingested_at"),
            )
        )


for _ds in bronze.DATASETS:
    _define(_ds)
