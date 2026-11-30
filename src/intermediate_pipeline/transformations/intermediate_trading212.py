from pyspark import pipelines as dp
from pyspark.sql import functions as F

from trading_pipeline_e2e import intermediate

CATALOG = spark.conf.get("catalog")
BRONZE_SCHEMA = spark.conf.get("ingestion_schema")


def _stream(ds: intermediate.Dataset):
    df = spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.{ds.bronze_table}")
    for expr, alias in ds.explodes:
        df = df.select("*", F.explode(expr).alias(alias))
    return df.selectExpr(*intermediate.select_exprs(ds))


def _comment(ds: intermediate.Dataset) -> str:
    return f"Intermediate: cleansed, flattened, typed Trading 212 {ds.name}."


def _define_append(ds: intermediate.Dataset) -> None:
    # Snapshot data: every extraction is a new row, so a plain streaming append (no AUTO CDC).
    @dp.table(name=ds.table, comment=_comment(ds), table_properties={"quality": "intermediate"})
    @dp.expect_all_or_drop(intermediate.expectations(ds))
    @dp.expect_all(intermediate.warn_expectations(ds))
    def _t():
        return _stream(ds)


def _define_upsert(ds: intermediate.Dataset) -> None:
    # AUTO CDC needs a named source, hence the staging view; it also carries the quality rules.
    @dp.view(name=ds.view)
    @dp.expect_all_or_drop(intermediate.expectations(ds))
    @dp.expect_all(intermediate.warn_expectations(ds))
    def _stg():
        return _stream(ds)

    dp.create_streaming_table(
        name=ds.table,
        comment=_comment(ds),
        table_properties={"quality": "intermediate"},
    )
    dp.create_auto_cdc_flow(
        target=ds.table,
        source=ds.view,
        keys=list(ds.keys),
        sequence_by=F.struct(*[F.col(c) for c in intermediate.SEQUENCE_BY]),
        stored_as_scd_type=1,
    )


for _ds in intermediate.DATASETS:
    (_define_append if _ds.mode == intermediate.APPEND else _define_upsert)(_ds)
