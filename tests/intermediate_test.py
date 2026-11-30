import pathlib
import re

import yaml

from trading_pipeline_e2e import bronze, intermediate

ROOT = pathlib.Path(__file__).parent.parent
BY_NAME = {d.name: d for d in intermediate.DATASETS}


def test_registry_and_naming():
    assert set(BY_NAME) == {
        "orders", "order_fills", "order_taxes", "dividends", "transactions", "positions", "account_summary",
    }
    for d in intermediate.DATASETS:
        assert d.table == f"intermediate_{d.name}"
        assert d.view == f"_stg_{d.name}"


def test_every_source_is_a_bronze_dataset():
    bronze_tables = {d.table for d in bronze.DATASETS}
    for d in intermediate.DATASETS:
        assert d.bronze_table in bronze_tables


def test_keys_are_output_columns_and_unique_aliases():
    for d in intermediate.DATASETS:
        cols = d.output_columns
        assert len(cols) == len(set(cols)), d.name
        assert d.keys and set(d.keys) <= set(cols), d.name


def test_lineage_columns_on_every_table():
    for d in intermediate.DATASETS:
        assert set(intermediate.LINEAGE_COLUMNS) <= set(d.output_columns)
        assert set(intermediate.SEQUENCE_BY) <= set(d.output_columns)


def test_sequence_by_prefers_extraction_time_over_processing_time():
    assert intermediate.SEQUENCE_BY == ("extracted_at", "_ingested_at")


def test_natural_keys():
    assert BY_NAME["orders"].keys == ("order_id",)
    assert BY_NAME["dividends"].keys == ("reference",)
    assert BY_NAME["transactions"].keys == ("reference",)
    assert BY_NAME["order_taxes"].keys == ("order_id", "tax_name", "charged_at")
    assert BY_NAME["order_fills"].keys == ("fill_id",)


def test_orders_and_fills_are_split():
    assert not any(c.startswith("fill_") for c in BY_NAME["orders"].output_columns)
    assert {"fill_id", "order_id", "price", "quantity"} <= set(BY_NAME["order_fills"].output_columns)


def test_snapshots_append_and_history_upserts():
    assert {d.name for d in intermediate.DATASETS if d.mode == intermediate.APPEND} == {"positions", "account_summary"}
    for name in ("orders", "order_fills", "order_taxes", "dividends", "transactions"):
        assert BY_NAME[name].mode == intermediate.UPSERT


def test_money_and_quantities_are_decimal_not_double():
    for d in intermediate.DATASETS:
        for alias, expr in d.columns:
            assert "DOUBLE" not in expr.upper(), f"{d.name}.{alias}"
    assert intermediate.money("x") == "CAST(x AS DECIMAL(18,4))"
    assert intermediate.qty("x") == "CAST(x AS DECIMAL(18,8))"


def test_rescued_data_carried_and_warned_on_every_table():
    for d in intermediate.DATASETS:
        assert "_rescued_data" in d.output_columns
        assert intermediate.warn_expectations(d)["no_rescued_data"] == "_rescued_data IS NULL"


def test_snapshot_tables_keep_history_by_extraction_time():
    assert "extracted_at" in BY_NAME["positions"].keys
    assert "extracted_at" in BY_NAME["account_summary"].keys


def test_explodes_match_payload_shape():
    assert BY_NAME["orders"].explodes == (("data.items", "item"),)
    assert BY_NAME["positions"].explodes == (("data", "item"),)  # positions payload is a bare array
    assert BY_NAME["account_summary"].explodes == ()  # single object
    assert BY_NAME["order_taxes"].explodes[-1][1] == "tax"


def test_expressions_only_reference_available_aliases():
    for d in intermediate.DATASETS:
        available = {"data", "_meta", "_source_file", "_ingested_at"} | {a for _, a in d.explodes}
        for alias, expr in d.columns:
            roots = set(re.findall(r"\b(item|tax|data|_meta)\b(?=\.)|^(_source_file|_ingested_at)$", expr))
            used = {x for pair in roots for x in pair if x}
            assert used <= available, f"{d.name}.{alias}: {expr}"


def test_expectations():
    for d in intermediate.DATASETS:
        assert set(intermediate.expectations(d)) == {f"{k}_not_null" for k in d.keys}
        # warn rules must only reference output columns
        for rule in intermediate.warn_expectations(d).values():
            assert "item." not in rule


def test_select_exprs():
    assert intermediate.select_exprs(BY_NAME["transactions"])[0] == "item.reference AS reference"


def test_pipeline_source_uses_registry():
    src = (ROOT / "src/intermediate_pipeline/transformations/intermediate_trading212.py").read_text()
    assert "intermediate.DATASETS" in src
    assert "dp.create_auto_cdc_flow(" in src and "apply_changes" not in src and "getattr(" not in src
    assert "intermediate.SEQUENCE_BY" in src


def test_pipeline_yaml_wiring():
    cfg = yaml.safe_load((ROOT / "resources/intermediate.pipeline.yml").read_text())
    p = cfg["resources"]["pipelines"]["intermediate_pipeline"]
    assert p["serverless"] is True
    assert p["schema"] == "${resources.schemas.intermediate.name}"  # writes to intermediate
    assert p["configuration"]["ingestion_schema"] == "${resources.schemas.ingestion.name}"  # reads bronze
    assert {"catalog", "ingestion_schema"} <= set(p["configuration"])


# --- Schema-level check: every expression must resolve against the real bronze column types. ---
_META = "_meta struct<dataset:string,endpoint:string,extracted_at:string,page:bigint,run_id:string,source:string>"
_TAIL = "_rescued_data string, _source_file string, _file_modified_at timestamp, _ingested_at timestamp"
_INSTR = "struct<currency:string,isin:string,name:string,ticker:string>"

BRONZE_DDL = {
    "account_summary": "data struct<cash:struct<availableToTrade:double,inPies:double,reservedForOrders:bigint>,"
    "currency:string,id:bigint,investments:struct<currentValue:double,realizedProfitLoss:double,totalCost:double,"
    "unrealizedProfitLoss:double>,totalValue:double>",
    "dividends": "data struct<items:array<struct<amount:double,amountInEuro:double,currency:string,"
    f"grossAmountPerShare:double,instrument:{_INSTR},paidOn:string,quantity:double,reference:string,ticker:string,"
    "type:string>>,nextPagePath:string>",
    "orders": "data struct<items:array<struct<fill:struct<filledAt:string,id:bigint,price:double,quantity:double,"
    "tradingMethod:string,type:string,walletImpact:struct<currency:string,fxRate:double,netValue:double,"
    "realisedProfitLoss:double,taxes:array<struct<chargedAt:string,currency:string,name:string,quantity:double>>>>,"
    "order:struct<createdAt:string,currency:string,extendedHours:boolean,filledQuantity:double,filledValue:double,"
    f"id:bigint,initiatedFrom:string,instrument:{_INSTR},quantity:double,side:string,status:string,stopPrice:double,"
    "strategy:string,ticker:string,type:string,value:double>>>,nextPagePath:string>",
    "positions": "data array<struct<averagePricePaid:double,createdAt:string,currentPrice:double,"
    f"instrument:{_INSTR},quantity:double,quantityAvailableForTrading:double,quantityInPies:double,"
    "walletImpact:struct<currency:string,currentValue:double,fxImpact:double,totalCost:double,"
    "unrealizedProfitLoss:double>>>",
    "transactions": "data struct<items:array<struct<amount:double,currency:string,dateTime:string,reference:string,"
    "type:string>>,nextPagePath:string>",
}


def _expected_ddl(name: str) -> str:
    return f"{_META}, {BRONZE_DDL[name]}, {_TAIL}"


def test_expressions_resolve_against_bronze_schema(spark):
    from pyspark.sql import functions as F

    for d in intermediate.DATASETS:
        df = spark.createDataFrame([], _expected_ddl(d.source))
        for expr, alias in d.explodes:
            df = df.select("*", F.explode(expr).alias(alias))
        out = df.selectExpr(*intermediate.select_exprs(d))  # raises AnalysisException on a bad field
        assert out.columns == list(d.output_columns), d.name
        for f in out.schema.fields:
            assert "double" not in f.dataType.simpleString(), f"{d.name}.{f.name} is still floating point"
        # expectations are evaluated on the output, so they must resolve too
        out.filter(" AND ".join([*intermediate.expectations(d).values(), *intermediate.warn_expectations(d).values()])).count()
