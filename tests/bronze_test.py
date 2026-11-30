import pathlib

import yaml

from trading_pipeline_e2e import bronze

ROOT = pathlib.Path(__file__).parent.parent


def test_landing_path():
    assert (
        bronze.landing_path("cat", "sch", "orders")
        == "/Volumes/cat/sch/landing/trading212/invest_account/orders"
    )


def test_dataset_registry_matches_expected_datasets():
    assert {d.name for d in bronze.DATASETS} == {
        "account_summary", "dividends", "orders", "positions", "transactions",
    }
    assert all(d.table == f"bronze_{d.name}" for d in bronze.DATASETS)


def test_autoloader_rescues_instead_of_failing():
    opts = bronze.autoloader_options()
    assert opts["cloudFiles.format"] == "json"
    assert opts["cloudFiles.schemaEvolutionMode"] == "rescue"


def test_expectations_cover_required_columns():
    for ds in bronze.DATASETS:
        assert set(bronze.expectations(ds)) == {f"{c}_not_null" for c in ds.required}


def test_every_dataset_is_registered_in_pipeline_source():
    # The transformation file builds tables from bronze.DATASETS, so the file must exist and use it.
    src = (ROOT / "src/bronze_pipeline/transformations/bronze_trading212.py").read_text()
    assert "bronze.DATASETS" in src


def test_pipeline_yaml_wiring():
    cfg = yaml.safe_load((ROOT / "resources/bronze.pipeline.yml").read_text())
    p = cfg["resources"]["pipelines"]["bronze_pipeline"]
    assert p["serverless"] is True
    assert {"catalog", "ingestion_schema"} <= set(p["configuration"])
