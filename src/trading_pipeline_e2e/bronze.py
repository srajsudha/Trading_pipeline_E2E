"""Pure (Spark-free) helpers describing the bronze layer, so they can be unit tested locally."""

from dataclasses import dataclass

SOURCE = "trading212"
ACCOUNT = "invest_account"
VOLUME = "landing"

# Added to every bronze table; raw payload columns are never altered.
METADATA_COLUMNS = ("_source_file", "_file_modified_at", "_ingested_at")


@dataclass(frozen=True)
class Dataset:
    name: str
    # Columns that must be present in every row (DLT expectation, WARN-level at first).
    required: tuple[str, ...]

    @property
    def table(self) -> str:
        return f"bronze_{self.name}"


DATASETS = (
    Dataset("account_summary", ("_meta", "data")),
    Dataset("dividends", ("_meta", "data")),
    Dataset("orders", ("_meta", "data")),
    Dataset("positions", ("_meta", "data")),
    Dataset("transactions", ("_meta", "data")),
)


def landing_path(catalog: str, schema: str, dataset: str) -> str:
    """Volume folder holding the raw JSON for one dataset (all ingest_date partitions below it)."""
    return f"/Volumes/{catalog}/{schema}/{VOLUME}/{SOURCE}/{ACCOUNT}/{dataset}"


def autoloader_options(schema_location: str | None = None) -> dict[str, str]:
    """Auto Loader options: infer types, rescue unexpected fields instead of failing."""
    opts = {
        "cloudFiles.format": "json",
        "cloudFiles.inferColumnTypes": "true",
        "cloudFiles.schemaEvolutionMode": "rescue",
        "recursiveFileLookup": "true",
    }
    if schema_location:
        opts["cloudFiles.schemaLocation"] = schema_location
    return opts


def expectations(dataset: Dataset) -> dict[str, str]:
    return {f"{c}_not_null": f"{c} IS NOT NULL" for c in dataset.required}
