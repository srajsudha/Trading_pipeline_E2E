"""Pure (Spark-free) helpers describing the intermediate layer, so they can be unit tested locally.

Intermediate = cleansed, flattened, typed and deduplicated data built from the bronze streaming tables.
"""

from dataclasses import dataclass

# Carried from bronze onto every intermediate row (lineage + ordering for dedup + schema-drift visibility).
LINEAGE_COLUMNS = ("_source_file", "_ingested_at", "_rescued_data")
# When a record is re-extracted, the latest API call wins; processing time only breaks ties.
SEQUENCE_BY = ("extracted_at", "_ingested_at")

# Decimal types: bronze infers DOUBLE, which is unsuitable for financial figures.
MONEY_TYPE = "DECIMAL(18,4)"  # prices, amounts, P&L, values
QTY_TYPE = "DECIMAL(18,8)"  # share quantities (fractional shares), FX rates, per-share amounts


def money(expr: str) -> str:
    return f"CAST({expr} AS {MONEY_TYPE})"


def qty(expr: str) -> str:
    return f"CAST({expr} AS {QTY_TYPE})"


_COMMON = (
    ("extracted_at", "to_timestamp(_meta.extracted_at)"),
    ("_source_file", "_source_file"),
    ("_ingested_at", "_ingested_at"),
    ("_rescued_data", "_rescued_data"),
)

_INSTRUMENT = (
    ("ticker", "item.{t}"),
    ("instrument_isin", "item.{p}instrument.isin"),
    ("instrument_name", "item.{p}instrument.name"),
)


def _instrument(prefix: str = "", ticker: str = "ticker") -> tuple[tuple[str, str], ...]:
    # `ticker` is the path under item: orders -> order.ticker, dividends -> ticker, positions -> instrument.ticker.
    return tuple((a, e.format(p=prefix, t=ticker.format(p=prefix))) for a, e in _INSTRUMENT)


UPSERT = "upsert"  # dedupe on keys via AUTO CDC (SCD1); for records that can be re-extracted
APPEND = "append"  # plain append; for snapshots where every extraction is a new row


@dataclass(frozen=True)
class Dataset:
    name: str  # intermediate table suffix
    source: str  # bronze dataset name (table is bronze_<source>)
    keys: tuple[str, ...]  # natural key (upsert) / uniqueness + non-null check (append)
    columns: tuple[tuple[str, str], ...]  # (output column, SQL expression)
    # Sequential explodes applied before `columns`: (array expression, alias).
    explodes: tuple[tuple[str, str], ...] = ()
    # Extra warn-only rules, written against output columns (keys are enforced separately, see expectations()).
    warn_rules: tuple[tuple[str, str], ...] = ()
    mode: str = UPSERT

    @property
    def table(self) -> str:
        return f"intermediate_{self.name}"

    @property
    def bronze_table(self) -> str:
        return f"bronze_{self.source}"

    @property
    def view(self) -> str:
        return f"_stg_{self.name}"

    @property
    def output_columns(self) -> tuple[str, ...]:
        return tuple(a for a, _ in self.columns)


DATASETS = (
    Dataset(
        "orders",
        "orders",
        keys=("order_id",),
        explodes=(("data.items", "item"),),
        columns=(
            ("order_id", "item.order.id"),
            *_instrument("order.", ticker="{p}ticker"),
            ("side", "item.order.side"),
            ("order_type", "item.order.type"),
            ("status", "item.order.status"),
            ("strategy", "item.order.strategy"),
            ("initiated_from", "item.order.initiatedFrom"),
            ("extended_hours", "item.order.extendedHours"),
            ("currency", "item.order.currency"),
            ("quantity", qty("item.order.quantity")),
            ("filled_quantity", qty("item.order.filledQuantity")),
            ("value", money("item.order.value")),
            ("filled_value", money("item.order.filledValue")),
            ("stop_price", money("item.order.stopPrice")),
            ("created_at", "to_timestamp(item.order.createdAt)"),
            *_COMMON,
        ),
        warn_rules=(("filled_quantity_non_negative", "filled_quantity IS NULL OR filled_quantity >= 0"),),
    ),
    # One row per fill, so an order with partial fills keeps all of them. Items without a fill are dropped
    # by the fill_id not-null expectation (cancelled/unfilled orders live only in intermediate_orders).
    Dataset(
        "order_fills",
        "orders",
        keys=("fill_id",),
        explodes=(("data.items", "item"),),
        columns=(
            ("fill_id", "item.fill.id"),
            ("order_id", "item.order.id"),
            ("ticker", "item.order.ticker"),
            ("fill_type", "item.fill.type"),
            ("trading_method", "item.fill.tradingMethod"),
            ("price", money("item.fill.price")),
            ("quantity", qty("item.fill.quantity")),
            ("filled_at", "to_timestamp(item.fill.filledAt)"),
            ("wallet_currency", "item.fill.walletImpact.currency"),
            ("fx_rate", qty("item.fill.walletImpact.fxRate")),
            ("net_value", money("item.fill.walletImpact.netValue")),
            ("realised_profit_loss", money("item.fill.walletImpact.realisedProfitLoss")),
            *_COMMON,
        ),
        warn_rules=(("order_id_not_null", "order_id IS NOT NULL"),),
    ),
    Dataset(
        "order_taxes",
        "orders",
        keys=("order_id", "tax_name", "charged_at"),
        explodes=(("data.items", "item"), ("item.fill.walletImpact.taxes", "tax")),
        columns=(
            ("order_id", "item.order.id"),
            ("tax_name", "tax.name"),
            ("charged_at", "to_timestamp(tax.chargedAt)"),
            ("currency", "tax.currency"),
            ("quantity", money("tax.quantity")),  # a monetary amount despite the field name
            *_COMMON,
        ),
    ),
    Dataset(
        "dividends",
        "dividends",
        keys=("reference",),
        explodes=(("data.items", "item"),),
        columns=(
            ("reference", "item.reference"),
            *_instrument(),
            ("dividend_type", "item.type"),
            ("quantity", qty("item.quantity")),
            ("gross_amount_per_share", qty("item.grossAmountPerShare")),
            ("amount", money("item.amount")),
            ("amount_in_euro", money("item.amountInEuro")),
            ("currency", "item.currency"),
            ("paid_on", "to_timestamp(item.paidOn)"),
            *_COMMON,
        ),
        warn_rules=(("amount_non_negative", "amount IS NULL OR amount >= 0"),),
    ),
    Dataset(
        "transactions",
        "transactions",
        keys=("reference",),
        explodes=(("data.items", "item"),),
        columns=(
            ("reference", "item.reference"),
            ("transaction_type", "item.type"),
            ("amount", money("item.amount")),
            ("currency", "item.currency"),
            ("transaction_at", "to_timestamp(item.dateTime)"),
            *_COMMON,
        ),
    ),
    # Snapshots: every extraction is a new row, so append (history). Current-state positions, including
    # positions that disappear when sold, belong in the consumption layer.
    Dataset(
        "positions",
        "positions",
        keys=("ticker", "extracted_at"),
        explodes=(("data", "item"),),
        mode=APPEND,
        columns=(
            *_instrument(ticker="instrument.ticker"),
            ("quantity", qty("item.quantity")),
            ("quantity_available_for_trading", qty("item.quantityAvailableForTrading")),
            ("quantity_in_pies", qty("item.quantityInPies")),
            ("average_price_paid", money("item.averagePricePaid")),
            ("current_price", money("item.currentPrice")),
            ("created_at", "to_timestamp(item.createdAt)"),
            ("wallet_currency", "item.walletImpact.currency"),
            ("current_value", money("item.walletImpact.currentValue")),
            ("total_cost", money("item.walletImpact.totalCost")),
            ("fx_impact", money("item.walletImpact.fxImpact")),
            ("unrealised_profit_loss", money("item.walletImpact.unrealizedProfitLoss")),
            *_COMMON,
        ),
        warn_rules=(("quantity_non_negative", "quantity IS NULL OR quantity >= 0"),),
    ),
    Dataset(
        "account_summary",
        "account_summary",
        keys=("account_id", "extracted_at"),
        mode=APPEND,
        columns=(
            ("account_id", "data.id"),
            ("currency", "data.currency"),
            ("total_value", money("data.totalValue")),
            ("cash_available_to_trade", money("data.cash.availableToTrade")),
            ("cash_in_pies", money("data.cash.inPies")),
            ("cash_reserved_for_orders", money("data.cash.reservedForOrders")),
            ("investments_current_value", money("data.investments.currentValue")),
            ("investments_total_cost", money("data.investments.totalCost")),
            ("realised_profit_loss", money("data.investments.realizedProfitLoss")),
            ("unrealised_profit_loss", money("data.investments.unrealizedProfitLoss")),
            *_COMMON,
        ),
    ),
)


def expectations(dataset: Dataset) -> dict[str, str]:
    """Keys are mandatory: rows with a null key are dropped. Expressed on output columns."""
    return {f"{k}_not_null": f"{k} IS NOT NULL" for k in dataset.keys}


def warn_expectations(dataset: Dataset) -> dict[str, str]:
    """Warn-only rules. Every table also warns when bronze rescued unexpected fields (API schema drift)."""
    return {**dict(dataset.warn_rules), "no_rescued_data": "_rescued_data IS NULL"}


def select_exprs(dataset: Dataset) -> list[str]:
    return [f"{expr} AS {alias}" for alias, expr in dataset.columns]
