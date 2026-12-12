"""Contrôles de qualité Great Expectations à l'entrée de la couche Silver (rôle A).

GX valide le lot (taux de conformité, métriques) ; le tri ligne à ligne vers la
quarantaine est fait par silver_rules (mêmes seuils). Le résultat est journalisé.
"""

from dataclasses import dataclass

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame

_context = None


def _ctx():
    global _context
    if _context is None:
        _context = gx.get_context(mode="ephemeral")
    return _context


@dataclass
class GateResult:
    success: bool
    evaluated: int
    passed: int
    success_pct: float


def trips_suite() -> gx.ExpectationSuite:
    """Suite d'attentes sur les courses TLC typées (avant filtrage)."""
    exps = [
        gxe.ExpectColumnValuesToNotBeNull(column="pickup_ts", mostly=0.99),
        gxe.ExpectColumnValuesToNotBeNull(column="dropoff_ts", mostly=0.99),
        gxe.ExpectColumnValuesToBeBetween(column="trip_distance", min_value=0, max_value=100, mostly=0.99),
        gxe.ExpectColumnValuesToBeBetween(column="trip_minutes", min_value=0, max_value=360, mostly=0.98),
        gxe.ExpectColumnValuesToBeBetween(column="pu_zone", min_value=1, max_value=263, mostly=0.98),
        gxe.ExpectColumnValuesToBeBetween(column="fare_amount", min_value=0, mostly=0.93),
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
    ]
    return gx.ExpectationSuite(name="trips_silver_entry", expectations=exps)


def validate(
    df: DataFrame,
    suite: gx.ExpectationSuite,
    asset_name: str = "trips",
    total: int | None = None,
) -> GateResult:
    total = total if total is not None else df.count()

    sample = df.sample(
        withReplacement=False,
        fraction=min(100_000 / max(total, 1), 1.0),
        seed=42,
    )

    ctx = _ctx()
    source = ctx.data_sources.add_or_update_spark(name="spark_runtime")

    try:
        asset = source.get_asset(asset_name)
    except Exception:
        asset = source.add_dataframe_asset(name=asset_name)

    try:
        batch_def = asset.get_batch_definition("whole")
    except Exception:
        batch_def = asset.add_batch_definition_whole_dataframe("whole")

    batch = batch_def.get_batch(batch_parameters={"dataframe": sample})
    res = batch.validate(suite)
    result_dict = res.to_json_dict()

    for item in result_dict["results"]:
        expectation = item["expectation_config"]["type"]
        result = item.get("result", {})

        print(
            f"[GX] {expectation}: "
            f"success={item['success']}, "
            f"unexpected={result.get('unexpected_count')}, "
            f"total={result.get('element_count')}, "
            f"unexpected_pct={result.get('unexpected_percent')}"
        )

    stats = result_dict["statistics"]

    return GateResult(
        success=bool(res.success),
        evaluated=int(stats["evaluated_expectations"]),
        passed=int(stats["successful_expectations"]),
        success_pct=float(stats["success_percent"] or 0.0),
    )
