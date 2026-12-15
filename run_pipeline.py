"""Week 2 historical data-engineering pipeline orchestrator.

Run from the project root with the project virtual environment:

    python run_pipeline.py                 # run every stage in order
    python run_pipeline.py --stage noaa    # run one stage
    python run_pipeline.py --list          # list available stages

Stages are ordered by dependency: NOAA weather cleanup and OpenAQ PM2.5
extraction feed the merge, the merge feeds daily aggregation, the daily
output is verified in CSV/Parquet form and re-aggregated with PySpark, and
finally all quality reports are regenerated.
"""

from __future__ import annotations

import argparse
import logging
import time
from typing import Any, Callable

from src.logging_config import configure_logging

logger = logging.getLogger("run_pipeline")


def _stage_noaa() -> Any:
    from src.processing.noaa_historical import run_default

    return run_default()


def _stage_pm25() -> Any:
    from src.processing.pm25_historical import extract_pm25_archives

    return extract_pm25_archives()


def _stage_screening() -> Any:
    from src.processing.pm25_screening import flag_pm25_quality

    return flag_pm25_quality()


def _stage_merge() -> Any:
    from src.processing.merge_historical import run_merge

    return run_merge()


def _stage_daily() -> Any:
    from src.features.daily_features import run_daily_aggregation

    return run_daily_aggregation()


def _stage_verify_parquet() -> Any:
    from src.processing.verify_parquet_outputs import verify_all_outputs

    return verify_all_outputs()


def _stage_spark() -> Any:
    from src.processing.spark_historical_etl import run_spark_etl

    return run_spark_etl()


def _stage_validate() -> Any:
    from src.processing.validate_data import run_validation

    return run_validation()


# Canonical execution order (also the dependency order).
STAGES: dict[str, tuple[str, Callable[[], Any]]] = {
    "noaa": ("Process historical NOAA GHCNh weather + quality report", _stage_noaa),
    "pm25": ("Extract historical OpenAQ PM2.5 + extraction report", _stage_pm25),
    "screening": ("Add PM2.5 screening flags (normal/high/extreme)", _stage_screening),
    "merge": ("Merge PM2.5 with nearest weather observation", _stage_merge),
    "daily": ("Aggregate daily PM2.5/weather features (America/Denver)", _stage_daily),
    "verify-parquet": ("Verify CSV/Parquet equivalence and schema", _stage_verify_parquet),
    "spark": ("Run PySpark daily ETL and compare with Pandas", _stage_spark),
    "validate": ("Generate comprehensive validation reports", _stage_validate),
}

DEFAULT_STAGE_ORDER = list(STAGES.keys())


def run_stage(name: str) -> Any:
    """Run one named pipeline stage, logging failures and propagating errors."""
    description, func = STAGES[name]
    logger.info("=== Starting stage '%s': %s ===", name, description)
    start = time.perf_counter()
    try:
        result = func()
    except Exception:
        logger.exception("Stage '%s' FAILED after %.1fs", name, time.perf_counter() - start)
        raise
    logger.info("=== Stage '%s' completed in %.1fs ===", name, time.perf_counter() - start)
    return result


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Week 2 PM2.5 historical data-engineering pipeline."
    )
    parser.add_argument(
        "--stage",
        nargs="+",
        choices=["all", *DEFAULT_STAGE_ORDER],
        default=["all"],
        help="Stage name(s) to run, or 'all' (default).",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List available stages and exit.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    configure_logging()

    if args.list:
        for name in DEFAULT_STAGE_ORDER:
            print(f"{name:15s} {STAGES[name][0]}")
        return 0

    requested = args.stage
    if "all" in requested:
        selected = list(DEFAULT_STAGE_ORDER)
    else:
        selected = []
        for name in requested:
            if name not in selected:
                selected.append(name)

    logger.info("Pipeline stages to run: %s", ", ".join(selected))
    for name in selected:
        run_stage(name)
    logger.info("Pipeline finished successfully (%d stage(s)).", len(selected))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
