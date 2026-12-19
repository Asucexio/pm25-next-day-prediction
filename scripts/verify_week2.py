"""Read-only Week 2 historical pipeline verification script.

Run from the project root with the project virtual environment:

    .\\.venv\\Scripts\\python.exe scripts\\verify_week2.py
    .\\.venv\\Scripts\\python.exe scripts\\verify_week2.py --run-pytest

The script checks raw inputs, processed historical datasets, CSV/Parquet
equivalence, key uniqueness, date ranges, missing values, and the PySpark
output. It never writes, modifies, or deletes project data. Automated tests are
not run by default; pass ``--run-pytest`` to execute them as a separate check.

Exit codes:
    0 - no FAIL results (warnings are allowed)
    1 - one or more FAIL results (missing or invalid essential outputs)
"""

from __future__ import annotations

import argparse
import importlib.util
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import (  # noqa: E402
    DAILY_FEATURES_CSV,
    DAILY_FEATURES_PARQUET,
    DAILY_OUTPUT_COLUMNS,
    MERGED_HOURLY_CSV,
    MERGED_HOURLY_PARQUET,
    MERGED_OUTPUT_COLUMNS,
    NOAA_STATION_ID,
    NOAA_YEARS,
    OPENAQ_LOCATIONS,
    OPENAQ_RAW_DIR,
    PM25_HOURLY_CSV,
    PM25_OUTPUT_COLUMNS,
    SPARK_DAILY_PARQUET,
    WEATHER_HOURLY_CSV,
    WEATHER_HOURLY_PARQUET,
    WEATHER_OUTPUT_COLUMNS,
    noaa_raw_file,
)

PASS = "PASS"
FAIL = "FAIL"
WARNING = "WARNING"

# Only the minimal identifying columns are required for the optional Spark
# output check; the full schema comparison is reported separately as a warning.
SPARK_REQUIRED_COLUMNS = ("location_id", "location", "date", "pm25_mean")

SECTION_WIDTH = 78


@dataclass(frozen=True)
class CheckResult:
    """One verification check outcome."""

    check_id: str
    name: str
    status: str
    detail: str


def _display_path(path: Path) -> str:
    """Return a project-relative POSIX path when possible."""
    resolved = path.resolve()
    try:
        return resolved.relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return resolved.as_posix()


def _format_number(value: int) -> str:
    """Format an integer count for readable console output."""
    return f"{value:,}"


class Week2Verifier:
    """Run read-only checks against the existing Week 2 pipeline outputs."""

    def __init__(self) -> None:
        self.results: list[CheckResult] = []
        self.frames: dict[str, pd.DataFrame] = {}
        self.spark_frame: pd.DataFrame | None = None

    # ------------------------------------------------------------------
    # Reporting helpers
    # ------------------------------------------------------------------
    def _section(self, title: str) -> None:
        print()
        print("=" * SECTION_WIDTH)
        print(title)
        print("=" * SECTION_WIDTH)

    def _add(
        self,
        check_id: str,
        name: str,
        status: str,
        detail: str = "",
    ) -> CheckResult:
        result = CheckResult(check_id=check_id, name=name, status=status, detail=detail)
        self.results.append(result)
        print(f"[{status:<7}] {check_id:<20} {name}")
        if detail:
            print(f"          {detail}")
        return result

    # ------------------------------------------------------------------
    # Dataset loading helpers
    # ------------------------------------------------------------------
    def _read_csv_dataset(
        self,
        key: str,
        path: Path,
        required_columns: list[str],
    ) -> tuple[pd.DataFrame | None, str | None]:
        """Read a CSV without modifying it, returning (frame, error)."""
        if not path.is_file():
            return None, f"file not found: {_display_path(path)}"
        try:
            frame = pd.read_csv(path)
        except Exception as exc:  # pragma: no cover - defensive for corrupt files
            return None, f"could not read {_display_path(path)}: {exc}"
        if frame.empty:
            return None, f"dataset is empty: {_display_path(path)}"
        missing = [column for column in required_columns if column not in frame.columns]
        if missing:
            return None, f"missing required column(s): {', '.join(missing)}"
        self.frames[key] = frame
        return frame, None

    def _read_parquet(self, path: Path) -> tuple[pd.DataFrame | None, str | None]:
        """Read a Parquet file or directory without modifying it."""
        if not path.exists():
            return None, f"path not found: {_display_path(path)}"
        try:
            frame = pd.read_parquet(path)
        except Exception as exc:  # pragma: no cover - defensive for corrupt files
            return None, f"could not read {_display_path(path)}: {exc}"
        if frame.empty:
            return None, f"dataset is empty: {_display_path(path)}"
        return frame, None

    # ------------------------------------------------------------------
    # 1. Raw inputs
    # ------------------------------------------------------------------
    def check_raw_noaa(self) -> None:
        expected = [noaa_raw_file(year) for year in NOAA_YEARS]
        missing = [path for path in expected if not path.is_file()]
        empty = [path for path in expected if path.is_file() and path.stat().st_size == 0]
        if missing or empty:
            parts: list[str] = []
            if missing:
                parts.append(
                    "missing: " + ", ".join(_display_path(path) for path in missing)
                )
            if empty:
                parts.append("empty: " + ", ".join(_display_path(path) for path in empty))
            self._add(
                "RAW-NOAA",
                "Required raw NOAA GHCNh files exist",
                FAIL,
                "; ".join(parts),
            )
            return
        names = ", ".join(_display_path(path) for path in expected)
        self._add(
            "RAW-NOAA",
            "Required raw NOAA GHCNh files exist",
            PASS,
            f"{len(expected)} files for station {NOAA_STATION_ID}: {names}",
        )

    def check_raw_openaq(self) -> None:
        if not OPENAQ_RAW_DIR.is_dir():
            self._add(
                "RAW-OPENAQ",
                "Required raw OpenAQ archive files exist",
                FAIL,
                f"directory not found: {_display_path(OPENAQ_RAW_DIR)}",
            )
            return

        counts: dict[int, int] = {}
        missing_locations: list[int] = []
        for location_id in OPENAQ_LOCATIONS:
            matches = list(OPENAQ_RAW_DIR.glob(f"location-{location_id}-*.csv.gz"))
            counts[location_id] = len(matches)
            if not matches:
                missing_locations.append(location_id)

        if missing_locations:
            self._add(
                "RAW-OPENAQ",
                "Required raw OpenAQ archive files exist",
                FAIL,
                "no location-<id>-*.csv.gz files found for location ID(s): "
                + ", ".join(str(location_id) for location_id in missing_locations),
            )
            return

        total = sum(counts.values())
        per_location = ", ".join(
            f"{OPENAQ_LOCATIONS[location_id]} ({location_id})={counts[location_id]:,}"
            for location_id in OPENAQ_LOCATIONS
        )
        self._add(
            "RAW-OPENAQ",
            "Required raw OpenAQ archive files exist",
            PASS,
            f"{_format_number(total)} .csv.gz archives found; {per_location}",
        )

    # ------------------------------------------------------------------
    # 2-5. Processed historical datasets
    # ------------------------------------------------------------------
    def check_pm25_dataset(self) -> None:
        frame, error = self._read_csv_dataset(
            "pm25",
            PM25_HOURLY_CSV,
            list(PM25_OUTPUT_COLUMNS),
        )
        if frame is None:
            self._add(
                "PM25-DATASET",
                "Historical PM2.5 dataset exists with three locations",
                FAIL,
                error or "unavailable",
            )
            return

        expected_ids = set(OPENAQ_LOCATIONS)
        observed_ids = {int(value) for value in frame["location_id"].dropna().unique()}
        if observed_ids != expected_ids:
            missing = sorted(expected_ids - observed_ids)
            extra = sorted(observed_ids - expected_ids)
            self._add(
                "PM25-DATASET",
                "Historical PM2.5 dataset exists with three locations",
                FAIL,
                f"rows={_format_number(len(frame))}; expected location IDs "
                f"{sorted(expected_ids)}, found {sorted(observed_ids)} "
                f"(missing={missing}, unexpected={extra})",
            )
            return

        names = ", ".join(
            f"{OPENAQ_LOCATIONS[location_id]} ({location_id})"
            for location_id in sorted(observed_ids)
        )
        self._add(
            "PM25-DATASET",
            "Historical PM2.5 dataset exists with three locations",
            PASS,
            f"rows={_format_number(len(frame))}, columns={len(frame.columns)}, "
            f"locations={len(observed_ids)}: {names}",
        )

    def check_weather_dataset(self) -> None:
        frame, error = self._read_csv_dataset(
            "weather",
            WEATHER_HOURLY_CSV,
            list(WEATHER_OUTPUT_COLUMNS),
        )
        if frame is None:
            self._add(
                "NOAA-DATASET",
                "Historical NOAA processed dataset exists and is readable",
                FAIL,
                error or "unavailable",
            )
            return
        self._add(
            "NOAA-DATASET",
            "Historical NOAA processed dataset exists and is readable",
            PASS,
            f"rows={_format_number(len(frame))}, columns={len(frame.columns)}, "
            f"file={_display_path(WEATHER_HOURLY_CSV)}",
        )

    def check_merged_dataset(self) -> None:
        frame, error = self._read_csv_dataset(
            "merged",
            MERGED_HOURLY_CSV,
            list(MERGED_OUTPUT_COLUMNS),
        )
        if frame is None:
            self._add(
                "MERGED-DATASET",
                "Historical merged PM2.5/weather dataset exists and is readable",
                FAIL,
                error or "unavailable",
            )
            return
        self._add(
            "MERGED-DATASET",
            "Historical merged PM2.5/weather dataset exists and is readable",
            PASS,
            f"rows={_format_number(len(frame))}, columns={len(frame.columns)}, "
            f"file={_display_path(MERGED_HOURLY_CSV)}",
        )

    def check_daily_dataset(self) -> None:
        frame, error = self._read_csv_dataset(
            "daily",
            DAILY_FEATURES_CSV,
            list(DAILY_OUTPUT_COLUMNS),
        )
        if frame is None:
            self._add(
                "DAILY-DATASET",
                "Daily feature dataset exists and is readable",
                FAIL,
                error or "unavailable",
            )
            return
        self._add(
            "DAILY-DATASET",
            "Daily feature dataset exists and is readable",
            PASS,
            f"rows={_format_number(len(frame))}, columns={len(frame.columns)}, "
            f"file={_display_path(DAILY_FEATURES_CSV)}",
        )

    # ------------------------------------------------------------------
    # 6. CSV / Parquet readability and row-count equivalence
    # ------------------------------------------------------------------
    def check_csv_parquet_pair(
        self,
        check_id: str,
        label: str,
        frame_key: str,
        csv_path: Path,
        parquet_path: Path,
    ) -> None:
        csv_frame = self.frames.get(frame_key)
        if csv_frame is None:
            self._add(
                check_id,
                f"{label} CSV and Parquet are readable with matching row counts",
                FAIL,
                f"CSV unavailable or unreadable: {_display_path(csv_path)}",
            )
            return

        parquet_frame, parquet_error = self._read_parquet(parquet_path)
        if parquet_frame is None:
            self._add(
                check_id,
                f"{label} CSV and Parquet are readable with matching row counts",
                FAIL,
                parquet_error or f"Parquet unavailable: {_display_path(parquet_path)}",
            )
            return

        csv_rows = len(csv_frame)
        parquet_rows = len(parquet_frame)
        if csv_rows != parquet_rows:
            self._add(
                check_id,
                f"{label} CSV and Parquet are readable with matching row counts",
                FAIL,
                f"row count mismatch: CSV={_format_number(csv_rows)}, "
                f"Parquet={_format_number(parquet_rows)}",
            )
            return

        self._add(
            check_id,
            f"{label} CSV and Parquet are readable with matching row counts",
            PASS,
            f"rows={_format_number(csv_rows)} in both "
            f"{_display_path(csv_path)} and {_display_path(parquet_path)}",
        )

    # ------------------------------------------------------------------
    # 7-8. Duplicate key checks
    # ------------------------------------------------------------------
    def _check_duplicate_keys(
        self,
        check_id: str,
        label: str,
        frame: pd.DataFrame | None,
        key_columns: tuple[str, ...],
        time_column: str,
        *,
        utc: bool,
    ) -> None:
        if frame is None:
            self._add(
                check_id,
                label,
                FAIL,
                "dataset unavailable or unreadable",
            )
            return

        parsed_time = pd.to_datetime(frame[time_column], utc=utc, errors="coerce")
        invalid_times = int(parsed_time.isna().sum())
        if invalid_times:
            self._add(
                check_id,
                label,
                FAIL,
                f"{_format_number(invalid_times)} row(s) have invalid or missing "
                f"'{time_column}' values",
            )
            return

        keys = frame[list(key_columns)].copy()
        keys[time_column] = parsed_time
        missing_keys = int(keys.isna().any(axis=1).sum())
        if missing_keys:
            self._add(
                check_id,
                label,
                FAIL,
                f"{_format_number(missing_keys)} row(s) have missing key values in "
                f"{', '.join(key_columns)}",
            )
            return

        duplicated_mask = keys.duplicated(subset=list(key_columns), keep=False)
        duplicated_rows = int(duplicated_mask.sum())
        if duplicated_rows:
            extra_rows = int(keys.duplicated(subset=list(key_columns), keep="first").sum())
            self._add(
                check_id,
                label,
                FAIL,
                f"{_format_number(duplicated_rows)} row(s) share duplicate keys "
                f"({', '.join(key_columns)}); {_format_number(extra_rows)} extra row(s) "
                f"beyond the first per key",
            )
            return

        self._add(
            check_id,
            label,
            PASS,
            f"0 duplicates in {_format_number(len(frame))} rows "
            f"(key: {', '.join(key_columns)})",
        )

    # ------------------------------------------------------------------
    # 9. Date ranges and missing values
    # ------------------------------------------------------------------
    def _dataset_range(self, key: str, time_column: str, *, utc: bool) -> str:
        frame = self.frames.get(key)
        if frame is None or time_column not in frame.columns:
            return "unavailable"
        parsed = pd.to_datetime(frame[time_column], utc=utc, errors="coerce")
        valid = parsed.dropna()
        if valid.empty:
            return "no valid timestamps"
        if utc:
            return f"{valid.min().isoformat()} -> {valid.max().isoformat()}"
        return f"{valid.min().date().isoformat()} -> {valid.max().date().isoformat()}"

    def report_ranges_and_missing(self) -> None:
        self._section("DATA RANGES AND MISSING VALUES (read-only summary)")
        print(
            "Ranges are reported as observed. No hourly cadence or complete "
            "calendar coverage is assumed."
        )
        print()

        essential_keys = ("pm25", "weather", "merged", "daily")
        available_essential = [key for key in essential_keys if key in self.frames]

        range_rows = [
            ("pm25_hourly", "pm25", "datetime", True),
            ("weather_historical", "weather", "datetime_utc", True),
            ("merged_hourly", "merged", "datetime", True),
            ("daily_features", "daily", "date", False),
        ]
        spark_range = "unavailable"
        if self.spark_frame is not None and "date" in self.spark_frame.columns:
            spark_range = self._dataset_range_from_frame(
                self.spark_frame, "date", utc=False
            )
            range_rows.append(("spark_daily_features", "spark", "date", False))

        print("Date ranges:")
        for label, key, time_column, utc in range_rows:
            if key == "spark":
                value = spark_range
                row_count = len(self.spark_frame) if self.spark_frame is not None else 0
            else:
                value = self._dataset_range(key, time_column, utc=utc)
                frame = self.frames.get(key)
                row_count = len(frame) if frame is not None else 0
            time_kind = "UTC" if utc else "local date"
            print(
                f"  {label:<24} rows={_format_number(row_count):>9} "
                f"({time_kind}): {value}"
            )

        print()
        print("Missing values by dataset:")
        any_missing = False
        datasets: list[tuple[str, pd.DataFrame | None]] = [
            ("pm25_hourly", self.frames.get("pm25")),
            ("weather_historical", self.frames.get("weather")),
            ("merged_hourly", self.frames.get("merged")),
            ("daily_features", self.frames.get("daily")),
            ("spark_daily_features", self.spark_frame),
        ]
        for label, frame in datasets:
            if frame is None:
                print(f"  {label:<24} unavailable")
                continue
            missing_counts = frame.isna().sum()
            non_zero = missing_counts[missing_counts > 0].sort_values(ascending=False)
            total_missing = int(non_zero.sum())
            rows_with_missing = int(frame.isna().any(axis=1).sum())
            if total_missing:
                any_missing = True
                columns_text = ", ".join(
                    f"{column}={_format_number(int(count))}"
                    for column, count in non_zero.items()
                )
                print(
                    f"  {label:<24} rows={_format_number(len(frame)):>9} "
                    f"rows_with_missing={_format_number(rows_with_missing):>9} "
                    f"missing_cells={_format_number(total_missing):>9}"
                )
                print(f"      columns: {columns_text}")
            else:
                print(
                    f"  {label:<24} rows={_format_number(len(frame)):>9} "
                    f"rows_with_missing=        0 missing_cells=        0"
                )

        if len(available_essential) == len(essential_keys):
            self._add(
                "REPORT-RANGES",
                "Date ranges reported for all essential datasets",
                PASS,
                "Date ranges printed for pm25_hourly, weather_historical, "
                "merged_hourly, and daily_features.",
            )
        else:
            missing = [key for key in essential_keys if key not in self.frames]
            self._add(
                "REPORT-RANGES",
                "Date ranges reported for essential datasets",
                WARNING,
                "Range report incomplete because dataset(s) unavailable: "
                + ", ".join(missing),
            )

        if any_missing:
            self._add(
                "REPORT-MISSING",
                "Missing values reported",
                WARNING,
                "Missing values are present and were reported above; they are not "
                "treated as a verification failure (sparse monitoring, missing "
                "weather fields, and unmatched observations can be expected).",
            )
        elif available_essential:
            self._add(
                "REPORT-MISSING",
                "Missing values reported",
                PASS,
                "No missing values were found in the available datasets.",
            )
        else:
            self._add(
                "REPORT-MISSING",
                "Missing values reported",
                WARNING,
                "No datasets were available for a missing-value summary.",
            )

    @staticmethod
    def _dataset_range_from_frame(
        frame: pd.DataFrame,
        time_column: str,
        *,
        utc: bool,
    ) -> str:
        parsed = pd.to_datetime(frame[time_column], utc=utc, errors="coerce").dropna()
        if parsed.empty:
            return "no valid timestamps"
        if utc:
            return f"{parsed.min().isoformat()} -> {parsed.max().isoformat()}"
        return f"{parsed.min().date().isoformat()} -> {parsed.max().date().isoformat()}"

    # ------------------------------------------------------------------
    # 10. PySpark output
    # ------------------------------------------------------------------
    def check_spark_output(self) -> None:
        frame, error = self._read_parquet(SPARK_DAILY_PARQUET)
        if frame is None:
            self._add(
                "SPARK-OUTPUT",
                "PySpark output exists and is readable",
                FAIL,
                error or "unavailable",
            )
            return

        missing = [
            column for column in SPARK_REQUIRED_COLUMNS if column not in frame.columns
        ]
        if missing:
            self._add(
                "SPARK-OUTPUT",
                "PySpark output exists and is readable",
                FAIL,
                "missing required column(s): " + ", ".join(missing),
            )
            return

        self.spark_frame = frame
        self._add(
            "SPARK-OUTPUT",
            "PySpark output exists and is readable",
            PASS,
            f"rows={_format_number(len(frame))}, columns={len(frame.columns)}, "
            f"path={_display_path(SPARK_DAILY_PARQUET)}",
        )

        self._check_duplicate_keys(
            "DUP-SPARK",
            "PySpark daily output has no duplicate location/date records",
            frame,
            ("location_id", "date"),
            "date",
            utc=False,
        )
        self._check_spark_consistency(frame)

    def _check_spark_consistency(self, spark_frame: pd.DataFrame) -> None:
        daily_frame = self.frames.get("daily")
        if daily_frame is None:
            self._add(
                "SPARK-CONSISTENCY",
                "PySpark output matches Pandas daily rows and columns",
                WARNING,
                "Pandas daily dataset is unavailable; comparison skipped.",
            )
            return

        spark_rows, spark_cols = spark_frame.shape
        daily_rows, daily_cols = daily_frame.shape
        same_columns = list(spark_frame.columns) == list(daily_frame.columns)
        if spark_rows == daily_rows and same_columns:
            self._add(
                "SPARK-CONSISTENCY",
                "PySpark output matches Pandas daily rows and columns",
                PASS,
                f"rows={_format_number(spark_rows)}, columns={spark_cols} match "
                f"{_display_path(DAILY_FEATURES_CSV)}.",
            )
            return

        differences: list[str] = []
        if spark_rows != daily_rows:
            differences.append(
                f"rows Spark={_format_number(spark_rows)} vs "
                f"Pandas={_format_number(daily_rows)}"
            )
        if not same_columns:
            differences.append(
                f"columns Spark={spark_cols} vs Pandas={daily_cols}"
            )
        self._add(
            "SPARK-CONSISTENCY",
            "PySpark output matches Pandas daily rows and columns",
            WARNING,
            "; ".join(differences)
            + ". Existence/readability check passed; rerun the spark pipeline "
            "stage to refresh the output if needed.",
        )

    # ------------------------------------------------------------------
    # 11. Automated tests (separate pytest check)
    # ------------------------------------------------------------------
    def check_pytest(self, run_pytest: bool) -> None:
        tests_dir = PROJECT_ROOT / "tests"
        test_files = sorted(tests_dir.glob("test_*.py")) if tests_dir.is_dir() else []
        pytest_available = importlib.util.find_spec("pytest") is not None
        command = f'"{Path(sys.executable)}" -m pytest -q'

        if not run_pytest:
            if test_files and pytest_available:
                self._add(
                    "PYTEST-READY",
                    "Automated tests can be checked separately with pytest",
                    PASS,
                    f"{len(test_files)} test module(s) found and pytest is "
                    f"available. Not run by this script. Run separately: {command}",
                )
            else:
                reasons: list[str] = []
                if not test_files:
                    reasons.append(f"no test_*.py files found under {_display_path(tests_dir)}")
                if not pytest_available:
                    reasons.append("pytest is not installed in this interpreter")
                self._add(
                    "PYTEST-READY",
                    "Automated tests can be checked separately with pytest",
                    WARNING,
                    "; ".join(reasons) + f". Expected command: {command}",
                )
            return

        if not test_files:
            self._add(
                "PYTEST-RUN",
                "Pytest suite execution",
                FAIL,
                f"no test_*.py files found under {_display_path(tests_dir)}",
            )
            return
        if not pytest_available:
            self._add(
                "PYTEST-RUN",
                "Pytest suite execution",
                FAIL,
                "pytest is not installed in this interpreter; "
                f"install it and run: {command}",
            )
            return

        try:
            completed = subprocess.run(
                [sys.executable, "-m", "pytest", "-q"],
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
                timeout=600,
                check=False,
            )
        except Exception as exc:  # pragma: no cover - subprocess environment issue
            self._add(
                "PYTEST-RUN",
                "Pytest suite execution",
                FAIL,
                f"could not run pytest: {exc}",
            )
            return

        def _useful_lines(text: str) -> list[str]:
            lines: list[str] = []
            for raw_line in text.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                # PySpark/JVM shutdown cleanup on Windows can be printed after
                # the pytest summary; keep the report tail readable.
                if line.startswith("SUCCESS: The process with PID"):
                    continue
                lines.append(line)
            return lines

        stdout_lines = _useful_lines(completed.stdout)
        stderr_lines = _useful_lines(completed.stderr)
        output_lines = stdout_lines or stderr_lines
        tail = " | ".join(output_lines[-3:]) if output_lines else "(no output)"
        if completed.returncode == 0:
            self._add(
                "PYTEST-RUN",
                "Pytest suite execution",
                PASS,
                f"exit code 0; {tail}",
            )
        else:
            self._add(
                "PYTEST-RUN",
                "Pytest suite execution",
                FAIL,
                f"exit code {completed.returncode}; {tail}",
            )

    # ------------------------------------------------------------------
    # Main execution and summary
    # ------------------------------------------------------------------
    def run(self, *, run_pytest: bool = False) -> int:
        print("Week 2 historical pipeline verification (read-only)")
        print(f"Project root: {PROJECT_ROOT}")

        self._section("1. RAW INPUT FILES")
        self.check_raw_noaa()
        self.check_raw_openaq()

        self._section("2-5. HISTORICAL PROCESSED DATASETS")
        self.check_pm25_dataset()
        self.check_weather_dataset()
        self.check_merged_dataset()
        self.check_daily_dataset()

        self._section("6. CSV / PARQUET READABILITY AND ROW COUNTS")
        self.check_csv_parquet_pair(
            "PARQUET-NOAA",
            "Historical NOAA weather",
            "weather",
            WEATHER_HOURLY_CSV,
            WEATHER_HOURLY_PARQUET,
        )
        self.check_csv_parquet_pair(
            "PARQUET-MERGED",
            "Historical merged PM2.5/weather",
            "merged",
            MERGED_HOURLY_CSV,
            MERGED_HOURLY_PARQUET,
        )
        self.check_csv_parquet_pair(
            "PARQUET-DAILY",
            "Daily features",
            "daily",
            DAILY_FEATURES_CSV,
            DAILY_FEATURES_PARQUET,
        )

        self._section("7-8. DUPLICATE KEY CHECKS")
        self._check_duplicate_keys(
            "DUP-PM25",
            "PM2.5 hourly data has no duplicate location/timestamp records",
            self.frames.get("pm25"),
            ("location_id", "datetime"),
            "datetime",
            utc=True,
        )
        self._check_duplicate_keys(
            "DUP-WEATHER",
            "NOAA weather data has no duplicate timestamps",
            self.frames.get("weather"),
            ("station_id", "datetime_utc"),
            "datetime_utc",
            utc=True,
        )
        self._check_duplicate_keys(
            "DUP-MERGED",
            "Merged hourly data has no duplicate location/timestamp records",
            self.frames.get("merged"),
            ("location_id", "datetime"),
            "datetime",
            utc=True,
        )
        self._check_duplicate_keys(
            "DUP-DAILY",
            "Daily data has no duplicate location/date records",
            self.frames.get("daily"),
            ("location_id", "date"),
            "date",
            utc=False,
        )

        self._section("10. PYSPARK OUTPUT")
        self.check_spark_output()

        self.report_ranges_and_missing()

        self._section("11. AUTOMATED TESTS (SEPARATE PYTEST CHECK)")
        self.check_pytest(run_pytest=run_pytest)

        counts = Counter(result.status for result in self.results)
        passed = counts[PASS]
        failed = counts[FAIL]
        warned = counts[WARNING]

        self._section("FINAL VERIFICATION SUMMARY")
        print(
            f"Checks: {len(self.results)} total | "
            f"PASS={passed} | FAIL={failed} | WARNING={warned}"
        )

        failed_results = [result for result in self.results if result.status == FAIL]
        warning_results = [result for result in self.results if result.status == WARNING]

        if failed_results:
            print()
            print("Failed checks:")
            for result in failed_results:
                print(f"  - [{result.check_id}] {result.name}: {result.detail}")
        if warning_results:
            print()
            print("Warnings (non-fatal):")
            for result in warning_results:
                print(f"  - [{result.check_id}] {result.name}: {result.detail}")

        print()
        if failed:
            print("Overall status: FAILED (missing or invalid essential outputs)")
            return 1
        if warned:
            print("Overall status: PASSED WITH WARNINGS")
            return 0
        print("Overall status: PASSED")
        return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line options."""
    parser = argparse.ArgumentParser(
        description=(
            "Read-only verification of the Week 2 historical data pipeline. "
            "Never modifies project data."
        )
    )
    parser.add_argument(
        "--run-pytest",
        action="store_true",
        help=(
            "Also execute the pytest suite now. By default the script only "
            "checks that tests and pytest are available and prints the separate "
            "command to run."
        ),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns a non-zero exit code when any check FAILs."""
    args = parse_args(argv)
    verifier = Week2Verifier()
    return verifier.run(run_pytest=args.run_pytest)


if __name__ == "__main__":
    raise SystemExit(main())
