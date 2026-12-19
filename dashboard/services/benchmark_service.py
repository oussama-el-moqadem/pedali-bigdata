
import json

from pathlib import Path

import pandas as pd


# ==========================================================
# CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RESULTS_DIRECTORY = PROJECT_ROOT / "data" / "results"

REPORTS = {
    "rdd": "rdd_results.json",
    "sql": "sql_benchmark_results.json",
    "graph_raw": "graph_benchmark_raw.json",
    "graph_summary": "graph_benchmark_results.json",
}

BENCHMARK_ENGINES = {
    "RDD vs DataFrame": ("RDD", "DataFrame"),
    "UDF vs Native": ("Python UDF", "Spark Native"),
    "GraphFrames vs GraphX": ("GraphFrames", "GraphX"),
}


# ==========================================================
# DATA LOADING
# ==========================================================

def load_benchmark_data():

    reports = {}

    for name, filename in REPORTS.items():

        path = RESULTS_DIRECTORY / filename

        with path.open(
                mode="r",
                encoding="utf-8-sig",
        ) as file:
            reports[name] = json.load(file)

    return reports


# ==========================================================
# BENCHMARK CONTEXT
# ==========================================================

def get_benchmark_context(data):

    rdd = data["rdd"]
    sql = data["sql"]

    return {
        "spark_version": sql["spark_version"],
        "raw_events": rdd["raw_events"],
        "unique_events": rdd["unique_events"],
        "completed_trips": sql["completed_trips"],
        "stations": rdd["stations"],
        "sql_partitions": sql["partitions"],
        "sql_repetitions": sql["repetitions"],
        "sql_aqe_enabled": (
            sql["aqe_enabled_during_benchmark"]
        ),
        "silver_write_time_s": (
            sql["silver"]["write_time_s"]
        ),
        "silver_path": sql["silver"]["path"],
    }


# ==========================================================
# NORMALIZE RAW BENCHMARK RUNS
# ==========================================================

def build_benchmark_runs(data):

    rows = []

    def add_runs(
            family,
            operation,
            engine,
            times,
    ):

        for run, seconds in enumerate(
                times,
                start=1,
        ):

            rows.append({
                "family": family,
                "operation": operation,
                "engine": engine,
                "run": run,
                "seconds": float(seconds),
            })

    # RDD vs DataFrame

    for benchmark in data["sql"]["rdd_vs_dataframe"]:

        operation = benchmark["operation"]

        add_runs(
            "RDD vs DataFrame",
            operation,
            "RDD",
            benchmark["rdd_times_s"],
        )

        add_runs(
            "RDD vs DataFrame",
            operation,
            "DataFrame",
            benchmark["dataframe_times_s"],
        )

    # Python UDF vs Spark Native

    udf = data["sql"]["udf_vs_native"]

    add_runs(
        "UDF vs Native",
        "Trip band classification",
        "Python UDF",
        udf["udf_times_s"],
    )

    add_runs(
        "UDF vs Native",
        "Trip band classification",
        "Spark Native",
        udf["native_times_s"],
    )

    # GraphFrames vs GraphX

    for benchmark in data["graph_raw"]:

        rows.append({
            "family": "GraphFrames vs GraphX",
            "operation": benchmark["algorithm"],
            "engine": "GraphFrames",
            "run": int(benchmark["run"]),
            "seconds": float(
                benchmark["graphframes_seconds"]
            ),
        })

        rows.append({
            "family": "GraphFrames vs GraphX",
            "operation": benchmark["algorithm"],
            "engine": "GraphX",
            "run": int(benchmark["run"]),
            "seconds": float(
                benchmark["graphx_seconds"]
            ),
        })

    result = pd.DataFrame(rows)

    result["milliseconds"] = (
            result["seconds"] * 1000
    )

    return result


# ==========================================================
# EXECUTION STATISTICS
# ==========================================================

def build_run_statistics(runs):

    statistics = (
        runs.groupby(
            ["family", "operation", "engine"],
            as_index=False,
        )
        .agg(
            runs=("seconds", "size"),
            mean_s=("seconds", "mean"),
            median_s=("seconds", "median"),
            min_s=("seconds", "min"),
            max_s=("seconds", "max"),
            std_s=("seconds", "std"),
        )
    )

    statistics["std_s"] = (
        statistics["std_s"].fillna(0)
    )

    statistics["cv_pct"] = (
        statistics["std_s"]
        .div(statistics["mean_s"].where(
            statistics["mean_s"] > 0
        ))
        .mul(100)
    )

    statistics["range_s"] = (
            statistics["max_s"]
            - statistics["min_s"]
    )

    return statistics


# ==========================================================
# BENCHMARK COMPARISON
# ==========================================================

def build_benchmark_summary(data):

    runs = build_benchmark_runs(data)

    statistics = build_run_statistics(runs)

    equality_results = {
        item["operation"]: item["results_equal"]
        for item in data["sql"]["rdd_vs_dataframe"]
    }

    comparisons = []

    for family, engines in BENCHMARK_ENGINES.items():

        reference_engine, compared_engine = engines

        family_statistics = statistics[
            statistics["family"] == family
            ]

        operations = (
            family_statistics["operation"]
            .drop_duplicates()
            .tolist()
        )

        for operation in operations:

            operation_statistics = family_statistics[
                family_statistics["operation"]
                == operation
                ]

            reference = operation_statistics[
                operation_statistics["engine"]
                == reference_engine
                ].iloc[0]

            compared = operation_statistics[
                operation_statistics["engine"]
                == compared_engine
                ].iloc[0]

            reference_time = float(
                reference["median_s"]
            )

            compared_time = float(
                compared["median_s"]
            )

            if reference_time <= 0 or compared_time <= 0:
                raise ValueError(
                    f"Invalid benchmark duration: "
                    f"{family} / {operation}"
                )

            speedup = reference_time / compared_time

            reduction = (
                    (reference_time - compared_time)
                    / reference_time
                    * 100
            )

            if compared_time < reference_time:
                winner = compared_engine

            elif reference_time < compared_time:
                winner = reference_engine

            else:
                winner = "Equal"

            comparisons.append({
                "family": family,
                "operation": operation,
                "reference_engine": reference_engine,
                "compared_engine": compared_engine,
                "reference_runs": int(reference["runs"]),
                "compared_runs": int(compared["runs"]),
                "reference_median_s": reference_time,
                "compared_median_s": compared_time,
                "reference_min_s": float(reference["min_s"]),
                "reference_max_s": float(reference["max_s"]),
                "compared_min_s": float(compared["min_s"]),
                "compared_max_s": float(compared["max_s"]),
                "speedup": speedup,
                "time_reduction_pct": reduction,
                "winner": winner,
                "results_equal": (
                    equality_results.get(operation)
                    if family == "RDD vs DataFrame"
                    else None
                ),
            })

    return pd.DataFrame(comparisons)


# ==========================================================
# GLOBAL KPI
# ==========================================================

def calculate_benchmark_kpis(summary, runs):

    if summary.empty:

        return {
            "comparisons": 0,
            "total_runs": len(runs),
            "benchmark_families": 0,
            "compared_engine_wins": 0,
            "best_speedup": 0.0,
            "best_operation": None,
            "best_engine": None,
            "maximum_time_reduction_pct": 0.0,
        }

    best = summary.loc[
        summary["speedup"].idxmax()
    ]

    wins = (
            summary["winner"]
            == summary["compared_engine"]
    ).sum()

    return {
        "comparisons": len(summary),
        "total_runs": len(runs),
        "benchmark_families": int(
            summary["family"].nunique()
        ),
        "compared_engine_wins": int(wins),
        "best_speedup": round(
            float(best["speedup"]),
            2,
        ),
        "best_operation": best["operation"],
        "best_engine": best["compared_engine"],
        "maximum_time_reduction_pct": round(
            float(
                summary["time_reduction_pct"].max()
            ),
            2,
        ),
    }


# ==========================================================
# FILTERING
# ==========================================================

def filter_benchmark_runs(
        runs,
        family=None,
        operation=None,
):

    result = runs.copy()

    if family is not None:

        result = result[
            result["family"] == family
            ]

    if operation is not None:

        result = result[
            result["operation"] == operation
            ]

    return result.reset_index(drop=True)


# ==========================================================
# INITIAL RDD EXECUTION
# ==========================================================

def get_initial_rdd_times(data):

    labels = {
        "revenue": "Revenue by city",
        "duration": "Average duration",
        "top5": "Top 5 stations",
        "full_dag": "Full DAG",
    }

    rows = []

    for operation, seconds in (
            data["rdd"]["execution_times_s"].items()
    ):

        rows.append({
            "operation": labels.get(
                operation,
                operation,
            ),
            "seconds": float(seconds),
        })

    return pd.DataFrame(rows)


# ==========================================================
# CSV EXPORT
# ==========================================================

def export_benchmark_csv(dataframe):

    return dataframe.to_csv(
        index=False
    ).encode("utf-8-sig")
