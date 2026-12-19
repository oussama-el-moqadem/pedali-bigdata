
from math import isclose

import pandas as pd

from dashboard.services.benchmark_service import (
    load_benchmark_data,
    get_benchmark_context,
    build_benchmark_runs,
    build_run_statistics,
    build_benchmark_summary,
    calculate_benchmark_kpis,
    filter_benchmark_runs,
    get_initial_rdd_times,
    export_benchmark_csv,
)


def close(first, second):

    return isclose(
        float(first),
        float(second),
        rel_tol=1e-9,
        abs_tol=1e-12,
    )


def main():

    print("=" * 70)
    print("PEDALI - BENCHMARK ANALYTICS TESTS")
    print("=" * 70)

    data = load_benchmark_data()

    context = get_benchmark_context(data)

    runs = build_benchmark_runs(data)

    statistics = build_run_statistics(runs)

    summary = build_benchmark_summary(data)

    kpi = calculate_benchmark_kpis(
        summary,
        runs,
    )

    tests = []

    def check(name, condition):

        assert condition, f"[FAIL] {name}"

        tests.append(name)

        print(f"[PASS] {name}")


    # 1. Report access

    check(
        "All benchmark reports",
        set(data) == {
            "rdd",
            "sql",
            "graph_raw",
            "graph_summary",
        },
        )


    # 2. Event integrity

    rdd = data["rdd"]

    check(
        "Historical event integrity",
        rdd["raw_events"] == 50000
        and rdd["unique_events"] == 49024
        and rdd["duplicates_removed"] == 976
        and (
                rdd["raw_events"]
                - rdd["duplicates_removed"]
                == rdd["unique_events"]
        ),
        )


    # 3. Dataset consistency

    silver = data["sql"]["silver"]

    check(
        "RDD SQL and Silver consistency",
        rdd["completed_trips"] == 15115
        and rdd["completed_trips"]
        == silver["completed_trips"]
        == data["sql"]["completed_trips"]
        and silver["events"] == rdd["unique_events"]
        and rdd["stations"] == 400,
        )


    # 4. Revenue

    revenue_by_city = sum(
        item["revenue_mad"]
        for item in rdd["revenue_by_city"]
    )

    check(
        "Revenue consistency",
        close(
            revenue_by_city,
            rdd["total_revenue_mad"],
        )
        and close(
            silver["total_revenue_mad"],
            rdd["total_revenue_mad"],
        ),
        )


    # 5. Execution environment

    check(
        "Benchmark environment",
        context["spark_version"] == "3.5.9"
        and context["sql_partitions"] == 4
        and context["sql_repetitions"] == 5
        and context["sql_aqe_enabled"] is False,
        )


    # 6. Benchmark comparison count

    check(
        "Six benchmark comparisons",
        len(summary) == 6
        and summary["family"].nunique() == 3,
        )


    # 7. Raw measures

    check(
        "Raw benchmark measures",
        len(runs) == 60
        and len(data["graph_raw"]) == 10,
        )


    # 8. Raw run uniqueness

    check(
        "Run uniqueness",
        not runs.duplicated(
            [
                "family",
                "operation",
                "engine",
                "run",
            ]
        ).any(),
    )


    # 9. Number of repetitions

    grouped_runs = runs.groupby(
        ["family", "operation", "engine"]
    )["run"]

    check(
        "Five repetitions per method",
        len(grouped_runs) == 12
        and all(
            sorted(group.tolist())
            == [1, 2, 3, 4, 5]
            for _, group in grouped_runs
        ),
        )


    # 10. Positive execution times

    check(
        "Execution time integrity",
        runs["seconds"].notna().all()
        and (runs["seconds"] > 0).all()
        and (
                runs["seconds"] < float("inf")
        ).all(),
        )


    # 11. SQL median validation

    sql_valid = []

    for item in data["sql"]["rdd_vs_dataframe"]:

        result = summary[
            (summary["family"] == "RDD vs DataFrame")
            & (
                    summary["operation"]
                    == item["operation"]
            )
            ].iloc[0]

        sql_valid.append(
            close(
                result["reference_median_s"],
                item["rdd_median_s"],
            )
            and close(
                result["compared_median_s"],
                item["dataframe_median_s"],
            )
            and close(
                result["speedup"],
                item["speedup"],
            )
        )

    check(
        "RDD DataFrame median and speedup validation",
        all(sql_valid),
    )


    # 12. SQL result equivalence

    sql_summary = summary[
        summary["family"] == "RDD vs DataFrame"
        ]

    check(
        "RDD DataFrame result equivalence",
        len(sql_summary) == 3
        and sql_summary["results_equal"].eq(True).all(),
        )


    # 13. UDF vs Native validation

    udf = data["sql"]["udf_vs_native"]

    udf_summary = summary[
        summary["family"] == "UDF vs Native"
        ].iloc[0]

    check(
        "UDF Native median and speedup validation",
        close(
            udf_summary["reference_median_s"],
            udf["udf_median_s"],
        )
        and close(
            udf_summary["compared_median_s"],
            udf["native_median_s"],
        )
        and close(
            udf_summary["speedup"],
            udf["speedup"],
        ),
        )


    # 14. Graph benchmark validation

    graph_valid = []

    for item in data["graph_summary"]:

        result = summary[
            (
                    summary["family"]
                    == "GraphFrames vs GraphX"
            )
            & (
                    summary["operation"]
                    == item["algorithm"]
            )
            ].iloc[0]

        graph_valid.append(
            close(
                result["reference_median_s"],
                item["graphframes_median_s"],
            )
            and close(
                result["compared_median_s"],
                item["graphx_median_s"],
            )
            and close(
                result["reference_min_s"],
                item["graphframes_min_s"],
            )
            and close(
                result["reference_max_s"],
                item["graphframes_max_s"],
            )
            and close(
                result["compared_min_s"],
                item["graphx_min_s"],
            )
            and close(
                result["compared_max_s"],
                item["graphx_max_s"],
            )
            and close(
                result["speedup"],
                item["graphx_speedup"],
            )
            and close(
                result["time_reduction_pct"],
                item["graphx_time_reduction_pct"],
            )
            and result["winner"] == item["winner"]
        )

    check(
        "GraphFrames GraphX benchmark validation",
        all(graph_valid),
    )


    # 15. Time reduction calculation

    reduction_checks = [

        close(
            row.time_reduction_pct,
            (1 - 1 / row.speedup) * 100,
            )

        for row in summary.itertuples(
            index=False
        )
    ]

    check(
        "Time reduction consistency",
        all(reduction_checks),
    )


    # 16. Statistical integrity

    check(
        "Run statistics",
        len(statistics) == 12
        and (statistics["std_s"] >= 0).all()
        and (statistics["cv_pct"] >= 0).all()
        and (
                statistics["min_s"]
                <= statistics["median_s"]
        ).all()
        and (
                statistics["median_s"]
                <= statistics["max_s"]
        ).all(),
        )


    # 17. Global KPI and filtering

    graph_runs = filter_benchmark_runs(
        runs,
        family="GraphFrames vs GraphX",
    )

    pagerank_runs = filter_benchmark_runs(
        runs,
        family="GraphFrames vs GraphX",
        operation="PageRank",
    )

    initial_times = get_initial_rdd_times(data)

    empty = calculate_benchmark_kpis(
        summary.iloc[0:0],
        runs.iloc[0:0],
    )

    check(
        "Global KPI filtering and initial RDD results",
        kpi["comparisons"] == 6
        and kpi["total_runs"] == 60
        and kpi["compared_engine_wins"] == 6
        and kpi["best_operation"] == "Degrees"
        and kpi["best_engine"] == "GraphX"
        and kpi["best_speedup"] == 4.0
        and len(graph_runs) == 20
        and len(pagerank_runs) == 10
        and len(initial_times) == 4
        and (initial_times["seconds"] > 0).all()
        and empty["comparisons"] == 0,
        )


    # 18. CSV export

    summary_csv = export_benchmark_csv(summary)
    runs_csv = export_benchmark_csv(runs)

    check(
        "CSV exports",
        isinstance(summary_csv, bytes)
        and isinstance(runs_csv, bytes)
        and len(summary_csv) > 0
        and len(runs_csv) > 0,
        )


    # ======================================================
    # FINAL REPORT
    # ======================================================

    print("\nBENCHMARK ENVIRONMENT")

    for key, value in context.items():
        print(f"{key:35s} : {value}")

    print("\nGLOBAL BENCHMARK KPI")

    for key, value in kpi.items():
        print(f"{key:35s} : {value}")

    print("\nBENCHMARK COMPARISON")

    print(
        summary[
            [
                "family",
                "operation",
                "reference_median_s",
                "compared_median_s",
                "speedup",
                "time_reduction_pct",
                "winner",
            ]
        ].round(4).to_string(index=False)
    )

    print("\nEXECUTION STABILITY")

    print(
        statistics[
            [
                "operation",
                "engine",
                "runs",
                "median_s",
                "min_s",
                "max_s",
                "std_s",
                "cv_pct",
            ]
        ].round(4).to_string(index=False)
    )

    print("\nINITIAL RDD EXECUTION TIMES")

    print(
        initial_times.round(4).to_string(
            index=False
        )
    )

    print("\n" + "=" * 70)
    print("FINAL BENCHMARK ANALYTICS REPORT")
    print("=" * 70)
    print(f"Tests passed : {len(tests)}/18")
    print("BENCHMARK ANALYTICS SERVICE : SUCCESS")
    print("=" * 70)


if __name__ == "__main__":
    main()
