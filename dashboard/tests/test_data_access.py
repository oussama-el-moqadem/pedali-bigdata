
from dashboard.config.settings import (
    MINIO_ENDPOINT,
    MINIO_BUCKET,
    SILVER_HISTORY_PATH,
    SILVER_STREAM_PATH,
    GOLD_TUMBLING_PATH,
    GOLD_SLIDING_PATH,
    GOLD_SESSIONS_PATH,
    GRAPH_ANALYSIS_PATH,
    GRAPHX_ANALYSIS_PATH,
)

from dashboard.services.minio_service import (
    test_minio_connection,
    list_objects,
    path_exists,
)

from dashboard.services.parquet_service import (
    read_parquet,
)

from dashboard.services.delta_service import (
    get_delta_table,
)

from dashboard.services.reports_service import (
    list_json_reports,
    load_report,
)


def section(title):

    print()
    print("=" * 65)
    print(title)
    print("=" * 65)


def main():

    passed = 0

    section("PEDALI - DASHBOARD DATA ACCESS")


    # ==========================================
    # 1. MinIO connection
    # ==========================================

    section("MINIO CONNECTION")

    assert test_minio_connection()

    print(f"Endpoint : {MINIO_ENDPOINT}")
    print(f"Bucket : {MINIO_BUCKET}")

    for item in list_objects():
        print(f"  {item.path}")

    print("[PASS] MinIO connection")

    passed += 1


    # ==========================================
    # 2. Historical Parquet
    # ==========================================

    section("HISTORICAL SILVER DATA")

    history = read_parquet(
        SILVER_HISTORY_PATH
    )

    assert len(history) == 49024

    assert history["city"].nunique() == 4

    completed = history[
        history["status"] == "ENDED"
        ]

    revenue = completed["price_mad"].sum()

    duplicates = history.duplicated(
        subset=["trip_id", "status"]
    ).sum()

    assert len(completed) == 15115

    assert abs(
        float(revenue) - 294120.35
    ) < 0.01

    assert duplicates == 0

    print(f"Historical events : {len(history)}")
    print(f"Completed trips : {len(completed)}")
    print(f"Revenue MAD : {revenue}")
    print(f"Duplicates : {duplicates}")

    print("[PASS] Historical Parquet")

    passed += 1


    # ==========================================
    # 3. Hive partition filtering
    # ==========================================

    section("PARQUET PARTITION FILTERING")

    casablanca = read_parquet(
        SILVER_HISTORY_PATH,
        city="Casablanca"
    )

    assert len(casablanca) == 19969

    assert (
            casablanca["city"] == "Casablanca"
    ).all()

    print(f"Casablanca events : {len(casablanca)}")

    print("[PASS] City partition filtering")

    passed += 1


    # ==========================================
    # 4. Streaming Silver
    # ==========================================

    section("STREAMING SILVER DATA")

    streaming = read_parquet(
        SILVER_STREAM_PATH
    )

    assert len(streaming) > 0

    assert "date" in streaming.columns

    duplicates = streaming.duplicated(
        subset=["trip_id", "status"]
    ).sum()

    assert duplicates == 0

    print(f"Streaming events : {len(streaming)}")

    print(f"Business duplicates : {duplicates}")

    print("[PASS] Streaming Parquet")

    passed += 1


    # ==========================================
    # 5. Gold Delta Lake
    # ==========================================

    section("GOLD DELTA LAKE TABLES")

    delta_paths = {
        "Tumbling": GOLD_TUMBLING_PATH,
        "Sliding": GOLD_SLIDING_PATH,
        "Sessions": GOLD_SESSIONS_PATH,
    }

    for name, path in delta_paths.items():

        table = get_delta_table(path)

        dataframe = table.to_pandas()

        assert len(dataframe) > 0

        print(
            f"[PASS] {name:<12} "
            f"Version: {table.version()} | "
            f"Rows: {len(dataframe)}"
        )

        passed += 1


    # ==========================================
    # 6. Delta Lake Time Travel
    # ==========================================

    section("DELTA TIME TRAVEL")

    latest = get_delta_table(
        GOLD_TUMBLING_PATH
    )

    initial = get_delta_table(
        GOLD_TUMBLING_PATH,
        version=0
    )

    initial_rows = len(initial.to_pandas())

    latest_rows = len(latest.to_pandas())

    assert initial.version() == 0

    assert latest_rows > initial_rows

    print(f"Initial version : {initial.version()}")
    print(f"Initial rows : {initial_rows}")

    print(f"Latest version : {latest.version()}")
    print(f"Latest rows : {latest_rows}")

    print("[PASS] Delta Time Travel")

    passed += 1


    # ==========================================
    # 7. GraphFrames data
    # ==========================================

    section("GRAPHFRAMES DATA")

    candidates = [
        f"{GRAPH_ANALYSIS_PATH}result=station_metrics/",
        f"{GRAPH_ANALYSIS_PATH}station_metrics/",
    ]

    graphframes_path = next(
        (
            path for path in candidates
            if path_exists(path)
        ),
        None,
    )

    assert graphframes_path is not None, (
        "GraphFrames station_metrics path not found"
    )

    graphframes = read_parquet(
        graphframes_path
    )

    assert len(graphframes) == 400

    print(f"Stations : {len(graphframes)}")

    print("[PASS] GraphFrames data")

    passed += 1


    # ==========================================
    # 8. GraphX data
    # ==========================================

    section("GRAPHX DATA")

    graphx_datasets = {
        "degrees": 400,
        "pagerank": 400,
        "connected_components": 400,
        "shortest_paths": 2800,
        "comparison": 400,
        "benchmark": 2,
    }

    for name, expected_rows in graphx_datasets.items():

        path = (
            f"{GRAPHX_ANALYSIS_PATH}"
            f"result={name}/"
        )

        dataframe = read_parquet(path)

        assert len(dataframe) == expected_rows

        print(
            f"[PASS] {name:<25} "
            f"{len(dataframe)} rows"
        )

        passed += 1


    # ==========================================
    # 9. Local JSON reports
    # ==========================================

    section("JSON REPORTS")

    reports = list_json_reports()

    assert len(reports) >= 8

    for filename in reports:

        report = load_report(filename)

        assert isinstance(
            report,
            (dict, list)
        )

        print(f"[PASS] {filename}")

    passed += 1


    # ==========================================
    # Final report
    # ==========================================

    section("FINAL DATA ACCESS REPORT")

    assert passed == 16

    print(f"Tests passed : {passed}/16")

    print("MinIO connection : SUCCESS")
    print("Parquet reading : SUCCESS")
    print("Delta Lake reading : SUCCESS")
    print("Delta Time Travel : SUCCESS")
    print("GraphFrames reading : SUCCESS")
    print("GraphX reading : SUCCESS")
    print("JSON reports : SUCCESS")

    print()
    print("DASHBOARD DATA ACCESS : SUCCESS")
    print("=" * 65)


if __name__ == "__main__":
    main()
