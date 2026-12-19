
from math import isclose

from dashboard.services.streaming_service import (
    load_streaming_data,
    load_gold_table,
    calculate_streaming_kpis,
    streaming_events_by_city_status,
    calculate_tumbling_kpis,
    tumbling_by_city,
    latest_sliding_by_city,
    calculate_session_kpis,
    sessions_by_user,
    filter_streaming_data,
    filter_sessions,
    load_delta_history,
    compare_delta_versions,
)


def main():

    print("=" * 70)
    print("PEDALI - STREAMING ANALYTICS TESTS")
    print("=" * 70)

    data = load_streaming_data()

    silver = data["silver"]
    tumbling = data["tumbling"]
    sliding = data["sliding"]
    sessions = data["sessions"]

    print("\nDATASET INFORMATION")

    print("Silver events :", len(silver))
    print("Tumbling rows :", len(tumbling))
    print("Sliding rows  :", len(sliding))
    print("Session rows  :", len(sessions))
    print("Delta versions:", data["versions"])

    # ========================================================
    # TEST 1 - SILVER INTEGRITY
    # ========================================================

    assert len(silver) > 0

    assert not silver.duplicated(
        subset=["trip_id", "status"]
    ).any()

    print("\n[PASS] Silver streaming integrity")

    # ========================================================
    # TEST 2 - SILVER KPI
    # ========================================================

    silver_kpis = calculate_streaming_kpis(silver)

    assert silver_kpis["total_events"] == len(silver)

    assert (
            silver_kpis["completed_trips"]
            == silver["status"].eq("ENDED").sum()
    )

    assert 0 <= silver_kpis["fault_rate_pct"] <= 100

    assert (
            0 <= silver_kpis["cancellation_rate_pct"] <= 100
    )

    print("[PASS] Silver streaming KPI")

    # ========================================================
    # TEST 3 - SILVER AGGREGATION
    # ========================================================

    status_stats = (
        streaming_events_by_city_status(silver)
    )

    assert (
            status_stats["event_count"].sum()
            == len(silver)
    )

    print("[PASS] City and status aggregation")

    # ========================================================
    # TEST 4 - GOLD DELTA ACCESS
    # ========================================================

    assert not tumbling.empty
    assert not sliding.empty
    assert not sessions.empty

    print("[PASS] Gold Delta tables access")

    # ========================================================
    # TEST 5 - TUMBLING WINDOW
    # ========================================================

    tumbling_seconds = (
            tumbling["window_end"]
            - tumbling["window_start"]
    ).dt.total_seconds()

    assert tumbling_seconds.eq(600).all()

    assert (
            tumbling["window_start"].dt.minute % 10
    ).eq(0).all()

    assert not tumbling.duplicated(
        subset=["city", "window_start", "window_end"]
    ).any()

    print("[PASS] Tumbling window alignment")

    # ========================================================
    # TEST 6 - TUMBLING KPI
    # ========================================================

    tumbling_kpis = calculate_tumbling_kpis(tumbling)

    city_stats = tumbling_by_city(tumbling)

    assert (
            city_stats["completed_trips"].sum()
            == tumbling_kpis["completed_trips"]
    )

    assert isclose(
        city_stats["revenue_mad"].sum(),
        tumbling_kpis["revenue_mad"],
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] Tumbling KPI consistency")

    # ========================================================
    # TEST 7 - SLIDING WINDOW
    # ========================================================

    sliding_seconds = (
            sliding["window_end"]
            - sliding["window_start"]
    ).dt.total_seconds()

    assert sliding_seconds.eq(600).all()

    assert (
            sliding["window_start"].dt.minute % 5
    ).eq(0).all()

    print("[PASS] Sliding window alignment")

    # ========================================================
    # TEST 8 - SLIDING RATES
    # ========================================================

    assert sliding["total_events"].gt(0).all()

    expected_fault_rate = (
            sliding["fault_events"]
            / sliding["total_events"]
            * 100
    )

    expected_cancel_rate = (
            sliding["cancelled_events"]
            / sliding["total_events"]
            * 100
    )

    assert (
            sliding["fault_rate_pct"]
            - expected_fault_rate
    ).abs().le(0.01).all()

    assert (
            sliding["cancellation_rate_pct"]
            - expected_cancel_rate
    ).abs().le(0.01).all()

    print("[PASS] Sliding fault and cancellation rates")

    # ========================================================
    # TEST 9 - LATEST SLIDING WINDOWS
    # ========================================================

    latest_rates = latest_sliding_by_city(sliding)

    assert not latest_rates["city"].duplicated().any()

    for _, row in latest_rates.iterrows():

        expected_end = sliding.loc[
            sliding["city"] == row["city"],
            "window_end",
        ].max()

        assert row["window_end"] == expected_end

    print("[PASS] Latest sliding window by city")

    # ========================================================
    # TEST 10 - SESSION INTEGRITY
    # ========================================================

    session_seconds = (
            sessions["session_end"]
            - sessions["session_start"]
    ).dt.total_seconds()

    assert (
            session_seconds
            - sessions["session_duration_s"]
    ).abs().le(1).all()

    assert (
            sessions["session_duration_s"] >= 300
    ).all()

    assert (
            sessions["completed_trips"]
            <= sessions["total_events"]
    ).all()

    print("[PASS] Session window integrity")

    # ========================================================
    # TEST 11 - SESSION KPI
    # ========================================================

    session_kpis = calculate_session_kpis(sessions)

    user_stats = sessions_by_user(sessions)

    assert (
            user_stats["sessions"].sum()
            == len(sessions)
    )

    assert (
            user_stats["completed_trips"].sum()
            == session_kpis["completed_trips"]
    )

    print("[PASS] Session KPI consistency")

    # ========================================================
    # TEST 12 - CITY FILTER
    # ========================================================

    casablanca = filter_streaming_data(
        silver,
        time_column="event_time",
        city="Casablanca",
    )

    assert len(casablanca) > 0

    assert casablanca["city"].eq(
        "Casablanca"
    ).all()

    print("[PASS] City filtering")

    # ========================================================
    # TEST 13 - TEMPORAL FILTER
    # ========================================================

    first_day = (
        silver["event_time"].dt.date.min()
    )

    day_data = filter_streaming_data(
        silver,
        time_column="event_time",
        start_date=first_day,
        end_date=first_day,
    )

    assert not day_data.empty

    assert day_data["event_time"].dt.date.eq(
        first_day
    ).all()

    print("[PASS] Date filtering")

    # ========================================================
    # TEST 14 - SESSION USER FILTER
    # ========================================================

    user_id = sessions.iloc[0]["user_id"]

    selected_sessions = filter_sessions(
        sessions,
        user_id=user_id,
    )

    assert not selected_sessions.empty

    assert selected_sessions["user_id"].eq(
        user_id
    ).all()

    print("[PASS] Session user filtering")

    # ========================================================
    # TEST 15 - DELTA HISTORY
    # ========================================================

    for name, version in data["versions"].items():

        history = load_delta_history(name)

        assert not history.empty

        assert version in history["version"].values

    print("[PASS] Delta history")

    # ========================================================
    # TEST 16 - DELTA VERSION 3 SNAPSHOTS
    # ========================================================

    expected_rows = {
        "tumbling": 16,
        "sliding": 42,
        "sessions": 2109,
    }

    for name, rows in expected_rows.items():

        snapshot = load_gold_table(
            name,
            version=3,
        )

        assert len(snapshot) == rows

    print("[PASS] Delta version 3 snapshots")

    # ========================================================
    # TEST 17 - DELTA TIME TRAVEL
    # ========================================================

    comparison = compare_delta_versions(
        "tumbling",
        old_version=0,
        new_version=3,
    )

    assert comparison["old_rows"] == 0
    assert comparison["new_rows"] == 16
    assert comparison["net_row_change"] == 16

    print("[PASS] Delta Time Travel")

    # ========================================================
    # TEST 18 - EMPTY DATA HANDLING
    # ========================================================

    empty_kpis = calculate_streaming_kpis(
        silver.iloc[0:0]
    )

    empty_tumbling = calculate_tumbling_kpis(
        tumbling.iloc[0:0]
    )

    empty_sessions = calculate_session_kpis(
        sessions.iloc[0:0]
    )

    assert empty_kpis["total_events"] == 0
    assert empty_tumbling["completed_trips"] == 0
    assert empty_sessions["total_sessions"] == 0

    print("[PASS] Empty dataset handling")

    # ========================================================
    # FINAL BUSINESS REPORT
    # ========================================================

    print("\nSILVER STREAMING KPI")

    for name, value in silver_kpis.items():

        print(f"{name:35} : {value}")

    print("\nTUMBLING KPI")

    for name, value in tumbling_kpis.items():

        print(f"{name:35} : {value}")

    print("\nTUMBLING KPI BY CITY")

    print(
        city_stats.to_string(index=False)
    )

    print("\nLATEST SLIDING WINDOWS BY CITY")

    print(
        latest_rates.to_string(index=False)
    )

    print("\nSESSION KPI")

    for name, value in session_kpis.items():

        print(f"{name:35} : {value}")

    print("\nDELTA TIME TRAVEL")

    for name, value in comparison.items():

        print(f"{name:35} : {value}")

    print("\n" + "=" * 70)
    print("FINAL STREAMING ANALYTICS REPORT")
    print("=" * 70)
    print("Tests passed : 18/18")
    print("STREAMING ANALYTICS SERVICE : SUCCESS")
    print("=" * 70)


if __name__ == "__main__":
    main()
