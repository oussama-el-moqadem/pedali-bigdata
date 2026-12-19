
from math import isclose

from dashboard.services.batch_service import (
    load_completed_trips,
    filter_trips,
    calculate_batch_kpis,
    analytics_by_city,
    analytics_by_vehicle,
    analytics_by_city_vehicle,
    analytics_by_zone,
    analytics_by_city_zone,
    top_start_stations,
    analytics_by_trip_band,
    daily_activity,
    hourly_activity,
    export_trips_csv,
)


def main():

    print("=" * 65)
    print("PEDALI - BATCH ANALYTICS TESTS")
    print("=" * 65)

    trips = load_completed_trips()

    kpis = calculate_batch_kpis(trips)

    print("\nGLOBAL BATCH KPI")
    print("-" * 65)

    for name, value in kpis.items():

        print(f"{name:28} : {value}")

    # ========================================================
    # TEST 1 - COMPLETED TRIPS
    # ========================================================

    assert len(trips) == 15115
    assert trips["status"].eq("ENDED").all()
    assert not trips["trip_id"].duplicated().any()

    print("\n[PASS] Completed trips integrity")

    # ========================================================
    # TEST 2 - REVENUE
    # ========================================================

    assert isclose(
        kpis["total_revenue"],
        294120.35,
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] Total revenue")

    # ========================================================
    # TEST 3 - AVERAGE DURATION
    # ========================================================

    assert isclose(
        kpis["average_duration_min"],
        24.57,
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] Average duration")

    # ========================================================
    # TEST 4 - CITY AGGREGATION
    # ========================================================

    city_stats = analytics_by_city(trips)

    assert len(city_stats) == 4

    assert (
            city_stats["completed_trips"].sum()
            == len(trips)
    )

    assert isclose(
        city_stats["revenue_mad"].sum(),
        kpis["total_revenue"],
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] City aggregation")

    # ========================================================
    # TEST 5 - VEHICLE AGGREGATION
    # ========================================================

    vehicle_stats = analytics_by_vehicle(trips)

    expected_vehicles = {
        "EBIKE": 6395,
        "BIKE": 5118,
        "SCOOTER": 3602,
    }

    actual_vehicles = dict(
        zip(
            vehicle_stats["vehicle_type"],
            vehicle_stats["completed_trips"],
        )
    )

    assert actual_vehicles == expected_vehicles

    print("[PASS] Vehicle aggregation")

    # ========================================================
    # TEST 6 - CITY AND VEHICLE
    # ========================================================

    city_vehicle_stats = analytics_by_city_vehicle(trips)

    assert (
            city_vehicle_stats["completed_trips"].sum()
            == len(trips)
    )

    print("[PASS] City and vehicle analytics")

    # ========================================================
    # TEST 7 - ZONE AGGREGATION
    # ========================================================

    zone_stats = analytics_by_zone(trips)

    assert (
            zone_stats["completed_trips"].sum()
            == len(trips)
    )

    print("[PASS] Zone aggregation")

    # ========================================================
    # TEST 8 - CITY AND ZONE
    # ========================================================

    city_zone_stats = analytics_by_city_zone(trips)

    assert (
            city_zone_stats["completed_trips"].sum()
            == len(trips)
    )

    print("[PASS] City and zone analytics")

    # ========================================================
    # TEST 9 - TOP 5 STATIONS
    # ========================================================

    top5 = top_start_stations(trips)

    expected_top_counts = (
        trips.groupby("start_station")
        .size()
        .sort_values(ascending=False)
        .head(5)
        .tolist()
    )

    assert len(top5) == 5

    assert (
            top5["completed_trips"].tolist()
            == expected_top_counts
    )

    print("[PASS] Top 5 stations")

    # ========================================================
    # TEST 10 - TRIP BANDS
    # ========================================================

    band_stats = analytics_by_trip_band(trips)

    assert trips["trip_band"].notna().all()

    assert (
            band_stats["completed_trips"].sum()
            == len(trips)
    )

    print("[PASS] Trip band aggregation")

    # ========================================================
    # TEST 11 - TEMPORAL ANALYTICS
    # ========================================================

    daily = daily_activity(trips)
    hourly = hourly_activity(trips)

    assert daily["completed_trips"].sum() == len(trips)
    assert hourly["completed_trips"].sum() == len(trips)
    assert hourly["hour"].between(0, 23).all()

    print("[PASS] Daily and hourly analytics")

    # ========================================================
    # TEST 12 - CITY FILTER
    # ========================================================

    casablanca = filter_trips(
        trips,
        city="Casablanca",
    )

    casablanca_kpis = calculate_batch_kpis(casablanca)

    assert len(casablanca) == 6054

    assert isclose(
        casablanca_kpis["total_revenue"],
        118596.49,
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] City filter")

    # ========================================================
    # TEST 13 - VEHICLE FILTER
    # ========================================================

    ebikes = filter_trips(
        trips,
        vehicle_types=["EBIKE"],
    )

    assert len(ebikes) == 6395
    assert ebikes["vehicle_type"].eq("EBIKE").all()

    print("[PASS] Vehicle filter")

    # ========================================================
    # TEST 14 - COMBINED FILTERS
    # ========================================================

    filtered = filter_trips(
        trips,
        city="Casablanca",
        vehicle_types=["EBIKE"],
        zone_types=["residentiel"],
    )

    expected = trips.loc[
        (trips["city"] == "Casablanca")
        & (trips["vehicle_type"] == "EBIKE")
        & (trips["start_zone_type"] == "residentiel")
        ]

    assert len(filtered) == len(expected)

    print("[PASS] Combined filters")

    # ========================================================
    # TEST 15 - DATE FILTER
    # ========================================================

    first_day = trips["event_date"].min()

    first_day_trips = filter_trips(
        trips,
        start_date=first_day,
        end_date=first_day,
    )

    assert len(first_day_trips) > 0

    assert first_day_trips["event_date"].eq(
        first_day
    ).all()

    print("[PASS] Date filter")

    # ========================================================
    # TEST 16 - EMPTY RESULT
    # ========================================================

    empty = filter_trips(
        trips,
        vehicle_types=[],
    )

    empty_kpis = calculate_batch_kpis(empty)

    assert empty.empty
    assert empty_kpis["completed_trips"] == 0
    assert empty_kpis["total_revenue"] == 0.0

    print("[PASS] Empty dataset handling")

    # ========================================================
    # TEST 17 - CSV EXPORT
    # ========================================================

    csv_data = export_trips_csv(casablanca)

    assert isinstance(csv_data, bytes)

    assert csv_data.startswith(b"\xef\xbb\xbf")

    assert "trip_id" in csv_data.decode("utf-8-sig")

    print("[PASS] CSV export")

    # ========================================================
    # REPORT
    # ========================================================

    print("\nREVENUE AND TRIPS BY CITY")
    print(city_stats.to_string(index=False))

    print("\nDURATION BY CITY AND VEHICLE")
    print(city_vehicle_stats.to_string(index=False))

    print("\nZONE ANALYTICS")
    print(zone_stats.to_string(index=False))

    print("\nTOP 5 START STATIONS")
    print(top5.to_string(index=False))

    print("\nTRIP BAND ANALYTICS")
    print(band_stats.to_string(index=False))

    print("\nHISTORICAL PERIOD")
    print("Start date :", trips["event_date"].min())
    print("End date   :", trips["event_date"].max())

    print("\n" + "=" * 65)
    print("FINAL BATCH ANALYTICS REPORT")
    print("=" * 65)
    print("Tests passed : 17/17")
    print("BATCH ANALYTICS SERVICE : SUCCESS")
    print("=" * 65)


if __name__ == "__main__":
    main()
