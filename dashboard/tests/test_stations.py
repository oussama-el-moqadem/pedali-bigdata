
from math import isclose

from dashboard.services.station_service import (
    load_station_data,
    filter_stations,
    calculate_station_kpis,
    stations_by_city,
    stations_by_zone,
    top_active_stations,
    top_deficit_stations,
    top_surplus_stations,
)


def main():

    print("=" * 70)
    print("PEDALI - STATION ANALYTICS TESTS")
    print("=" * 70)

    stations = load_station_data()

    kpis = calculate_station_kpis(stations)

    # ========================================================
    # TEST 1 - STATION INTEGRITY
    # ========================================================

    assert len(stations) == 400

    assert not stations[
        "station_id"
    ].duplicated().any()

    print("[PASS] Station integrity")

    # ========================================================
    # TEST 2 - GEOGRAPHICAL DISTRIBUTION
    # ========================================================

    city_stats = stations_by_city(stations)

    assert len(city_stats) == 4

    assert (
            city_stats["station_count"] == 100
    ).all()

    print("[PASS] Geographical distribution")

    # ========================================================
    # TEST 3 - CAPACITY
    # ========================================================

    assert kpis["total_capacity"] == 19667

    assert stations["capacity"].gt(0).all()

    print("[PASS] Station capacity")

    # ========================================================
    # TEST 4 - COORDINATES
    # ========================================================

    assert stations["latitude"].between(
        -90, 90
    ).all()

    assert stations["longitude"].between(
        -180, 180
    ).all()

    print("[PASS] Geographic coordinates")

    # ========================================================
    # TEST 5 - ZONES
    # ========================================================

    zone_stats = stations_by_zone(stations)

    expected_zones = {
        "gare": 78,
        "residentiel": 69,
        "tourisme": 65,
        "universite": 67,
        "centre_affaires": 68,
        "plage": 53,
    }

    actual_zones = dict(
        zip(
            zone_stats["zone_type"],
            zone_stats["station_count"],
        )
    )

    assert actual_zones == expected_zones

    print("[PASS] Station zones")

    # ========================================================
    # TEST 6 - HISTORICAL FLOWS
    # ========================================================

    assert kpis["total_departures"] == 15115

    assert kpis["total_arrivals"] == 15115

    print("[PASS] Departure and arrival integrity")

    # ========================================================
    # TEST 7 - NET BALANCE
    # ========================================================

    assert kpis["net_balance"] == 0

    assert (
            stations["arrivals"]
            - stations["departures"]
    ).eq(
        stations["net_balance"]
    ).all()

    print("[PASS] Net balance consistency")

    # ========================================================
    # TEST 8 - STATION REVENUE
    # ========================================================

    assert isclose(
        stations["revenue_mad"].sum(),
        294120.35,
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] Revenue consistency")

    # ========================================================
    # TEST 9 - HAY HASSANI SCENARIO
    # ========================================================

    hay_hassani = stations.loc[
        stations["station_id"] == "S-CAS-002"
        ].iloc[0]

    assert hay_hassani["departures"] == 833

    assert hay_hassani["arrivals"] == 0

    assert hay_hassani["net_balance"] == -833

    assert (
            hay_hassani["balance_status"]
            == "Déficitaire"
    )

    print("[PASS] Hay Hassani deficit scenario")

    # ========================================================
    # TEST 10 - STATION CLASSIFICATION
    # ========================================================

    assert (
            kpis["deficit_stations"]
            + kpis["surplus_stations"]
            + kpis["balanced_stations"]
            == 400
    )

    print("[PASS] Station balance classification")

    # ========================================================
    # TEST 11 - RANKINGS
    # ========================================================

    active = top_active_stations(stations)

    deficit = top_deficit_stations(stations)

    surplus = top_surplus_stations(stations)

    assert len(active) == 10

    assert active[
        "total_movements"
    ].is_monotonic_decreasing

    assert deficit["net_balance"].lt(0).all()

    assert surplus["net_balance"].gt(0).all()

    print("[PASS] Station rankings")

    # ========================================================
    # TEST 12 - CITY FILTER
    # ========================================================

    casablanca = filter_stations(
        stations,
        city="Casablanca",
    )

    assert len(casablanca) == 100

    assert casablanca["capacity"].sum() == 4595

    print("[PASS] City filtering")

    # ========================================================
    # TEST 13 - SEARCH
    # ========================================================

    searched = filter_stations(
        stations,
        search="S-CAS-002",
    )

    assert len(searched) == 1

    assert (
            searched.iloc[0]["station_id"]
            == "S-CAS-002"
    )

    print("[PASS] Station search")

    # ========================================================
    # TEST 14 - EMPTY RESULT
    # ========================================================

    empty = filter_stations(
        stations,
        zone_types=[],
    )

    empty_kpis = calculate_station_kpis(empty)

    assert empty.empty

    assert empty_kpis["total_stations"] == 0

    assert empty_kpis["total_capacity"] == 0

    print("[PASS] Empty dataset handling")

    # ========================================================
    # FINAL REPORT
    # ========================================================

    print("\nGLOBAL STATION KPI")
    print("-" * 70)

    for key, value in kpis.items():

        print(f"{key:30} : {value}")

    print("\nSTATIONS BY CITY")
    print(city_stats.to_string(index=False))

    print("\nSTATIONS BY ZONE")
    print(zone_stats.to_string(index=False))

    columns = [
        "station_id",
        "name",
        "city",
        "capacity",
        "departures",
        "arrivals",
        "net_balance",
    ]

    print("\nTOP 10 ACTIVE STATIONS")

    print(
        active[columns].to_string(index=False)
    )

    print("\nTOP 10 DEFICIT STATIONS")

    print(
        deficit[columns].to_string(index=False)
    )

    print("\nTOP 10 SURPLUS STATIONS")

    print(
        surplus[columns].to_string(index=False)
    )

    print("\nHAY HASSANI ANALYSIS")

    for column in columns:

        print(
            f"{column:30} : "
            f"{hay_hassani[column]}"
        )

    print("\n" + "=" * 70)
    print("FINAL STATION ANALYTICS REPORT")
    print("=" * 70)
    print("Tests passed : 14/14")
    print("STATION ANALYTICS SERVICE : SUCCESS")
    print("=" * 70)


if __name__ == "__main__":
    main()
