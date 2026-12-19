
from math import isclose

from dashboard.services.overview_service import (
    load_overview_data,
    calculate_kpis,
    revenue_by_city,
    trips_by_city,
    stations_by_city,
    events_by_status,
    trips_by_vehicle,
)


def main():

    print("=" * 65)
    print("PEDALI - DASHBOARD OVERVIEW TESTS")
    print("=" * 65)

    historical, streaming, stations = load_overview_data()

    print("\nDATASET SCHEMAS")
    print("Historical :", historical.columns.tolist())
    print("Streaming  :", streaming.columns.tolist())
    print("Stations   :", stations.columns.tolist())

    kpis = calculate_kpis(
        historical,
        streaming,
        stations,
    )

    print("\nGLOBAL KPI")
    print("-" * 65)

    for name, value in kpis.items():
        print(f"{name:28} : {value}")

    # Test 1: Historical events
    assert kpis["historical_events"] == 49024
    print("[PASS] Historical events")

    # Test 2: Completed trips
    assert kpis["completed_trips"] == 15115
    print("[PASS] Completed trips")

    # Test 3: Revenue
    assert isclose(
        kpis["total_revenue"],
        294120.35,
        rel_tol=0,
        abs_tol=0.01,
    )
    print("[PASS] Total revenue")

    # Test 4: Stations
    assert kpis["total_stations"] == 400
    print("[PASS] Stations")

    # Test 5: Cities
    assert kpis["total_cities"] == 4
    print("[PASS] Cities")

    # Test 6: Streaming availability
    assert kpis["streaming_events"] > 0
    print("[PASS] Streaming events")

    # Test 7: Station distribution
    station_counts = stations_by_city(stations)

    assert len(station_counts) == 4
    assert (station_counts["station_count"] == 100).all()

    print("[PASS] Station distribution")

    # Test 8: Revenue consistency
    city_revenue = revenue_by_city(historical)

    assert isclose(
        city_revenue["revenue_mad"].sum(),
        kpis["total_revenue"],
        rel_tol=0,
        abs_tol=0.01,
    )

    print("[PASS] Revenue aggregation")

    # Test 9: Trip consistency
    city_trips = trips_by_city(historical)

    assert (
            city_trips["completed_trips"].sum()
            == kpis["completed_trips"]
    )

    print("[PASS] Trips aggregation")

    # Test 10: Status consistency
    statuses = events_by_status(historical)

    assert (
            statuses["event_count"].sum()
            == kpis["historical_events"]
    )

    print("[PASS] Status aggregation")

    # Test 11: Vehicle consistency
    vehicles = trips_by_vehicle(historical)

    assert (
            vehicles["completed_trips"].sum()
            == kpis["completed_trips"]
    )

    print("[PASS] Vehicle aggregation")

    # Test 12: City filtering
    casablanca = calculate_kpis(
        historical,
        streaming,
        stations,
        city="Casablanca",
    )

    assert casablanca["historical_events"] == 19969
    assert casablanca["total_stations"] == 100
    assert casablanca["total_cities"] == 1

    print("[PASS] Casablanca filtering")

    print("\nREVENUE BY CITY")
    print(city_revenue.to_string(index=False))

    print("\nTRIPS BY CITY")
    print(city_trips.to_string(index=False))

    print("\nSTATIONS BY CITY")
    print(station_counts.to_string(index=False))

    print("\nEVENTS BY STATUS")
    print(statuses.to_string(index=False))

    print("\nTRIPS BY VEHICLE")
    print(vehicles.to_string(index=False))

    print("\nCASABLANCA KPI")

    for name, value in casablanca.items():
        print(f"{name:28} : {value}")

    print("\n" + "=" * 65)
    print("FINAL OVERVIEW REPORT")
    print("=" * 65)
    print("Tests passed : 12/12")
    print("DASHBOARD OVERVIEW SERVICE : SUCCESS")
    print("=" * 65)


if __name__ == "__main__":
    main()
