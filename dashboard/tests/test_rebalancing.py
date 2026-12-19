
import pandas as pd

from dashboard.services.rebalancing_service import (
    load_rebalancing_data,
    filter_rebalancing_data,
    calculate_rebalancing_kpis,
    aggregate_coverage,
    calculate_station_balance,
    top_deficit_candidates,
    top_surplus_candidates,
    prepare_transfer_recommendations,
    export_recommendations_csv,
)


def main():

    print("=" * 70)
    print("PEDALI - REBALANCING ANALYTICS TESTS")
    print("=" * 70)

    data = load_rebalancing_data()

    balance = data["balance"]
    candidates = data["candidates"]
    recommendations = data["recommendations"]
    coverage = data["coverage"]

    kpi = calculate_rebalancing_kpis(data)

    transfers = prepare_transfer_recommendations(data)

    city_coverage = aggregate_coverage(
        coverage,
        "city",
    )

    period_coverage = aggregate_coverage(
        coverage,
        "period",
    )

    tests = []

    def check(name, condition):

        assert condition, f"[FAIL] {name}"

        tests.append(name)

        print(f"[PASS] {name}")


    # 1. Dataset integrity

    check(
        "All rebalancing datasets",
        len(balance) == 1200
        and len(candidates) == 1200
        and len(recommendations) == 8
        and len(coverage) == 12,
        )


    # 2. Station-period uniqueness

    check(
        "Station period uniqueness",
        not balance.duplicated(
            ["id", "city", "period"]
        ).any()
        and not candidates.duplicated(
            ["id", "city", "period"]
        ).any(),
        )


    # 3. Coverage integrity

    check(
        "City and period coverage",
        coverage["city"].nunique() == 4
        and coverage["period"].nunique() == 3
        and not coverage.duplicated(
            ["city", "period"]
        ).any(),
        )


    # 4. Balance conservation

    grouped_balance = (
        balance.groupby(
            ["city", "period"]
        )["net_balance"].sum()
    )

    check(
        "Station balance conservation",
        (grouped_balance == 0).all(),
    )


    # 5. Balance calculation

    check(
        "Arrival and departure consistency",
        (
                balance["arrivals"]
                - balance["departures"]
                == balance["net_balance"]
        ).all(),
    )


    # 6. Expected KPI

    check(
        "Global rebalancing KPI",
        kpi["estimated_supply"] == 80
        and kpi["estimated_demand"] == 141
        and kpi["allocated_vehicles"] == 64
        and kpi["remaining_deficit"] == 77
        and kpi["recommendations"] == 8,
        )


    # 7. Coverage percentage

    check(
        "Coverage rate",
        abs(
            kpi["coverage_pct"] - 45.39
        ) < 0.01,
        )


    # 8. Supply and demand conservation

    check(
        "Supply and demand conservation",
        (
                coverage["available_supply"]
                == coverage["allocated_vehicles"]
                + coverage["unused_supply"]
        ).all()
        and (
                coverage["estimated_demand"]
                == coverage["allocated_vehicles"]
                + coverage["remaining_deficit"]
        ).all(),
        )


    # 9. Transfer quantities

    check(
        "Transfer quantities",
        (recommendations["vehicles_to_transfer"] > 0).all()
        and recommendations[
            "vehicles_to_transfer"
        ].sum() == kpi["allocated_vehicles"],
        )


    # 10. Allocation by city and period

    allocated_by_group = (
        recommendations.groupby(
            ["city", "period"]
        )["vehicles_to_transfer"]
        .sum()
    )

    expected_by_group = coverage.set_index(
        ["city", "period"]
    )["allocated_vehicles"]

    actual_by_group = allocated_by_group.reindex(
        expected_by_group.index,
        fill_value=0,
    )

    check(
        "Group allocation consistency",
        (
                expected_by_group == actual_by_group
        ).all(),
    )


    # 11. Station identity and geographic integrity

    check(
        "Transfer station integrity",
        len(transfers) == len(recommendations)
        and transfers["source_name"].notna().all()
        and transfers["target_name"].notna().all()
        and (
                transfers["source_station"]
                != transfers["target_station"]
        ).all(),
        )


    # 12. Transfer direction

    check(
        "Surplus to deficit direction",
        (
                transfers["source_daily_balance"] > 0
        ).all()
        and (
                transfers["target_daily_balance"] < 0
        ).all(),
        )


    # 13. Transportation information

    check(
        "Transfer distance and truck rotations",
        (
                recommendations["distance_km"] >= 0
        ).all()
        and (
                recommendations[
                    "estimated_truck_rotations"
                ] > 0
        ).all(),
        )


    # 14. Aggregated coverage

    check(
        "City and period aggregation",
        len(city_coverage) == 4
        and len(period_coverage) == 3
        and city_coverage[
            "allocated_vehicles"
        ].sum() == 64
        and period_coverage[
            "allocated_vehicles"
        ].sum() == 64,
        )


    # 15. Candidate rankings

    deficit = top_deficit_candidates(candidates)
    surplus = top_surplus_candidates(candidates)

    check(
        "Candidate rankings",
        not deficit.empty
        and not surplus.empty
        and (
                deficit["avg_daily_balance"] < 0
        ).all()
        and (
                surplus["avg_daily_balance"] > 0
        ).all(),
        )


    # 16. Geographic filters

    casablanca = filter_rebalancing_data(
        data,
        city="Casablanca",
    )

    check(
        "Geographic filtering",
        len(casablanca["balance"]) == 300
        and len(casablanca["coverage"]) == 3
        and all(
            (
                    dataframe["city"] == "Casablanca"
            ).all()
            for dataframe in casablanca.values()
        ),
        )


    # 17. Empty dataset

    empty = filter_rebalancing_data(
        data,
        city="Unknown",
    )

    empty_kpi = calculate_rebalancing_kpis(empty)

    check(
        "Empty dataset handling",
        empty_kpi["estimated_demand"] == 0
        and empty_kpi["recommendations"] == 0
        and empty_kpi["coverage_pct"] == 0,
        )


    # 18. CSV export

    csv = export_recommendations_csv(
        recommendations
    )

    check(
        "CSV export",
        isinstance(csv, bytes)
        and len(csv) > 0,
        )


    # ======================================================
    # FINAL REPORT
    # ======================================================

    print("\nGLOBAL REBALANCING KPI")

    for key, value in kpi.items():
        print(f"{key:35s} : {value}")

    print("\nSTATION PERIOD BALANCE")

    for key, value in calculate_station_balance(
            balance
    ).items():
        print(f"{key:35s} : {value}")

    print("\nCOVERAGE BY CITY")
    print(city_coverage.to_string(index=False))

    print("\nCOVERAGE BY PERIOD")
    print(period_coverage.to_string(index=False))

    print("\nTRANSFER RECOMMENDATIONS")

    print(
        transfers[
            [
                "city",
                "period",
                "source_station",
                "target_station",
                "vehicles_to_transfer",
                "distance_km",
                "estimated_truck_rotations",
            ]
        ].to_string(index=False)
    )

    print("\nTOP DEFICIT CANDIDATES")

    print(
        deficit[
            [
                "id",
                "city",
                "period",
                "avg_daily_balance",
                "transfer_quantity",
            ]
        ].to_string(index=False)
    )

    print("\nTOP SURPLUS CANDIDATES")

    print(
        surplus[
            [
                "id",
                "city",
                "period",
                "avg_daily_balance",
                "transfer_quantity",
            ]
        ].to_string(index=False)
    )

    print("\n" + "=" * 70)
    print("FINAL REBALANCING ANALYTICS REPORT")
    print("=" * 70)
    print(f"Tests passed : {len(tests)}/18")
    print("REBALANCING ANALYTICS SERVICE : SUCCESS")
    print("=" * 70)


if __name__ == "__main__":
    main()
