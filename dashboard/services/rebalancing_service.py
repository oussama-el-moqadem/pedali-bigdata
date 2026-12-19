
import pandas as pd

from dashboard.services.parquet_service import read_parquet


# ==========================================================
# DATA SOURCES
# ==========================================================

GRAPH_ROOT = "gold/graph_analysis"

DATASETS = {
    "balance": "period_balance",
    "candidates": "rebalancing_candidates",
    "recommendations": "rebalancing_recommendations",
    "coverage": "rebalancing_coverage",
}

COVERAGE_COLUMNS = [
    "available_supply",
    "estimated_demand",
    "allocated_vehicles",
    "unused_supply",
    "remaining_deficit",
]


# ==========================================================
# DATA LOADING
# ==========================================================

def load_rebalancing_data():

    return {
        key: read_parquet(
            f"{GRAPH_ROOT}/result={dataset}"
        )
        for key, dataset in DATASETS.items()
    }


# ==========================================================
# FILTERING
# ==========================================================

def filter_rebalancing_data(
        data,
        city=None,
        period=None,
):

    filtered = {}

    for name, dataframe in data.items():

        result = dataframe.copy()

        if city is not None:
            result = result[result["city"] == city]

        if period is not None:
            result = result[result["period"] == period]

        filtered[name] = result.reset_index(drop=True)

    return filtered


# ==========================================================
# GLOBAL KPI
# ==========================================================

def calculate_rebalancing_kpis(data):

    coverage = data["coverage"]
    recommendations = data["recommendations"]

    supply = int(coverage["available_supply"].sum())
    demand = int(coverage["estimated_demand"].sum())
    allocated = int(coverage["allocated_vehicles"].sum())

    unused_supply = int(
        coverage["unused_supply"].sum()
    )

    remaining_deficit = int(
        coverage["remaining_deficit"].sum()
    )

    coverage_pct = (
        round(allocated / demand * 100, 2)
        if demand > 0 else 0.0
    )

    return {
        "estimated_supply": supply,
        "estimated_demand": demand,
        "allocated_vehicles": allocated,
        "unused_supply": unused_supply,
        "remaining_deficit": remaining_deficit,
        "coverage_pct": coverage_pct,
        "recommendations": len(recommendations),
        "estimated_truck_rotations": int(
            recommendations["estimated_truck_rotations"].sum()
        ),
        "average_transfer_distance_km": (
            round(
                float(recommendations["distance_km"].mean()),
                2,
            )
            if not recommendations.empty else 0.0
        ),
        "source_stations": int(
            recommendations["source_station"].nunique()
        ),
        "target_stations": int(
            recommendations["target_station"].nunique()
        ),
    }


# ==========================================================
# COVERAGE ANALYTICS
# ==========================================================

def aggregate_coverage(dataframe, group_by="city"):

    if group_by not in {"city", "period"}:
        raise ValueError(
            "group_by must be 'city' or 'period'"
        )

    result = (
        dataframe.groupby(
            group_by,
            as_index=False,
        )[COVERAGE_COLUMNS]
        .sum()
    )

    denominator = result["estimated_demand"].where(
        result["estimated_demand"] > 0
    )

    result["coverage_pct"] = (
        result["allocated_vehicles"]
        .div(denominator)
        .mul(100)
        .fillna(0)
        .round(2)
    )

    return result.sort_values(
        "estimated_demand",
        ascending=False,
    ).reset_index(drop=True)


# ==========================================================
# STATION BALANCE ANALYTICS
# ==========================================================

def calculate_station_balance(dataframe):

    total = len(dataframe)

    deficit = int(
        (dataframe["net_balance"] < 0).sum()
    )

    surplus = int(
        (dataframe["net_balance"] > 0).sum()
    )

    balanced = int(
        (dataframe["net_balance"] == 0).sum()
    )

    return {
        "station_period_records": total,
        "deficit_records": deficit,
        "surplus_records": surplus,
        "balanced_records": balanced,
        "total_arrivals": int(
            dataframe["arrivals"].sum()
        ),
        "total_departures": int(
            dataframe["departures"].sum()
        ),
        "net_balance": int(
            dataframe["net_balance"].sum()
        ),
    }


def top_deficit_candidates(dataframe, limit=10):

    result = dataframe[
        (dataframe["avg_daily_balance"] < 0)
        & (dataframe["transfer_quantity"].abs() > 0)
        ]

    return (
        result.sort_values("avg_daily_balance")
        .head(limit)
        .reset_index(drop=True)
    )


def top_surplus_candidates(dataframe, limit=10):

    result = dataframe[
        (dataframe["avg_daily_balance"] > 0)
        & (dataframe["transfer_quantity"].abs() > 0)
        ]

    return (
        result.sort_values(
            "avg_daily_balance",
            ascending=False,
        )
        .head(limit)
        .reset_index(drop=True)
    )


# ==========================================================
# TRANSFER RECOMMENDATIONS
# ==========================================================

def prepare_transfer_recommendations(data):

    recommendations = data[
        "recommendations"
    ].copy()

    candidates = data["candidates"]

    station_columns = [
        "id",
        "name",
        "city",
        "period",
        "latitude",
        "longitude",
        "avg_daily_balance",
        "transfer_quantity",
    ]

    sources = candidates[station_columns].rename(
        columns={
            "id": "source_station",
            "name": "source_name",
            "latitude": "source_latitude",
            "longitude": "source_longitude",
            "avg_daily_balance": "source_daily_balance",
            "transfer_quantity": "source_transfer_quantity",
        }
    )

    targets = candidates[station_columns].rename(
        columns={
            "id": "target_station",
            "name": "target_name",
            "latitude": "target_latitude",
            "longitude": "target_longitude",
            "avg_daily_balance": "target_daily_balance",
            "transfer_quantity": "target_transfer_quantity",
        }
    )

    recommendations = recommendations.merge(
        sources,
        on=["source_station", "city", "period"],
        how="left",
        validate="many_to_one",
    )

    recommendations = recommendations.merge(
        targets,
        on=["target_station", "city", "period"],
        how="left",
        validate="many_to_one",
    )

    return recommendations.sort_values(
        ["vehicles_to_transfer", "distance_km"],
        ascending=[False, True],
    ).reset_index(drop=True)


# ==========================================================
# CSV EXPORT
# ==========================================================

def export_recommendations_csv(dataframe):

    return dataframe.to_csv(
        index=False
    ).encode("utf-8-sig")
