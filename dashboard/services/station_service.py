
import pandas as pd

from dashboard.services.parquet_service import read_parquet

from dashboard.services.batch_service import (
    load_completed_trips,
)


# ============================================================
# DATA SOURCE
# ============================================================

STATIONS_PATH = "gold/graph_input/vertices"


# ============================================================
# STATION DATA LOADING
# ============================================================

def load_stations():

    stations = read_parquet(
        STATIONS_PATH
    ).copy()

    stations = stations.rename(
        columns={"id": "station_id"}
    )

    for column in [
        "capacity",
        "latitude",
        "longitude",
    ]:

        stations[column] = pd.to_numeric(
            stations[column],
            errors="raise",
        )

    if stations["station_id"].isna().any():

        raise ValueError(
            "Identifiant de station manquant."
        )

    if stations["station_id"].duplicated().any():

        raise ValueError(
            "Identifiants de stations dupliqués."
        )

    if not stations["capacity"].gt(0).all():

        raise ValueError(
            "Capacité de station invalide."
        )

    if not (
            stations["latitude"].between(-90, 90).all()
            and stations["longitude"].between(-180, 180).all()
    ):

        raise ValueError(
            "Coordonnées géographiques invalides."
        )

    return stations


# ============================================================
# STATION FLOW ANALYTICS
# ============================================================

def calculate_station_metrics(stations, trips):

    result = stations.copy()

    station_ids = set(
        stations["station_id"]
    )

    if not set(trips["start_station"]).issubset(
            station_ids
    ):

        raise ValueError(
            "Station de départ orpheline."
        )

    if not set(trips["end_station"]).issubset(
            station_ids
    ):

        raise ValueError(
            "Station d'arrivée orpheline."
        )

    departures = (
        trips.groupby("start_station")
        .size()
    )

    arrivals = (
        trips.groupby("end_station")
        .size()
    )

    revenue = (
        trips.groupby("start_station")["price_mad"]
        .sum()
    )

    result["departures"] = (
        result["station_id"]
        .map(departures)
        .fillna(0)
        .astype("int64")
    )

    result["arrivals"] = (
        result["station_id"]
        .map(arrivals)
        .fillna(0)
        .astype("int64")
    )

    result["revenue_mad"] = (
        result["station_id"]
        .map(revenue)
        .fillna(0)
        .round(2)
    )

    result["total_movements"] = (
            result["departures"]
            + result["arrivals"]
    )

    result["net_balance"] = (
            result["arrivals"]
            - result["departures"]
    )

    result["balance_capacity_pct"] = (
            result["net_balance"]
            / result["capacity"]
            * 100
    ).round(2)

    result["balance_status"] = "Équilibrée"

    result.loc[
        result["net_balance"] < 0,
        "balance_status",
    ] = "Déficitaire"

    result.loc[
        result["net_balance"] > 0,
        "balance_status",
    ] = "Excédentaire"

    return result


def load_station_data():

    stations = load_stations()

    trips = load_completed_trips()

    return calculate_station_metrics(
        stations,
        trips,
    )


# ============================================================
# FILTERS
# ============================================================

def filter_stations(
        df,
        city=None,
        zone_types=None,
        balance_status=None,
        search=None,
):

    result = df.copy()

    if city is not None and city != "Toutes les villes":

        result = result.loc[
            result["city"] == city
            ]

    if zone_types is not None:

        result = result.loc[
            result["zone_type"].isin(zone_types)
        ]

    if balance_status is not None:

        result = result.loc[
            result["balance_status"].isin(
                balance_status
            )
        ]

    if search and search.strip():

        query = search.strip()

        mask = (
                result["station_id"]
                .str.contains(
                    query,
                    case=False,
                    regex=False,
                    na=False,
                )
                |
                result["name"]
                .str.contains(
                    query,
                    case=False,
                    regex=False,
                    na=False,
                )
                |
                result["district"]
                .str.contains(
                    query,
                    case=False,
                    regex=False,
                    na=False,
                )
        )

        result = result.loc[mask]

    return result.copy()


# ============================================================
# STATION KPI
# ============================================================

def calculate_station_kpis(df):

    return {
        "total_stations": len(df),
        "total_capacity": int(
            df["capacity"].sum()
        ),
        "total_cities": int(
            df["city"].nunique()
        ),
        "total_departures": int(
            df["departures"].sum()
        ),
        "total_arrivals": int(
            df["arrivals"].sum()
        ),
        "active_stations": int(
            df["total_movements"].gt(0).sum()
        ),
        "deficit_stations": int(
            df["net_balance"].lt(0).sum()
        ),
        "surplus_stations": int(
            df["net_balance"].gt(0).sum()
        ),
        "balanced_stations": int(
            df["net_balance"].eq(0).sum()
        ),
        "net_balance": int(
            df["net_balance"].sum()
        ),
    }


# ============================================================
# COMMON AGGREGATION
# ============================================================

def aggregate_stations(df, group_columns):

    return (
        df.groupby(
            group_columns,
            as_index=False,
        )
        .agg(
            station_count=("station_id", "size"),
            total_capacity=("capacity", "sum"),
            departures=("departures", "sum"),
            arrivals=("arrivals", "sum"),
            net_balance=("net_balance", "sum"),
        )
        .sort_values(
            "station_count",
            ascending=False,
        )
    )


def stations_by_city(df):

    return aggregate_stations(
        df,
        ["city"],
    )


def stations_by_zone(df):

    return aggregate_stations(
        df,
        ["zone_type"],
    )


# ============================================================
# STATION RANKINGS
# ============================================================

def top_active_stations(df, limit=10):

    return df.sort_values(
        ["total_movements", "station_id"],
        ascending=[False, True],
    ).head(limit)


def top_deficit_stations(df, limit=10):

    return (
        df.loc[df["net_balance"] < 0]
        .sort_values(
            ["net_balance", "station_id"],
            ascending=[True, True],
        )
        .head(limit)
    )


def top_surplus_stations(df, limit=10):

    return (
        df.loc[df["net_balance"] > 0]
        .sort_values(
            ["net_balance", "station_id"],
            ascending=[False, True],
        )
        .head(limit)
    )
