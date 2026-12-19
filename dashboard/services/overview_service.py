
import pandas as pd

from dashboard.services.parquet_service import read_parquet


# ============================================================
# DATA LAKE PATHS
# ============================================================

HISTORY_PATH = "silver/trips_history"
STREAMING_PATH = "silver/trips_clean"
STATIONS_PATH = "gold/graph_input/vertices"


# ============================================================
# DATA LOADING
# ============================================================

def load_overview_data():
    """Load historical, streaming and station datasets."""

    historical = read_parquet(HISTORY_PATH)
    streaming = read_parquet(STREAMING_PATH)
    stations = read_parquet(STATIONS_PATH)

    return historical, streaming, stations


# ============================================================
# CITY FILTERING
# ============================================================

def filter_by_city(df, city=None):
    """Filter a dataset by city."""

    if city is None or city == "Toutes les villes":
        return df.copy()

    return df.loc[df["city"] == city].copy()


# ============================================================
# BUSINESS KPI
# ============================================================

def calculate_kpis(
        historical,
        streaming,
        stations,
        city=None,
):
    """Calculate mobility indicators."""

    history = filter_by_city(historical, city)
    stream = filter_by_city(streaming, city)
    station_data = filter_by_city(stations, city)

    completed = history.loc[
        history["status"] == "ENDED"
        ].copy()

    revenue = pd.to_numeric(
        completed["price_mad"],
        errors="coerce",
    )

    duration = pd.to_numeric(
        completed["duration_s"],
        errors="coerce",
    )

    distance = pd.to_numeric(
        completed["distance_km"],
        errors="coerce",
    )

    completed_count = len(completed)

    average_duration = (
        float(duration.mean() / 60)
        if duration.notna().any()
        else 0.0
    )

    average_distance = (
        float(distance.mean())
        if distance.notna().any()
        else 0.0
    )

    total_revenue = round(float(revenue.sum()), 2)

    average_revenue = (
        round(total_revenue / completed_count, 2)
        if completed_count > 0
        else 0.0
    )

    total_capacity = None

    if "capacity" in station_data.columns:
        total_capacity = int(
            pd.to_numeric(
                station_data["capacity"],
                errors="raise",
            ).sum()
        )

    return {
        "historical_events": len(history),
        "streaming_events": len(stream),
        "completed_trips": completed_count,
        "unique_trips": int(history["trip_id"].nunique()),
        "unique_users": int(history["user_id"].nunique()),
        "total_revenue": total_revenue,
        "average_duration_min": round(average_duration, 2),
        "average_distance_km": round(average_distance, 2),
        "average_revenue": average_revenue,
        "total_stations": len(station_data),
        "total_capacity": total_capacity,
        "total_cities": int(station_data["city"].nunique()),
    }


# ============================================================
# REVENUE BY CITY
# ============================================================

def revenue_by_city(historical, city=None):

    df = filter_by_city(historical, city)

    completed = df.loc[df["status"] == "ENDED"].copy()

    completed["price_mad"] = pd.to_numeric(
        completed["price_mad"],
        errors="coerce",
    )

    result = (
        completed.groupby("city", as_index=False)
        .agg(revenue_mad=("price_mad", "sum"))
        .sort_values("revenue_mad", ascending=False)
    )

    result["revenue_mad"] = result["revenue_mad"].round(2)

    return result


# ============================================================
# COMPLETED TRIPS BY CITY
# ============================================================

def trips_by_city(historical, city=None):

    df = filter_by_city(historical, city)

    completed = df.loc[df["status"] == "ENDED"]

    return (
        completed.groupby("city")
        .size()
        .reset_index(name="completed_trips")
        .sort_values("completed_trips", ascending=False)
    )


# ============================================================
# STATIONS BY CITY
# ============================================================

def stations_by_city(stations):

    return (
        stations.groupby("city")
        .size()
        .reset_index(name="station_count")
        .sort_values("city")
    )


# ============================================================
# EVENTS BY STATUS
# ============================================================

def events_by_status(historical, city=None):

    df = filter_by_city(historical, city)

    return (
        df.groupby("status")
        .size()
        .reset_index(name="event_count")
        .sort_values("event_count", ascending=False)
    )


# ============================================================
# COMPLETED TRIPS BY VEHICLE TYPE
# ============================================================

def trips_by_vehicle(historical, city=None):

    df = filter_by_city(historical, city)

    completed = df.loc[df["status"] == "ENDED"]

    return (
        completed.groupby("vehicle_type")
        .size()
        .reset_index(name="completed_trips")
        .sort_values("completed_trips", ascending=False)
    )
