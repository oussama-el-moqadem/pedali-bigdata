
import pandas as pd

from dashboard.services.parquet_service import read_parquet


# ============================================================
# DATA SOURCE
# ============================================================

HISTORY_PATH = "silver/trips_history"


# ============================================================
# DATA PREPARATION
# ============================================================

def prepare_completed_trips(historical):
    """Keep completed trips and prepare analytical columns."""

    completed = historical.loc[
        historical["status"] == "ENDED"
        ].copy()

    completed["event_time"] = pd.to_datetime(
        completed["event_time"],
        utc=True,
        errors="raise",
    )

    for column in [
        "price_mad",
        "duration_s",
        "distance_km",
    ]:

        completed[column] = pd.to_numeric(
            completed[column],
            errors="raise",
        )

    completed["event_date"] = (
        completed["event_time"].dt.date
    )

    completed["hour"] = (
        completed["event_time"].dt.hour
    )

    completed["duration_min"] = (
            completed["duration_s"] / 60
    )

    return completed


def load_completed_trips():
    """Load completed historical trips from Silver."""

    historical = read_parquet(HISTORY_PATH)

    return prepare_completed_trips(historical)


# ============================================================
# FILTERS
# ============================================================

def filter_trips(
        df,
        city=None,
        vehicle_types=None,
        zone_types=None,
        start_date=None,
        end_date=None,
):
    """Apply geographical, temporal and mobility filters."""

    result = df.copy()

    if start_date is not None:

        start_date = pd.Timestamp(start_date).date()

    if end_date is not None:

        end_date = pd.Timestamp(end_date).date()

    if (
            start_date is not None
            and end_date is not None
            and start_date > end_date
    ):

        raise ValueError(
            "La date de début doit précéder la date de fin."
        )

    if city is not None and city != "Toutes les villes":

        result = result.loc[
            result["city"] == city
            ]

    if vehicle_types is not None:

        result = result.loc[
            result["vehicle_type"].isin(vehicle_types)
        ]

    if zone_types is not None:

        result = result.loc[
            result["start_zone_type"].isin(zone_types)
        ]

    if start_date is not None:

        result = result.loc[
            result["event_date"] >= start_date
            ]

    if end_date is not None:

        result = result.loc[
            result["event_date"] <= end_date
            ]

    return result.copy()


# ============================================================
# KPI CALCULATION
# ============================================================

def calculate_batch_kpis(df):
    """Calculate indicators for the selected completed trips."""

    trip_count = len(df)

    total_revenue = round(
        float(df["price_mad"].sum()),
        2,
    )

    average_duration = (
        float(df["duration_min"].mean())
        if trip_count > 0
        else 0.0
    )

    average_distance = (
        float(df["distance_km"].mean())
        if trip_count > 0
        else 0.0
    )

    return {
        "completed_trips": trip_count,
        "total_revenue": total_revenue,
        "average_duration_min": round(
            average_duration,
            2,
        ),
        "average_distance_km": round(
            average_distance,
            2,
        ),
        "total_distance_km": round(
            float(df["distance_km"].sum()),
            2,
        ),
        "unique_users": int(
            df["user_id"].nunique()
        ),
        "active_start_stations": int(
            df["start_station"].nunique()
        ),
        "average_revenue": (
            round(total_revenue / trip_count, 2)
            if trip_count > 0
            else 0.0
        ),
    }


# ============================================================
# COMMON AGGREGATION
# ============================================================

def aggregate_trips(df, group_columns):

    result = (
        df.groupby(
            group_columns,
            as_index=False,
            dropna=False,
        )
        .agg(
            completed_trips=("trip_id", "size"),
            revenue_mad=("price_mad", "sum"),
            average_duration_min=("duration_min", "mean"),
            average_distance_km=("distance_km", "mean"),
        )
    )

    numeric_columns = [
        "revenue_mad",
        "average_duration_min",
        "average_distance_km",
    ]

    result[numeric_columns] = (
        result[numeric_columns].round(2)
    )

    return result


# ============================================================
# CITY ANALYTICS
# ============================================================

def analytics_by_city(df):

    return aggregate_trips(
        df,
        ["city"],
    ).sort_values(
        "revenue_mad",
        ascending=False,
    )


# ============================================================
# VEHICLE ANALYTICS
# ============================================================

def analytics_by_vehicle(df):

    return aggregate_trips(
        df,
        ["vehicle_type"],
    ).sort_values(
        "completed_trips",
        ascending=False,
    )


# ============================================================
# CITY AND VEHICLE ANALYTICS
# ============================================================

def analytics_by_city_vehicle(df):

    return aggregate_trips(
        df,
        ["city", "vehicle_type"],
    ).sort_values(
        ["city", "vehicle_type"],
    )


# ============================================================
# ZONE ANALYTICS
# ============================================================

def analytics_by_zone(df):

    return aggregate_trips(
        df,
        ["start_zone_type"],
    ).sort_values(
        "completed_trips",
        ascending=False,
    )


def analytics_by_city_zone(df):

    return aggregate_trips(
        df,
        ["city", "start_zone_type"],
    ).sort_values(
        ["city", "completed_trips"],
        ascending=[True, False],
    )


# ============================================================
# TOP STATIONS
# ============================================================

def top_start_stations(df, limit=5):

    result = aggregate_trips(
        df,
        [
            "start_station",
            "start_station_name",
            "city",
        ],
    )

    return result.sort_values(
        ["completed_trips", "start_station"],
        ascending=[False, True],
    ).head(limit)


# ============================================================
# TRIP BANDS
# ============================================================

def analytics_by_trip_band(df):

    return aggregate_trips(
        df,
        ["trip_band"],
    ).sort_values(
        "completed_trips",
        ascending=False,
    )


# ============================================================
# DAILY ACTIVITY
# ============================================================

def daily_activity(df):

    return aggregate_trips(
        df,
        ["event_date"],
    ).sort_values("event_date")


# ============================================================
# HOURLY ACTIVITY
# ============================================================

def hourly_activity(df):

    return aggregate_trips(
        df,
        ["hour"],
    ).sort_values("hour")


# ============================================================
# CSV EXPORT
# ============================================================

def export_trips_csv(df):

    return df.to_csv(
        index=False,
        sep=";",
        decimal=",",
        encoding="utf-8",
    ).encode("utf-8-sig")
