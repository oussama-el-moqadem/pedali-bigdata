
import pandas as pd

from dashboard.services.parquet_service import read_parquet

from dashboard.services.delta_service import (
    read_delta,
    get_delta_version,
    get_delta_history,
)


# ============================================================
# DATA LAKE PATHS
# ============================================================

SILVER_PATH = "silver/trips_clean"

GOLD_PATHS = {
    "tumbling": "gold/kpi_city_10min",
    "sliding": "gold/kpi_fault_cancel_10min",
    "sessions": "gold/kpi_user_sessions",
}


# ============================================================
# SILVER STREAMING DATA
# ============================================================

def load_streaming_silver():

    df = read_parquet(SILVER_PATH).copy()

    df["event_time"] = pd.to_datetime(
        df["event_time"],
        utc=True,
        errors="raise",
    )

    return df


# ============================================================
# GOLD DELTA TABLES
# ============================================================

def load_gold_table(name, version=None):

    path = GOLD_PATHS[name]

    df = read_delta(
        path,
        version=version,
    ).copy()

    if name in ["tumbling", "sliding"]:

        time_columns = [
            "window_start",
            "window_end",
        ]

    else:

        time_columns = [
            "session_start",
            "session_end",
        ]

    for column in time_columns:

        df[column] = pd.to_datetime(
            df[column],
            utc=True,
            errors="raise",
        )

    if "revenue_mad" in df.columns:

        df["revenue_mad"] = pd.to_numeric(
            df["revenue_mad"],
            errors="raise",
        )

    if name == "tumbling":

        df["average_duration_min"] = (
                df["average_duration_s"] / 60
        )

    if name == "sessions":

        df["session_duration_min"] = (
                df["session_duration_s"] / 60
        )

    return df.sort_values(
        time_columns[0]
    ).reset_index(drop=True)


# ============================================================
# COMPLETE STREAMING SNAPSHOT
# ============================================================

def load_streaming_data():

    silver = load_streaming_silver()

    versions = {
        name: get_delta_version(path)
        for name, path in GOLD_PATHS.items()
    }

    data = {
        "silver": silver,
        "versions": versions,
    }

    for name, version in versions.items():

        data[name] = load_gold_table(
            name,
            version=version,
        )

    return data


# ============================================================
# GEOGRAPHICAL AND TEMPORAL FILTERS
# ============================================================

def filter_streaming_data(
        df,
        time_column,
        city=None,
        start_date=None,
        end_date=None,
):

    result = df.copy()

    if start_date is not None:

        start_date = pd.Timestamp(
            start_date
        ).date()

    if end_date is not None:

        end_date = pd.Timestamp(
            end_date
        ).date()

    if (
            start_date is not None
            and end_date is not None
            and start_date > end_date
    ):

        raise ValueError("Période invalide.")

    if city is not None and city != "Toutes les villes":

        if "city" not in result.columns:

            raise ValueError(
                "Ce dataset ne possède pas de colonne city."
            )

        result = result.loc[
            result["city"] == city
            ]

    if start_date is not None:

        result = result.loc[
            result[time_column].dt.date >= start_date
            ]

    if end_date is not None:

        result = result.loc[
            result[time_column].dt.date <= end_date
            ]

    return result.copy()


# ============================================================
# SILVER KPI
# ============================================================

def calculate_streaming_kpis(df):

    total_events = len(df)

    completed = df.loc[
        df["status"] == "ENDED"
        ]

    fault_count = int(
        df["status"].eq("FAULT_REPORTED").sum()
    )

    cancelled_count = int(
        df["status"].eq("CANCELLED").sum()
    )

    revenue = pd.to_numeric(
        completed["price_mad"],
        errors="raise",
    )

    duration = pd.to_numeric(
        completed["duration_s"],
        errors="raise",
    )

    return {
        "total_events": total_events,
        "completed_trips": len(completed),
        "unique_trips": int(df["trip_id"].nunique()),
        "unique_users": int(df["user_id"].nunique()),
        "revenue_mad": round(float(revenue.sum()), 2),
        "average_duration_min": (
            round(float(duration.mean() / 60), 2)
            if duration.notna().any()
            else 0.0
        ),
        "fault_events": fault_count,
        "cancelled_events": cancelled_count,
        "fault_rate_pct": (
            round(fault_count / total_events * 100, 2)
            if total_events else 0.0
        ),
        "cancellation_rate_pct": (
            round(cancelled_count / total_events * 100, 2)
            if total_events else 0.0
        ),
    }


def streaming_events_by_city_status(df):

    return (
        df.groupby(
            ["city", "status"],
            as_index=False,
        )
        .size()
        .rename(
            columns={"size": "event_count"}
        )
    )


# ============================================================
# TUMBLING WINDOW KPI
# ============================================================

def calculate_tumbling_kpis(df):

    total_trips = int(
        df["completed_trips"].sum()
    )

    total_revenue = round(
        float(df["revenue_mad"].sum()),
        2,
    )

    valid_duration = df.loc[
        df["average_duration_s"].notna()
        & df["completed_trips"].gt(0)
        ]

    valid_trip_count = int(
        valid_duration["completed_trips"].sum()
    )

    weighted_duration = (
        (
                valid_duration["average_duration_s"]
                * valid_duration["completed_trips"]
        ).sum() / valid_trip_count / 60
        if valid_trip_count
        else 0.0
    )

    return {
        "window_city_rows": len(df),
        "distinct_windows": len(
            df[["window_start", "window_end"]]
            .drop_duplicates()
        ),
        "completed_trips": total_trips,
        "revenue_mad": total_revenue,
        "weighted_average_duration_min": round(
            float(weighted_duration),
            2,
        ),
    }


def tumbling_by_city(df):

    rows = []

    for city, group in df.groupby("city"):

        kpis = calculate_tumbling_kpis(group)

        rows.append({
            "city": city,
            "completed_trips": kpis["completed_trips"],
            "revenue_mad": kpis["revenue_mad"],
            "average_duration_min": (
                kpis["weighted_average_duration_min"]
            ),
        })

    return pd.DataFrame(
        rows,
        columns=[
            "city",
            "completed_trips",
            "revenue_mad",
            "average_duration_min",
        ],
    )


# ============================================================
# SLIDING WINDOW ANALYTICS
# ============================================================

def latest_sliding_by_city(df):

    return (
        df.sort_values(
            ["city", "window_end"]
        )
        .drop_duplicates(
            subset=["city"],
            keep="last",
        )
        .reset_index(drop=True)
    )


# ============================================================
# SESSION WINDOW ANALYTICS
# ============================================================

def filter_sessions(df, user_id=None):

    if user_id is None or user_id == "Tous les utilisateurs":

        return df.copy()

    return df.loc[
        df["user_id"] == user_id
        ].copy()


def calculate_session_kpis(df):

    return {
        "total_sessions": len(df),
        "unique_users": int(
            df["user_id"].nunique()
        ),
        "total_events": int(
            df["total_events"].sum()
        ),
        "completed_trips": int(
            df["completed_trips"].sum()
        ),
        "revenue_mad": round(
            float(df["revenue_mad"].sum()),
            2,
        ),
        "average_session_duration_min": (
            round(
                float(df["session_duration_min"].mean()),
                2,
            )
            if not df.empty else 0.0
        ),
        "max_session_duration_min": (
            round(
                float(df["session_duration_min"].max()),
                2,
            )
            if not df.empty else 0.0
        ),
    }


def sessions_by_user(df):

    return (
        df.groupby("user_id", as_index=False)
        .agg(
            sessions=("user_id", "size"),
            total_events=("total_events", "sum"),
            completed_trips=("completed_trips", "sum"),
            revenue_mad=("revenue_mad", "sum"),
            average_session_duration_min=(
                "session_duration_min",
                "mean",
            ),
        )
        .sort_values(
            "completed_trips",
            ascending=False,
        )
    )


# ============================================================
# DELTA LAKE HISTORY
# ============================================================

def load_delta_history(name, limit=20):

    history = get_delta_history(
        GOLD_PATHS[name],
        limit=limit,
    ).copy()

    if "timestamp" in history.columns:

        if pd.api.types.is_numeric_dtype(
                history["timestamp"]
        ):

            history["timestamp"] = pd.to_datetime(
                history["timestamp"],
                unit="ms",
                utc=True,
            )

        else:

            history["timestamp"] = pd.to_datetime(
                history["timestamp"],
                utc=True,
            )

    return history.sort_values(
        "version",
        ascending=False,
    ).reset_index(drop=True)


# ============================================================
# DELTA LAKE TIME TRAVEL
# ============================================================

def compare_delta_versions(
        name,
        old_version,
        new_version=None,
):

    if new_version is None:

        new_version = get_delta_version(
            GOLD_PATHS[name]
        )

    old_data = load_gold_table(
        name,
        version=old_version,
    )

    new_data = load_gold_table(
        name,
        version=new_version,
    )

    return {
        "old_version": old_version,
        "new_version": new_version,
        "old_rows": len(old_data),
        "new_rows": len(new_data),
        "net_row_change": len(new_data) - len(old_data),
    }
