
from datetime import datetime, timezone
import json

import pandas as pd
import streamlit as st
import plotly.express as px

from dashboard.components.layout import render_page_header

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
)


# ============================================================
# CONFIGURATION
# ============================================================

PRIMARY = "#16877C"

CITY_COLORS = {
    "Casablanca": "#16877C",
    "Rabat": "#4682B4",
    "Marrakech": "#F59E0B",
    "Tanger": "#8B5CF6",
}

STATUS_COLORS = {
    "RESERVED": "#4682B4",
    "UNLOCKED": "#8B5CF6",
    "ENDED": "#16877C",
    "CANCELLED": "#F59E0B",
    "FAULT_REPORTED": "#DC2626",
}

TABLE_LABELS = {
    "tumbling": "Tumbling - kpi_city_10min",
    "sliding": "Sliding - kpi_fault_cancel_10min",
    "sessions": "Sessions - kpi_user_sessions",
}


# ============================================================
# FORMATTING
# ============================================================

def fmt_number(value):

    return f"{value:,}".replace(",", " ")


def fmt_decimal(value):

    return (
        f"{value:,.2f}"
        .replace(",", " ")
        .replace(".", ",")
    )


def show_metrics(items, columns=4):

    for index in range(0, len(items), columns):

        containers = st.columns(columns)

        for container, item in zip(
                containers,
                items[index:index + columns],
        ):

            label, value = item

            with container:

                st.metric(
                    label,
                    value,
                    border=True,
                )


def show_chart(fig, key):

    fig.update_layout(
        template="plotly_white",
        height=380,
        margin=dict(l=20, r=20, t=30, b=20),
        legend_title_text="",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        key=key,
    )


def show_table(df):

    st.dataframe(
        df,
        hide_index=True,
        use_container_width=True,
    )


def add_window_label(df):

    result = df.copy()

    result["window_label"] = (
        result["window_start"]
        .dt.strftime("%d/%m %H:%M")
    )

    return result


# ============================================================
# CACHE
# ============================================================

@st.cache_data(ttl=25, show_spinner=False)
def load_dashboard_streaming():

    return (
        load_streaming_data(),
        datetime.now(timezone.utc),
    )


@st.cache_data(ttl=25, show_spinner=False)
def cached_delta_history(name):

    return load_delta_history(name)


@st.cache_data(ttl=60, show_spinner=False)
def cached_delta_version(name, version):

    return load_gold_table(
        name,
        version=version,
    )


# ============================================================
# TAB 1 - SILVER STREAMING
# ============================================================

def render_silver(df):

    st.subheader("Silver Streaming")

    st.caption(
        "Événements nettoyés et enrichis "
        "stockés au format Parquet."
    )

    kpis = calculate_streaming_kpis(df)

    show_metrics([
        (
            "Événements",
            fmt_number(kpis["total_events"]),
        ),
        (
            "Trajets terminés",
            fmt_number(kpis["completed_trips"]),
        ),
        (
            "Chiffre d'affaires (MAD)",
            fmt_decimal(kpis["revenue_mad"]),
        ),
        (
            "Durée moyenne (min)",
            fmt_decimal(kpis["average_duration_min"]),
        ),
        (
            "Utilisateurs distincts",
            fmt_number(kpis["unique_users"]),
        ),
        (
            "Trajets distincts",
            fmt_number(kpis["unique_trips"]),
        ),
        (
            "Taux de pannes (%)",
            fmt_decimal(kpis["fault_rate_pct"]),
        ),
        (
            "Taux d'annulation (%)",
            fmt_decimal(kpis["cancellation_rate_pct"]),
        ),
    ])

    if df.empty:

        st.warning(
            "Aucun événement dans le périmètre sélectionné."
        )

        return

    st.divider()

    status_stats = (
        streaming_events_by_city_status(df)
    )

    st.markdown("#### Événements par ville et statut")

    fig = px.bar(
        status_stats,
        x="city",
        y="event_count",
        color="status",
        color_discrete_map=STATUS_COLORS,
        barmode="group",
        labels={
            "city": "Ville",
            "event_count": "Événements",
            "status": "Statut",
        },
        text_auto=True,
    )

    show_chart(fig, "stream_silver_status")

    left, right = st.columns(2)

    with left:

        st.markdown("#### Signalements de panne")

        st.metric(
            "FAULT_REPORTED",
            fmt_number(kpis["fault_events"]),
            border=True,
        )

    with right:

        st.markdown("#### Annulations")

        st.metric(
            "CANCELLED",
            fmt_number(kpis["cancelled_events"]),
            border=True,
        )

    st.divider()

    st.markdown("#### Derniers événements")

    columns = [
        "event_time",
        "trip_id",
        "city",
        "vehicle_type",
        "status",
        "start_station",
        "end_station",
        "price_mad",
    ]

    show_table(
        df.sort_values(
            "event_time",
            ascending=False,
        )[columns].head(100)
    )


# ============================================================
# TAB 2 - TUMBLING WINDOW
# ============================================================

def render_tumbling(df, version):

    st.subheader("Tumbling Window - 10 minutes")

    st.caption(
        f"Delta Lake version {version} | "
        "Fenêtres sans chevauchement."
    )

    kpis = calculate_tumbling_kpis(df)

    show_metrics([
        (
            "Fenêtres distinctes",
            fmt_number(kpis["distinct_windows"]),
        ),
        (
            "Trajets terminés",
            fmt_number(kpis["completed_trips"]),
        ),
        (
            "Chiffre d'affaires (MAD)",
            fmt_decimal(kpis["revenue_mad"]),
        ),
        (
            "Durée moyenne pondérée (min)",
            fmt_decimal(
                kpis["weighted_average_duration_min"]
            ),
        ),
    ])

    st.caption(
        f'{kpis["window_city_rows"]} lignes fenêtre-ville '
        "matérialisées dans le périmètre sélectionné."
    )

    if df.empty:

        st.info("Aucune fenêtre disponible.")

        return

    st.divider()

    city_stats = tumbling_by_city(df)

    left, right = st.columns(2)

    with left:

        st.markdown("#### Trajets terminés par ville")

        fig = px.bar(
            city_stats,
            x="city",
            y="completed_trips",
            color="city",
            color_discrete_map=CITY_COLORS,
            text_auto=True,
            labels={
                "city": "Ville",
                "completed_trips": "Trajets",
            },
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "stream_tumbling_trips")

    with right:

        st.markdown("#### Chiffre d'affaires par ville")

        fig = px.bar(
            city_stats,
            x="city",
            y="revenue_mad",
            color="city",
            color_discrete_map=CITY_COLORS,
            text_auto=".2f",
            labels={
                "city": "Ville",
                "revenue_mad": "Revenus (MAD)",
            },
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "stream_tumbling_revenue")

    st.divider()

    window_data = add_window_label(df)

    st.markdown("#### Trajets par fenêtre temporelle")

    fig = px.bar(
        window_data,
        x="window_label",
        y="completed_trips",
        color="city",
        color_discrete_map=CITY_COLORS,
        barmode="group",
        labels={
            "window_label": "Début de fenêtre (UTC)",
            "completed_trips": "Trajets",
        },
        text_auto=True,
    )

    show_chart(fig, "stream_tumbling_windows")

    st.caption(
        "Seules les fenêtres disponibles sont affichées, "
        "sans représentation proportionnelle des intervalles."
    )

    st.markdown("#### Revenus par fenêtre")

    fig = px.bar(
        window_data,
        x="window_label",
        y="revenue_mad",
        color="city",
        color_discrete_map=CITY_COLORS,
        barmode="group",
        labels={
            "window_label": "Début de fenêtre (UTC)",
            "revenue_mad": "Revenus (MAD)",
        },
    )

    show_chart(fig, "stream_tumbling_window_revenue")

    st.markdown("#### Données Gold Tumbling")

    show_table(df)


# ============================================================
# TAB 3 - SLIDING WINDOW
# ============================================================

def render_sliding(df, version):

    st.subheader("Sliding Window")

    st.caption(
        f"Delta Lake version {version} | "
        "Fenêtres de 10 minutes, glissement de 5 minutes."
    )

    if df.empty:

        st.info("Aucune fenêtre disponible.")

        return

    show_metrics([
        (
            "Lignes fenêtre-ville",
            fmt_number(len(df)),
        ),
        (
            "Villes représentées",
            fmt_number(df["city"].nunique()),
        ),
        (
            "Taux maximal de panne (%)",
            fmt_decimal(df["fault_rate_pct"].max()),
        ),
        (
            "Taux maximal d'annulation (%)",
            fmt_decimal(
                df["cancellation_rate_pct"].max()
            ),
        ),
    ])

    st.info(
        "Les fenêtres Sliding se chevauchent. "
        "Leurs volumes ne sont pas additionnés "
        "pour calculer un total global."
    )

    st.divider()

    window_data = add_window_label(df)

    left, right = st.columns(2)

    with left:

        st.markdown("#### Taux de pannes par fenêtre")

        fig = px.scatter(
            window_data,
            x="window_label",
            y="fault_rate_pct",
            color="city",
            color_discrete_map=CITY_COLORS,
            labels={
                "window_label": "Fenêtre (UTC)",
                "fault_rate_pct": "Taux de pannes (%)",
            },
        )

        fig.update_traces(marker=dict(size=10))

        show_chart(fig, "stream_sliding_fault")

    with right:

        st.markdown("#### Taux d'annulation par fenêtre")

        fig = px.scatter(
            window_data,
            x="window_label",
            y="cancellation_rate_pct",
            color="city",
            color_discrete_map=CITY_COLORS,
            labels={
                "window_label": "Fenêtre (UTC)",
                "cancellation_rate_pct": "Annulations (%)",
            },
        )

        fig.update_traces(marker=dict(size=10))

        show_chart(fig, "stream_sliding_cancel")

    st.caption(
        "Les points représentent les fenêtres disponibles ; "
        "les intervalles entre fenêtres ne sont pas proportionnels."
    )

    st.divider()

    st.markdown("#### Dernière fenêtre disponible par ville")

    latest = latest_sliding_by_city(df)

    show_table(latest)

    st.markdown("#### Toutes les fenêtres Sliding")

    show_table(df)


# ============================================================
# TAB 4 - SESSION WINDOW
# ============================================================

def render_sessions(df, version):

    st.subheader("Session Window")

    st.caption(
        f"Delta Lake version {version} | "
        "Seuil d'inactivité : 5 minutes."
    )

    st.info(
        "Les sessions sont agrégées par utilisateur "
        "et ne possèdent pas de dimension ville."
    )

    users = sorted(
        df["user_id"].dropna().unique().tolist()
    )

    selected_user = st.selectbox(
        "Utilisateur",
        ["Tous les utilisateurs"] + users,
        key="stream_session_user",
        )

    filtered = filter_sessions(
        df,
        user_id=selected_user,
    )

    kpis = calculate_session_kpis(filtered)

    show_metrics([
        (
            "Sessions",
            fmt_number(kpis["total_sessions"]),
        ),
        (
            "Utilisateurs distincts",
            fmt_number(kpis["unique_users"]),
        ),
        (
            "Événements",
            fmt_number(kpis["total_events"]),
        ),
        (
            "Trajets terminés",
            fmt_number(kpis["completed_trips"]),
        ),
        (
            "Revenus (MAD)",
            fmt_decimal(kpis["revenue_mad"]),
        ),
        (
            "Durée moyenne (min)",
            fmt_decimal(
                kpis["average_session_duration_min"]
            ),
        ),
        (
            "Durée maximale (min)",
            fmt_decimal(
                kpis["max_session_duration_min"]
            ),
        ),
    ])

    st.caption(
        "Les durées de session incluent le délai "
        "d'inactivité de clôture de cinq minutes."
    )

    if filtered.empty:

        st.info("Aucune session disponible.")

        return

    st.divider()

    left, right = st.columns(2)

    with left:

        st.markdown("#### Distribution des durées")

        fig = px.histogram(
            filtered,
            x="session_duration_min",
            nbins=25,
            color_discrete_sequence=[PRIMARY],
            labels={
                "session_duration_min": "Durée (min)",
            },
        )

        fig.update_yaxes(title="Nombre de sessions")

        show_chart(fig, "stream_session_duration")

    with right:

        st.markdown("#### Nombre de trajets par session")

        trip_counts = (
            filtered.groupby("completed_trips")
            .size()
            .reset_index(name="session_count")
        )

        fig = px.bar(
            trip_counts,
            x="completed_trips",
            y="session_count",
            color_discrete_sequence=["#4682B4"],
            labels={
                "completed_trips": "Trajets terminés",
                "session_count": "Sessions",
            },
            text_auto=True,
        )

        fig.update_xaxes(dtick=1)

        show_chart(fig, "stream_session_trips")

    st.divider()

    st.markdown("#### Utilisateurs les plus actifs")

    user_stats = sessions_by_user(filtered)

    show_table(user_stats.head(20))

    st.markdown("#### Dernières sessions")

    show_table(
        filtered.sort_values(
            "session_start",
            ascending=False,
        ).head(100)
    )


# ============================================================
# TAB 5 - DELTA LAKE
# ============================================================

def render_delta(data):

    st.subheader("Delta Lake History et Time Travel")

    st.caption(
        "Consultation des versions historiques en lecture seule."
    )

    for container, name in zip(
            st.columns(3),
            ["tumbling", "sliding", "sessions"],
    ):

        with container:

            st.metric(
                f"{name.capitalize()} - version",
                data["versions"][name],
                border=True,
                help=(
                    f'{len(data[name])} lignes disponibles'
                ),
            )

    st.divider()

    name = st.selectbox(
        "Sélectionner une table Delta",
        options=list(TABLE_LABELS.keys()),
        format_func=lambda key: TABLE_LABELS[key],
        key="stream_delta_table",
    )

    current_version = data["versions"][name]

    try:

        history = cached_delta_history(name)

    except Exception:

        st.error("Impossible de lire l'historique Delta.")

        return

    history = history.loc[
        history["version"] <= current_version
        ].copy()

    if history.empty:

        st.info("Aucun historique disponible.")

        return

    st.markdown("#### Historique des transactions")

    history_columns = [
        column
        for column in [
            "version",
            "timestamp",
            "operation",
            "operationMetrics",
        ]
        if column in history.columns
    ]

    display_history = history[
        history_columns
    ].copy()

    if "operationMetrics" in display_history.columns:

        display_history["operationMetrics"] = (
            display_history["operationMetrics"]
            .map(
                lambda value: json.dumps(
                    value,
                    ensure_ascii=False,
                    default=str,
                )
            )
        )

    show_table(display_history)

    st.divider()

    st.markdown("#### Delta Lake Time Travel")

    versions = sorted(
        history["version"].astype(int).unique().tolist()
    )

    selected_version = st.selectbox(
        "Version historique à consulter",
        options=versions,
        key=f"stream_delta_version_{name}",
    )

    try:

        old_df = cached_delta_version(
            name,
            selected_version,
        )

    except Exception:

        st.error(
            "Cette version ne peut pas être relue. "
            "Les fichiers historiques sont peut-être "
            "indisponibles."
        )

        return

    current_df = data[name]

    show_metrics([
        (
            "Version historique",
            selected_version,
        ),
        (
            "Version actuelle",
            current_version,
        ),
        (
            "Lignes historiques",
            fmt_number(len(old_df)),
        ),
        (
            "Lignes actuelles",
            fmt_number(len(current_df)),
        ),
    ])

    difference = len(current_df) - len(old_df)

    st.metric(
        "Variation nette du nombre de lignes",
        fmt_number(difference),
        border=True,
    )

    comparison = pd.DataFrame({
        "version": [
            f"v{selected_version} historique",
            f"v{current_version} actuelle",
        ],
        "rows": [
            len(old_df),
            len(current_df),
        ],
    })

    fig = px.bar(
        comparison,
        x="version",
        y="rows",
        color="version",
        text_auto=True,
        color_discrete_sequence=[
            "#4682B4",
            PRIMARY,
        ],
        labels={
            "version": "Version Delta",
            "rows": "Nombre de lignes",
        },
    )

    fig.update_layout(showlegend=False)

    show_chart(fig, "stream_delta_comparison")

    left, right = st.columns(2)

    with left:

        st.markdown(
            f"#### Contenu version {selected_version}"
        )

        if old_df.empty:

            st.info(
                "Cette version contient zéro ligne."
            )

        else:

            show_table(old_df.head(100))

    with right:

        st.markdown(
            f"#### Contenu version {current_version}"
        )

        show_table(current_df.head(100))


# ============================================================
# PAGE HEADER
# ============================================================

render_page_header(
    "Streaming Analytics",
    "Analyse des événements et des fenêtres temporelles.",
)

st.caption(
    "Sources : MinIO Silver Parquet et Gold Delta Lake. "
    "Les données évoluent lorsque le pipeline Spark "
    "produit de nouveaux résultats."
)

auto_refresh = st.toggle(
    "Actualisation automatique toutes les 30 secondes",
    value=False,
    key="stream_auto_refresh",
)


# ============================================================
# REFRESHABLE DASHBOARD
# ============================================================

@st.fragment(
    run_every="30s" if auto_refresh else None
)
def render_streaming_dashboard():

    refresh_col, info_col = st.columns([1, 3])

    with refresh_col:

        if st.button(
                "Actualiser les données",
                icon=":material/refresh:",
                key="stream_manual_refresh",
        ):

            load_dashboard_streaming.clear()
            cached_delta_history.clear()
            cached_delta_version.clear()

    try:

        with st.spinner(
                "Chargement des données Streaming..."
        ):

            data, loaded_at = (
                load_dashboard_streaming()
            )

    except Exception as exc:

        st.error(
            f"Erreur de lecture MinIO : "
            f"{type(exc).__name__}"
        )

        return

    with info_col:

        st.caption(
            "Dernière lecture : "
            + loaded_at.strftime(
                "%d/%m/%Y %H:%M:%S UTC"
            )
        )

    silver = data["silver"]
    tumbling = data["tumbling"]
    sliding = data["sliding"]
    sessions = data["sessions"]

    if not silver.empty:

        last_event = (
            silver["event_time"].max()
        )

        st.caption(
            "Dernier événement Silver : "
            + last_event.strftime(
                "%d/%m/%Y %H:%M:%S UTC"
            )
        )

    # ========================================================
    # FILTERS
    # ========================================================

    st.subheader("Filtres")

    cities = sorted(
        set(silver["city"].dropna())
        | set(tumbling["city"].dropna())
        | set(sliding["city"].dropna())
    )

    city = st.selectbox(
        "Ville",
        ["Toutes les villes"] + cities,
        key="stream_city",
        )

    all_period = st.checkbox(
        "Toute la période disponible",
        value=True,
        key="stream_all_period",
    )

    start_date = None
    end_date = None

    if not all_period:

        dates = pd.concat([
            silver["event_time"],
            tumbling["window_start"],
            sliding["window_start"],
            sessions["session_start"],
        ]).dropna()

        if not dates.empty:

            min_date = dates.min().date()
            max_date = dates.max().date()

            c1, c2 = st.columns(2)

            with c1:

                start_date = st.date_input(
                    "Début (UTC)",
                    value=min_date,
                    min_value=min_date,
                    max_value=max_date,
                    key="stream_start_date",
                )

            with c2:

                end_date = st.date_input(
                    "Fin (UTC)",
                    value=max_date,
                    min_value=min_date,
                    max_value=max_date,
                    key="stream_end_date",
                )

            if start_date > end_date:

                st.error("Période invalide.")

                return

    # ========================================================
    # APPLY FILTERS
    # ========================================================

    silver_filtered = filter_streaming_data(
        silver,
        time_column="event_time",
        city=city,
        start_date=start_date,
        end_date=end_date,
    )

    tumbling_filtered = filter_streaming_data(
        tumbling,
        time_column="window_start",
        city=city,
        start_date=start_date,
        end_date=end_date,
    )

    sliding_filtered = filter_streaming_data(
        sliding,
        time_column="window_start",
        city=city,
        start_date=start_date,
        end_date=end_date,
    )

    sessions_filtered = filter_streaming_data(
        sessions,
        time_column="session_start",
        start_date=start_date,
        end_date=end_date,
    )

    st.caption(
        "Le filtre ville concerne Silver, Tumbling et Sliding. "
        "Les sessions utilisent la période et le filtre utilisateur. "
        "Delta Lake reste indépendant des filtres métier."
    )

    st.divider()

    # ========================================================
    # TABS
    # ========================================================

    t1, t2, t3, t4, t5 = st.tabs([
        "Silver Streaming",
        "Tumbling",
        "Sliding",
        "Sessions",
        "Delta Lake",
    ])

    with t1:

        render_silver(silver_filtered)

    with t2:

        render_tumbling(
            tumbling_filtered,
            data["versions"]["tumbling"],
        )

    with t3:

        render_sliding(
            sliding_filtered,
            data["versions"]["sliding"],
        )

    with t4:

        render_sessions(
            sessions_filtered,
            data["versions"]["sessions"],
        )

    with t5:

        render_delta(data)


render_streaming_dashboard()
