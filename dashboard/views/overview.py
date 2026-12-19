
from datetime import datetime, timezone

import streamlit as st
import plotly.express as px

from dashboard.components.layout import render_page_header

from dashboard.services.overview_service import (
    load_overview_data,
    calculate_kpis,
    revenue_by_city,
    trips_by_city,
    stations_by_city,
    events_by_status,
    trips_by_vehicle,
)


# ============================================================
# CONFIGURATION
# ============================================================

COLORS = {
    "primary": "#16877C",
    "secondary": "#102E38",
    "blue": "#4682B4",
    "orange": "#F59E0B",
    "red": "#DC2626",
}

CITY_COLORS = {
    "Casablanca": "#16877C",
    "Rabat": "#4682B4",
    "Marrakech": "#F59E0B",
    "Tanger": "#8B5CF6",
}

VEHICLE_COLORS = {
    "EBIKE": "#16877C",
    "BIKE": "#4682B4",
    "SCOOTER": "#F59E0B",
}

STATUS_COLORS = {
    "RESERVED": "#4682B4",
    "UNLOCKED": "#8B5CF6",
    "ENDED": "#16877C",
    "CANCELLED": "#F59E0B",
    "FAULT_REPORTED": "#DC2626",
}


# ============================================================
# FORMATTING
# ============================================================

def format_number(value):

    return f"{value:,}".replace(",", " ")


def format_decimal(value, decimals=2):

    return (
        f"{value:,.{decimals}f}"
        .replace(",", " ")
        .replace(".", ",")
    )


# ============================================================
# CACHE
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def load_dashboard_data():

    historical, streaming, stations = load_overview_data()

    loaded_at = datetime.now(timezone.utc)

    return historical, streaming, stations, loaded_at


# ============================================================
# PLOTLY CONFIGURATION
# ============================================================

def configure_chart(fig):

    fig.update_layout(
        template="plotly_white",
        height=360,
        margin=dict(
            l=20,
            r=20,
            t=30,
            b=20,
        ),
        font=dict(
            family="Arial",
            size=12,
        ),
        legend_title_text="",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )

    return fig


# ============================================================
# PAGE HEADER
# ============================================================

render_page_header(
    "Vue d'ensemble",
    "Plateforme intelligente d'analyse de la mobilité urbaine au Maroc.",
)

st.caption(
    "Indicateurs calculés à partir des données simulées "
    "et stockées dans le Data Lake Pedali."
)


# ============================================================
# REFRESH
# ============================================================

refresh_col, info_col = st.columns([1, 3])

with refresh_col:

    if st.button(
            "Actualiser les données",
            icon=":material/refresh:",
            use_container_width=True,
    ):

        load_dashboard_data.clear()


# ============================================================
# DATA LOADING
# ============================================================

try:

    with st.spinner("Chargement des données MinIO..."):

        historical, streaming, stations, loaded_at = (
            load_dashboard_data()
        )

except Exception as exc:

    st.error(
        f"Impossible de charger les données : "
        f"{type(exc).__name__}"
    )

    st.info(
        "Vérifiez que MinIO est démarré et que "
        "les datasets Silver et Gold sont disponibles."
    )

    st.stop()


with info_col:

    st.caption(
        f"Dernière lecture des données : "
        f"{loaded_at.strftime('%d/%m/%Y %H:%M:%S')} UTC"
    )


# ============================================================
# GEOGRAPHICAL FILTER
# ============================================================

st.subheader("Filtres")

cities = sorted(
    stations["city"].dropna().unique().tolist()
)

filter_col, source_col = st.columns(2)

with filter_col:

    selected_city = st.selectbox(
        "Sélectionner une ville",
        ["Toutes les villes"] + cities,
        )

with source_col:

    st.caption("Sources analytiques")

    st.success(
        "Silver Parquet et Gold Graph Input",
        icon=":material/database:",
    )


# ============================================================
# KPI CALCULATION
# ============================================================

kpis = calculate_kpis(
    historical,
    streaming,
    stations,
    city=selected_city,
)

st.divider()

st.subheader("Indicateurs clés de performance")


# ============================================================
# KPI ROW 1
# ============================================================

c1, c2, c3, c4 = st.columns(4)

with c1:

    st.metric(
        "Événements historiques",
        format_number(kpis["historical_events"]),
        border=True,
    )

with c2:

    st.metric(
        "Trajets terminés",
        format_number(kpis["completed_trips"]),
        border=True,
    )

with c3:

    st.metric(
        "Chiffre d'affaires (MAD)",
        format_decimal(kpis["total_revenue"]),
        border=True,
    )

with c4:

    st.metric(
        "Utilisateurs distincts",
        format_number(kpis["unique_users"]),
        border=True,
    )


# ============================================================
# KPI ROW 2
# ============================================================

c5, c6, c7, c8 = st.columns(4)

with c5:

    st.metric(
        "Stations",
        format_number(kpis["total_stations"]),
        border=True,
    )

with c6:

    capacity = kpis["total_capacity"]

    st.metric(
        "Capacité totale",
        format_number(capacity) if capacity is not None else "N/D",
        border=True,
        help="Nombre total de bornes des stations sélectionnées.",
    )

with c7:

    st.metric(
        "Distance moyenne",
        f'{format_decimal(kpis["average_distance_km"])} km',
        border=True,
    )

with c8:

    st.metric(
        "Durée moyenne",
        f'{format_decimal(kpis["average_duration_min"])} min',
        border=True,
    )


# ============================================================
# KPI ROW 3
# ============================================================

c9, c10, c11, c12 = st.columns(4)

with c9:

    st.metric(
        "Événements streaming",
        format_number(kpis["streaming_events"]),
        border=True,
    )

with c10:

    st.metric(
        "Trajets distincts",
        format_number(kpis["unique_trips"]),
        border=True,
    )

with c11:

    st.metric(
        "Revenu moyen par trajet",
        f'{format_decimal(kpis["average_revenue"])} MAD',
        border=True,
    )

with c12:

    st.metric(
        "Villes couvertes",
        format_number(kpis["total_cities"]),
        border=True,
    )

st.caption(
    "Les KPI historiques et streaming sont présentés "
    "séparément pour éviter tout mélange des populations."
)


# ============================================================
# GLOBAL CITY COMPARISON
# ============================================================

st.divider()

st.subheader("Comparaison entre les villes")

st.caption(
    "Comparaison globale des quatre villes, "
    "indépendamment du filtre sélectionné."
)

revenue_data = revenue_by_city(historical)
trips_data = trips_by_city(historical)

left, right = st.columns(2)


# Revenue chart

with left:

    with st.container(border=True):

        st.markdown("#### Chiffre d'affaires par ville")

        fig_revenue = px.bar(
            revenue_data,
            x="city",
            y="revenue_mad",
            color="city",
            color_discrete_map=CITY_COLORS,
            text_auto=".2f",
            labels={
                "city": "Ville",
                "revenue_mad": "Chiffre d'affaires (MAD)",
            },
        )

        fig_revenue.update_layout(
            showlegend=False,
        )

        st.plotly_chart(
            configure_chart(fig_revenue),
            use_container_width=True,
            key="overview_revenue_chart",
        )


# Trips chart

with right:

    with st.container(border=True):

        st.markdown("#### Trajets terminés par ville")

        fig_trips = px.bar(
            trips_data,
            x="city",
            y="completed_trips",
            color="city",
            color_discrete_map=CITY_COLORS,
            text_auto=True,
            labels={
                "city": "Ville",
                "completed_trips": "Trajets terminés",
            },
        )

        fig_trips.update_layout(
            showlegend=False,
        )

        st.plotly_chart(
            configure_chart(fig_trips),
            use_container_width=True,
            key="overview_trips_chart",
        )


# ============================================================
# FILTERED MOBILITY ANALYTICS
# ============================================================

st.divider()

st.subheader("Analyse de la mobilité")

st.caption(f"Périmètre sélectionné : {selected_city}")

vehicle_data = trips_by_vehicle(
    historical,
    city=selected_city,
)

status_data = events_by_status(
    historical,
    city=selected_city,
)

left, right = st.columns(2)


# Vehicle distribution

with left:

    with st.container(border=True):

        st.markdown("#### Trajets par type de véhicule")

        if vehicle_data.empty:

            st.info("Aucun trajet terminé disponible.")

        else:

            fig_vehicle = px.pie(
                vehicle_data,
                names="vehicle_type",
                values="completed_trips",
                color="vehicle_type",
                color_discrete_map=VEHICLE_COLORS,
                hole=0.55,
            )

            fig_vehicle.update_traces(
                textposition="inside",
                textinfo="percent+label",
            )

            st.plotly_chart(
                configure_chart(fig_vehicle),
                use_container_width=True,
                key="overview_vehicle_chart",
            )


# Status distribution

with right:

    with st.container(border=True):

        st.markdown("#### Répartition des événements")

        if status_data.empty:

            st.info("Aucun événement disponible.")

        else:

            fig_status = px.bar(
                status_data,
                x="event_count",
                y="status",
                color="status",
                color_discrete_map=STATUS_COLORS,
                orientation="h",
                text_auto=True,
                labels={
                    "event_count": "Nombre d'événements",
                    "status": "Statut",
                },
            )

            fig_status.update_layout(
                showlegend=False,
            )

            fig_status.update_yaxes(
                autorange="reversed",
            )

            st.plotly_chart(
                configure_chart(fig_status),
                use_container_width=True,
                key="overview_status_chart",
            )


# ============================================================
# GEOGRAPHICAL DISTRIBUTION
# ============================================================

st.divider()

st.subheader("Périmètre géographique")

station_data = stations_by_city(stations)

city_columns = st.columns(4)

for column, (_, station_row) in zip(
        city_columns,
        station_data.iterrows(),
):

    with column:

        st.metric(
            station_row["city"],
            f'{station_row["station_count"]} stations',
            border=True,
        )


# ============================================================
# MEDALLION ARCHITECTURE
# ============================================================

st.divider()

st.subheader("Architecture analytique")

bronze, silver, gold = st.columns(3)

with bronze:

    with st.container(border=True):

        st.markdown("### 🟤 Bronze")

        st.write(
            "Ingestion des événements bruts provenant "
            "de Kafka et des fichiers JSON."
        )

with silver:

    with st.container(border=True):

        st.markdown("### ⚪ Silver")

        st.write(
            "Nettoyage, déduplication, enrichissement "
            "et stockage au format Parquet."
        )

with gold:

    with st.container(border=True):

        st.markdown("### 🟡 Gold")

        st.write(
            "Indicateurs métier, tables Delta Lake "
            "et résultats d'analyse des graphes."
        )


# ============================================================
# DATA AVAILABILITY
# ============================================================

st.divider()

st.subheader("Disponibilité des données")

d1, d2, d3 = st.columns(3)

with d1:

    st.success(
        f"Historique : {format_number(len(historical))} événements"
    )

with d2:

    st.success(
        f"Streaming : {format_number(len(streaming))} événements"
    )

with d3:

    st.success(
        f"Référentiel : {format_number(len(stations))} stations"
    )
