
import streamlit as st
import plotly.express as px

from dashboard.components.layout import render_page_header

from dashboard.services.batch_service import (
    load_completed_trips,
    filter_trips,
    calculate_batch_kpis,
    analytics_by_city,
    analytics_by_vehicle,
    analytics_by_city_vehicle,
    analytics_by_zone,
    analytics_by_city_zone,
    top_start_stations,
    analytics_by_trip_band,
    daily_activity,
    hourly_activity,
    export_trips_csv,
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

VEHICLE_COLORS = {
    "EBIKE": "#16877C",
    "BIKE": "#4682B4",
    "SCOOTER": "#F59E0B",
}

BAND_COLORS = {
    "court": "#4682B4",
    "moyen": "#16877C",
    "long": "#F59E0B",
}


# ============================================================
# FORMATTING
# ============================================================

def format_number(value):

    return f"{value:,}".replace(",", " ")


def format_decimal(value):

    return (
        f"{value:,.2f}"
        .replace(",", " ")
        .replace(".", ",")
    )


def configure_chart(fig):

    fig.update_layout(
        template="plotly_white",
        height=380,
        margin=dict(l=20, r=20, t=30, b=20),
        legend_title_text="",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )

    return fig


def show_chart(fig, key):

    st.plotly_chart(
        configure_chart(fig),
        use_container_width=True,
        key=key,
    )


# ============================================================
# CACHE
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def load_batch_data():

    return load_completed_trips()


# ============================================================
# PAGE HEADER
# ============================================================

render_page_header(
    "Batch Analytics",
    "Analyse historique des trajets terminés de Pedali.",
)

st.caption(
    "Source : Silver Parquet - silver/trips_history/ "
    "| Statut : ENDED | Données simulées"
)

if st.button(
        "Actualiser les données",
        icon=":material/refresh:",
):

    load_batch_data.clear()


# ============================================================
# DATA LOADING
# ============================================================

try:

    with st.spinner("Chargement des données historiques..."):

        trips = load_batch_data()

except Exception as exc:

    st.error(
        f"Impossible de charger les données : "
        f"{type(exc).__name__}"
    )

    st.stop()

if trips.empty:

    st.warning("Aucun trajet terminé disponible.")

    st.stop()


# ============================================================
# FILTER OPTIONS
# ============================================================

cities = sorted(
    trips["city"].dropna().unique().tolist()
)

vehicles = sorted(
    trips["vehicle_type"].dropna().unique().tolist()
)

zones = sorted(
    trips["start_zone_type"].dropna().unique().tolist()
)

min_date = trips["event_date"].min()
max_date = trips["event_date"].max()


# ============================================================
# FILTERS
# ============================================================

st.subheader("Filtres d'analyse")

f1, f2, f3 = st.columns(3)

with f1:

    selected_city = st.selectbox(
        "Ville",
        ["Toutes les villes"] + cities,
        key="batch_city",
        )

with f2:

    selected_vehicles = st.multiselect(
        "Types de véhicules",
        options=vehicles,
        default=vehicles,
        key="batch_vehicles",
    )

with f3:

    selected_zones = st.multiselect(
        "Types de zones",
        options=zones,
        default=zones,
        key="batch_zones",
    )

d1, d2 = st.columns(2)

with d1:

    start_date = st.date_input(
        "Date de début (UTC)",
        value=min_date,
        min_value=min_date,
        max_value=max_date,
        key="batch_start_date",
    )

with d2:

    end_date = st.date_input(
        "Date de fin (UTC)",
        value=max_date,
        min_value=min_date,
        max_value=max_date,
        key="batch_end_date",
    )

if start_date > end_date:

    st.error(
        "La date de début doit précéder la date de fin."
    )

    st.stop()


# ============================================================
# APPLY FILTERS
# ============================================================

filtered = filter_trips(
    trips,
    city=selected_city,
    vehicle_types=selected_vehicles,
    zone_types=selected_zones,
    start_date=start_date,
    end_date=end_date,
)

st.caption(
    f"{format_number(len(filtered))} trajets sélectionnés "
    f"sur {format_number(len(trips))} trajets terminés."
)


# ============================================================
# KPI
# ============================================================

kpis = calculate_batch_kpis(filtered)

st.divider()

st.subheader("Indicateurs historiques")

c1, c2, c3, c4 = st.columns(4)

with c1:

    st.metric(
        "Trajets terminés",
        format_number(kpis["completed_trips"]),
        border=True,
    )

with c2:

    st.metric(
        "Chiffre d'affaires (MAD)",
        format_decimal(kpis["total_revenue"]),
        border=True,
    )

with c3:

    st.metric(
        "Durée moyenne (min)",
        format_decimal(kpis["average_duration_min"]),
        border=True,
    )

with c4:

    st.metric(
        "Distance moyenne (km)",
        format_decimal(kpis["average_distance_km"]),
        border=True,
    )

c5, c6, c7, c8 = st.columns(4)

with c5:

    st.metric(
        "Distance totale (km)",
        format_decimal(kpis["total_distance_km"]),
        border=True,
    )

with c6:

    st.metric(
        "Utilisateurs distincts",
        format_number(kpis["unique_users"]),
        border=True,
    )

with c7:

    st.metric(
        "Stations de départ actives",
        format_number(kpis["active_start_stations"]),
        border=True,
    )

with c8:

    st.metric(
        "Revenu moyen (MAD)",
        format_decimal(kpis["average_revenue"]),
        border=True,
    )

if filtered.empty:

    st.warning(
        "Aucun trajet ne correspond aux filtres sélectionnés."
    )

    st.stop()


# ============================================================
# ANALYTICAL TABS
# ============================================================

st.divider()

tab_city, tab_zone, tab_time, tab_data = st.tabs(
    [
        "Villes et véhicules",
        "Zones et stations",
        "Temps et durées",
        "Données et export",
    ]
)


# ============================================================
# TAB 1 - CITIES AND VEHICLES
# ============================================================

with tab_city:

    st.subheader("Analyse par ville et véhicule")

    city_stats = analytics_by_city(filtered)

    vehicle_stats = analytics_by_vehicle(filtered)

    city_vehicle_stats = (
        analytics_by_city_vehicle(filtered)
    )

    left, right = st.columns(2)

    with left:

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
                "revenue_mad": "Chiffre d'affaires (MAD)",
            },
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "batch_revenue_city")

    with right:

        st.markdown("#### Trajets par véhicule")

        fig = px.pie(
            vehicle_stats,
            names="vehicle_type",
            values="completed_trips",
            color="vehicle_type",
            color_discrete_map=VEHICLE_COLORS,
            hole=0.50,
        )

        fig.update_traces(
            textinfo="percent+label"
        )

        show_chart(fig, "batch_vehicle_distribution")

    st.markdown(
        "#### Durée moyenne par ville et type de véhicule"
    )

    fig = px.bar(
        city_vehicle_stats,
        x="city",
        y="average_duration_min",
        color="vehicle_type",
        color_discrete_map=VEHICLE_COLORS,
        barmode="group",
        text_auto=".2f",
        labels={
            "city": "Ville",
            "average_duration_min": "Durée moyenne (min)",
            "vehicle_type": "Véhicule",
        },
    )

    show_chart(fig, "batch_city_vehicle_duration")

    st.markdown(
        "#### Tableau détaillé par ville et véhicule"
    )

    st.dataframe(
        city_vehicle_stats,
        use_container_width=True,
        hide_index=True,
    )


# ============================================================
# TAB 2 - ZONES AND STATIONS
# ============================================================

with tab_zone:

    st.subheader("Analyse des zones et stations")

    zone_stats = analytics_by_zone(filtered)

    city_zone_stats = analytics_by_city_zone(
        filtered
    )

    left, right = st.columns(2)

    with left:

        st.markdown("#### Trajets par type de zone")

        fig = px.bar(
            zone_stats,
            x="start_zone_type",
            y="completed_trips",
            color_discrete_sequence=[PRIMARY],
            text_auto=True,
            labels={
                "start_zone_type": "Type de zone",
                "completed_trips": "Trajets terminés",
            },
        )

        show_chart(fig, "batch_zone_trips")

    with right:

        st.markdown(
            "#### Chiffre d'affaires par type de zone"
        )

        fig = px.bar(
            zone_stats,
            x="start_zone_type",
            y="revenue_mad",
            color_discrete_sequence=["#4682B4"],
            text_auto=".2f",
            labels={
                "start_zone_type": "Type de zone",
                "revenue_mad": "Chiffre d'affaires (MAD)",
            },
        )

        show_chart(fig, "batch_zone_revenue")

    st.markdown("#### Analyse par ville et zone")

    st.dataframe(
        city_zone_stats,
        use_container_width=True,
        hide_index=True,
    )

    st.divider()

    st.markdown("#### Top 5 des stations de départ")

    top5 = top_start_stations(
        filtered,
        limit=5,
    )

    fig = px.bar(
        top5,
        x="completed_trips",
        y="start_station",
        color="city",
        color_discrete_map=CITY_COLORS,
        orientation="h",
        text_auto=True,
        hover_name="start_station_name",
        labels={
            "start_station": "Station de départ",
            "completed_trips": "Trajets terminés",
            "city": "Ville",
        },
    )

    fig.update_yaxes(
        categoryorder="array",
        categoryarray=(
            top5["start_station"].tolist()[::-1]
        ),
    )

    show_chart(fig, "batch_top5_stations")

    st.dataframe(
        top5,
        use_container_width=True,
        hide_index=True,
    )


# ============================================================
# TAB 3 - TIME ANALYTICS
# ============================================================

with tab_time:

    st.subheader("Analyse temporelle")

    st.caption(
        "Les dates et les heures correspondent "
        "aux événements de fin de trajet en UTC."
    )

    daily = daily_activity(filtered)
    hourly = hourly_activity(filtered)
    bands = analytics_by_trip_band(filtered)

    left, right = st.columns(2)

    with left:

        st.markdown("#### Trajets terminés par jour")

        fig = px.line(
            daily,
            x="event_date",
            y="completed_trips",
            markers=True,
            color_discrete_sequence=[PRIMARY],
            labels={
                "event_date": "Date",
                "completed_trips": "Trajets terminés",
            },
        )

        show_chart(fig, "batch_daily_trips")

    with right:

        st.markdown(
            "#### Chiffre d'affaires quotidien"
        )

        fig = px.line(
            daily,
            x="event_date",
            y="revenue_mad",
            markers=True,
            color_discrete_sequence=["#4682B4"],
            labels={
                "event_date": "Date",
                "revenue_mad": "Chiffre d'affaires (MAD)",
            },
        )

        show_chart(fig, "batch_daily_revenue")

    st.markdown("#### Activité par heure (UTC)")

    fig = px.bar(
        hourly,
        x="hour",
        y="completed_trips",
        color_discrete_sequence=[PRIMARY],
        labels={
            "hour": "Heure de fin du trajet",
            "completed_trips": "Trajets terminés",
        },
    )

    fig.update_xaxes(
        tickmode="linear",
        tick0=0,
        dtick=1,
        range=[-0.5, 23.5],
    )

    show_chart(fig, "batch_hourly_activity")

    st.divider()

    st.markdown("#### Classification des durées")

    st.caption(
        "Court : moins de 10 min | "
        "Moyen : de 10 à 30 min | "
        "Long : plus de 30 min."
    )

    left, right = st.columns(2)

    with left:

        fig = px.pie(
            bands,
            names="trip_band",
            values="completed_trips",
            color="trip_band",
            color_discrete_map=BAND_COLORS,
            hole=0.50,
        )

        fig.update_traces(
            textinfo="percent+label"
        )

        show_chart(fig, "batch_trip_bands")

    with right:

        fig = px.bar(
            bands,
            x="trip_band",
            y="revenue_mad",
            color="trip_band",
            color_discrete_map=BAND_COLORS,
            text_auto=".2f",
            labels={
                "trip_band": "Catégorie",
                "revenue_mad": "Chiffre d'affaires (MAD)",
            },
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "batch_band_revenue")

    st.dataframe(
        bands,
        use_container_width=True,
        hide_index=True,
    )


# ============================================================
# TAB 4 - DATA AND CSV EXPORT
# ============================================================

with tab_data:

    st.subheader("Données historiques filtrées")

    st.caption(
        "Aperçu des 500 trajets les plus récents. "
        "L'export CSV contient tous les trajets sélectionnés."
    )

    preview_columns = [
        "trip_id",
        "city",
        "vehicle_type",
        "start_station",
        "start_station_name",
        "end_station",
        "start_zone_type",
        "duration_min",
        "distance_km",
        "price_mad",
        "trip_band",
        "event_time",
    ]

    sorted_data = filtered.sort_values(
        "event_time",
        ascending=False,
    )

    preview = sorted_data[
        preview_columns
    ].head(500)

    st.dataframe(
        preview,
        use_container_width=True,
        hide_index=True,
        height=450,
    )

    st.info(
        f"Nombre total de trajets exportables : "
        f"{format_number(len(filtered))}"
    )

    st.download_button(
        label="Exporter les trajets en CSV",
        data=export_trips_csv(sorted_data),
        file_name="pedali_batch_trips.csv",
        mime="text/csv",
        icon=":material/download:",
        type="primary",
    )
