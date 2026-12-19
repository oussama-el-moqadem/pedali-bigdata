
import streamlit as st
import plotly.express as px

from dashboard.components.layout import render_page_header

from dashboard.services.station_service import (
    load_station_data,
    filter_stations,
    calculate_station_kpis,
    stations_by_city,
    stations_by_zone,
    top_active_stations,
    top_deficit_stations,
    top_surplus_stations,
)


# ============================================================
# CONFIGURATION
# ============================================================

PRIMARY = "#16877C"

BALANCE_COLORS = {
    "Déficitaire": "#DC2626",
    "Excédentaire": "#16877C",
    "Équilibrée": "#94A3B8",
}

CITY_COLORS = {
    "Casablanca": "#16877C",
    "Rabat": "#4682B4",
    "Marrakech": "#F59E0B",
    "Tanger": "#8B5CF6",
}

STATION_COLUMNS = [
    "station_id",
    "name",
    "city",
    "district",
    "zone_type",
    "capacity",
    "departures",
    "arrivals",
    "net_balance",
    "balance_status",
]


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
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        key=key,
    )


def show_table(df):

    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
    )


# ============================================================
# CACHE
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def load_station_dashboard():

    return load_station_data()


# ============================================================
# PAGE HEADER
# ============================================================

render_page_header(
    "Stations et carte",
    "Cartographie et analyse du réseau de stations Pedali.",
)

st.caption(
    "Source : Gold Graph Input et Silver historique. "
    "Les coordonnées et données des stations sont simulées."
)

if st.button(
        "Actualiser les données",
        icon=":material/refresh:",
        key="stations_refresh",
):

    load_station_dashboard.clear()


# ============================================================
# LOAD DATA
# ============================================================

try:

    with st.spinner(
            "Chargement du réseau de stations..."
    ):

        stations = load_station_dashboard()

except Exception as exc:

    st.error(
        f"Impossible de charger les stations : "
        f"{type(exc).__name__}"
    )

    st.stop()


# ============================================================
# FILTERS
# ============================================================

st.subheader("Filtres")

cities = sorted(
    stations["city"].unique().tolist()
)

zones = sorted(
    stations["zone_type"].unique().tolist()
)

statuses = [
    "Déficitaire",
    "Excédentaire",
    "Équilibrée",
]

f1, f2 = st.columns(2)

with f1:

    selected_city = st.selectbox(
        "Ville",
        ["Toutes les villes"] + cities,
        key="stations_city",
        )

with f2:

    search = st.text_input(
        "Rechercher une station",
        placeholder=(
            "Identifiant, nom ou quartier..."
        ),
        key="stations_search",
    )

f3, f4 = st.columns(2)

with f3:

    selected_zones = st.multiselect(
        "Types de zones",
        options=zones,
        default=zones,
        key="stations_zones",
    )

with f4:

    selected_statuses = st.multiselect(
        "Équilibre des stations",
        options=statuses,
        default=statuses,
        key="stations_balance",
    )


# ============================================================
# APPLY FILTERS
# ============================================================

filtered = filter_stations(
    stations,
    city=selected_city,
    zone_types=selected_zones,
    balance_status=selected_statuses,
    search=search,
)

st.caption(
    f"{len(filtered)} stations sélectionnées "
    f"sur {len(stations)} stations."
)


# ============================================================
# KPI
# ============================================================

st.divider()

st.subheader("Indicateurs du réseau")

kpis = calculate_station_kpis(filtered)

show_metrics([
    (
        "Stations",
        format_number(kpis["total_stations"]),
    ),
    (
        "Capacité totale",
        format_number(kpis["total_capacity"]),
    ),
    (
        "Départs",
        format_number(kpis["total_departures"]),
    ),
    (
        "Arrivées",
        format_number(kpis["total_arrivals"]),
    ),
    (
        "Stations déficitaires",
        format_number(kpis["deficit_stations"]),
    ),
    (
        "Stations excédentaires",
        format_number(kpis["surplus_stations"]),
    ),
    (
        "Stations équilibrées",
        format_number(kpis["balanced_stations"]),
    ),
    (
        "Solde net",
        format_number(kpis["net_balance"]),
    ),
])

st.caption(
    "Les soldes représentent les flux cumulés historiques, "
    "pas le stock réel de véhicules disponible."
)

if filtered.empty:

    st.warning(
        "Aucune station ne correspond aux filtres."
    )

    st.stop()


# ============================================================
# ANALYTICAL TABS
# ============================================================

st.divider()

tab_map, tab_analysis, tab_balance, tab_data = st.tabs([
    "Carte interactive",
    "Analyse du réseau",
    "Équilibre des stations",
    "Données détaillées",
])


# ============================================================
# TAB 1 - INTERACTIVE MAP
# ============================================================

with tab_map:

    st.subheader("Carte des stations Pedali")

    st.caption(
        "Survolez un point pour consulter les informations "
        "de la station. Utilisez le zoom pour explorer le réseau."
    )

    m1, m2 = st.columns(2)

    with m1:

        size_option = st.selectbox(
            "Taille des points",
            [
                "Capacité",
                "Nombre de mouvements",
            ],
            key="station_map_size",
        )

    with m2:

        map_option = st.selectbox(
            "Fond de carte",
            [
                "Carte claire",
                "OpenStreetMap",
                "Sans fond de carte",
            ],
            key="station_map_style",
        )

    map_styles = {
        "Carte claire": "carto-positron",
        "OpenStreetMap": "open-street-map",
        "Sans fond de carte": "white-bg",
    }

    map_data = filtered.copy()

    if size_option == "Capacité":

        map_data["marker_size"] = (
            map_data["capacity"]
        )

    else:

        map_data["marker_size"] = (
            map_data["total_movements"]
            .clip(lower=1)
        )

    center = {
        "lat": float(
            map_data["latitude"].mean()
        ),
        "lon": float(
            map_data["longitude"].mean()
        ),
    }

    if len(map_data) == 1:

        zoom = 14

    elif map_data["city"].nunique() == 1:

        zoom = 10.5

    else:

        zoom = 5.5

    fig_map = px.scatter_map(
        map_data,
        lat="latitude",
        lon="longitude",
        color="balance_status",
        color_discrete_map=BALANCE_COLORS,
        size="marker_size",
        size_max=22,
        hover_name="name",
        hover_data={
            "station_id": True,
            "city": True,
            "district": True,
            "zone_type": True,
            "capacity": True,
            "departures": True,
            "arrivals": True,
            "net_balance": True,
            "latitude": False,
            "longitude": False,
            "marker_size": False,
        },
        labels={
            "station_id": "ID station",
            "city": "Ville",
            "district": "Quartier",
            "zone_type": "Zone",
            "capacity": "Capacité",
            "departures": "Départs",
            "arrivals": "Arrivées",
            "net_balance": "Solde net",
            "balance_status": "Équilibre",
        },
        center=center,
        zoom=zoom,
        map_style=map_styles[map_option],
        height=650,
    )

    fig_map.update_layout(
        margin=dict(
            l=0,
            r=0,
            t=0,
            b=0,
        ),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
        ),
    )

    st.plotly_chart(
        fig_map,
        use_container_width=True,
        config={"scrollZoom": True},
        key="stations_interactive_map",
    )

    st.caption(
        "Rouge : déficitaire | "
        "Vert : excédentaire | "
        "Gris : équilibrée."
    )


# ============================================================
# TAB 2 - NETWORK ANALYSIS
# ============================================================

with tab_analysis:

    st.subheader("Analyse du réseau")

    city_stats = stations_by_city(filtered)

    zone_stats = stations_by_zone(filtered)

    left, right = st.columns(2)

    with left:

        st.markdown("#### Stations par ville")

        fig = px.bar(
            city_stats,
            x="city",
            y="station_count",
            color="city",
            color_discrete_map=CITY_COLORS,
            text_auto=True,
            labels={
                "city": "Ville",
                "station_count": "Stations",
            },
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "station_city_count")

    with right:

        st.markdown("#### Capacité par ville")

        fig = px.bar(
            city_stats,
            x="city",
            y="total_capacity",
            color="city",
            color_discrete_map=CITY_COLORS,
            text_auto=True,
            labels={
                "city": "Ville",
                "total_capacity": "Capacité",
            },
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "station_city_capacity")

    st.divider()

    left, right = st.columns(2)

    with left:

        st.markdown("#### Répartition des zones")

        fig = px.pie(
            zone_stats,
            names="zone_type",
            values="station_count",
            hole=0.50,
        )

        fig.update_traces(
            textinfo="percent+label",
        )

        show_chart(fig, "station_zone_distribution")

    with right:

        st.markdown("#### Capacité par type de zone")

        fig = px.bar(
            zone_stats,
            x="zone_type",
            y="total_capacity",
            color_discrete_sequence=[PRIMARY],
            text_auto=True,
            labels={
                "zone_type": "Zone",
                "total_capacity": "Capacité",
            },
        )

        show_chart(fig, "station_zone_capacity")

    st.divider()

    st.markdown("#### Top 10 des stations les plus actives")

    active = top_active_stations(filtered)

    fig = px.bar(
        active,
        x="total_movements",
        y="station_id",
        color="city",
        color_discrete_map=CITY_COLORS,
        orientation="h",
        hover_name="name",
        text_auto=True,
        labels={
            "total_movements": "Départs + arrivées",
            "station_id": "Station",
        },
    )

    fig.update_yaxes(
        categoryorder="array",
        categoryarray=(
            active["station_id"].tolist()[::-1]
        ),
    )

    show_chart(fig, "station_top_active")

    show_table(
        active[
            STATION_COLUMNS + ["total_movements"]
            ]
    )


# ============================================================
# TAB 3 - STATION BALANCE
# ============================================================

with tab_balance:

    st.subheader("Équilibre des stations")

    balance_counts = (
        filtered.groupby("balance_status")
        .size()
        .reset_index(name="station_count")
    )

    zone_stats = stations_by_zone(filtered)

    zone_stats["balance_type"] = "Équilibrée"

    zone_stats.loc[
        zone_stats["net_balance"] < 0,
        "balance_type",
    ] = "Déficitaire"

    zone_stats.loc[
        zone_stats["net_balance"] > 0,
        "balance_type",
    ] = "Excédentaire"

    left, right = st.columns(2)

    with left:

        st.markdown("#### Répartition des soldes")

        fig = px.pie(
            balance_counts,
            names="balance_status",
            values="station_count",
            color="balance_status",
            color_discrete_map=BALANCE_COLORS,
            hole=0.50,
        )

        fig.update_traces(
            textinfo="percent+label"
        )

        show_chart(fig, "station_balance_pie")

    with right:

        st.markdown("#### Solde net par type de zone")

        fig = px.bar(
            zone_stats,
            x="zone_type",
            y="net_balance",
            color="balance_type",
            color_discrete_map=BALANCE_COLORS,
            text_auto=True,
            labels={
                "zone_type": "Zone",
                "net_balance": "Arrivées - départs",
            },
        )

        fig.add_hline(
            y=0,
            line_dash="dash",
            line_color="#94A3B8",
        )

        fig.update_layout(showlegend=False)

        show_chart(fig, "station_zone_balance")

    st.divider()

    left, right = st.columns(2)

    with left:

        st.markdown("#### Top 10 stations déficitaires")

        deficit = top_deficit_stations(filtered)

        if deficit.empty:

            st.info("Aucune station déficitaire.")

        else:

            fig = px.bar(
                deficit,
                x="net_balance",
                y="station_id",
                orientation="h",
                color_discrete_sequence=["#DC2626"],
                hover_name="name",
                text_auto=True,
                labels={
                    "net_balance": "Solde net",
                    "station_id": "Station",
                },
            )

            fig.update_yaxes(
                categoryorder="array",
                categoryarray=(
                    deficit["station_id"].tolist()[::-1]
                ),
            )

            show_chart(fig, "station_top_deficit")

    with right:

        st.markdown("#### Top 10 stations excédentaires")

        surplus = top_surplus_stations(filtered)

        if surplus.empty:

            st.info("Aucune station excédentaire.")

        else:

            fig = px.bar(
                surplus,
                x="net_balance",
                y="station_id",
                orientation="h",
                color_discrete_sequence=[PRIMARY],
                hover_name="name",
                text_auto=True,
                labels={
                    "net_balance": "Solde net",
                    "station_id": "Station",
                },
            )

            fig.update_yaxes(
                categoryorder="array",
                categoryarray=(
                    surplus["station_id"].tolist()[::-1]
                ),
            )

            show_chart(fig, "station_top_surplus")

    st.divider()

    st.markdown("#### Stations déficitaires")

    show_table(
        deficit[STATION_COLUMNS]
    )

    st.markdown("#### Stations excédentaires")

    show_table(
        surplus[STATION_COLUMNS]
    )


# ============================================================
# TAB 4 - DETAILED DATA
# ============================================================

with tab_data:

    st.subheader("Fiche détaillée d'une station")

    station_names = dict(
        zip(
            filtered["station_id"],
            filtered["name"],
        )
    )

    selected_station = st.selectbox(
        "Sélectionner une station",
        options=sorted(station_names.keys()),
        format_func=lambda value: (
            f"{value} - {station_names[value]}"
        ),
        key="selected_station_details",
    )

    station = filtered.loc[
        filtered["station_id"] == selected_station
        ].iloc[0]

    st.markdown(f'### {station["name"]}')

    if station["net_balance"] < 0:

        st.error("Station déficitaire")

    elif station["net_balance"] > 0:

        st.success("Station excédentaire")

    else:

        st.info("Station équilibrée")

    show_metrics([
        (
            "Capacité",
            format_number(station["capacity"]),
        ),
        (
            "Départs",
            format_number(station["departures"]),
        ),
        (
            "Arrivées",
            format_number(station["arrivals"]),
        ),
        (
            "Solde net",
            format_number(station["net_balance"]),
        ),
    ])

    st.write(
        f'**Ville :** {station["city"]}'
    )

    st.write(
        f'**Quartier :** {station["district"]}'
    )

    st.write(
        f'**Type de zone :** {station["zone_type"]}'
    )

    st.write(
        f'**Latitude :** {station["latitude"]:.6f}'
    )

    st.write(
        f'**Longitude :** {station["longitude"]:.6f}'
    )

    st.write(
        "**Revenu des trajets au départ :** "
        f'{format_decimal(station["revenue_mad"])} MAD'
    )

    st.write(
        "**Solde cumulé rapporté à la capacité :** "
        f'{format_decimal(station["balance_capacity_pct"])} %'
    )

    st.caption(
        "Ce ratio peut dépasser 100 % : "
        "il mesure des flux cumulés historiques, "
        "pas un taux d'occupation instantané."
    )

    st.divider()

    st.markdown("#### Référentiel des stations filtrées")

    show_table(
        filtered[
            STATION_COLUMNS + [
                "latitude",
                "longitude",
                "revenue_mad",
            ]
            ]
    )

    csv_data = filtered.to_csv(
        index=False,
        sep=";",
        decimal=",",
    ).encode("utf-8-sig")

    st.download_button(
        label="Exporter les stations en CSV",
        data=csv_data,
        file_name="pedali_stations.csv",
        mime="text/csv",
        icon=":material/download:",
        type="primary",
    )
