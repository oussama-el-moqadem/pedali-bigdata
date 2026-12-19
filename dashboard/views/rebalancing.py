
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard.components.layout import render_page_header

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


# ==========================================================
# CONFIGURATION
# ==========================================================

PRIMARY_COLOR = "#16877C"
DEFICIT_COLOR = "#DC2626"
SURPLUS_COLOR = "#16A34A"
BALANCED_COLOR = "#94A3B8"

CITY_COLORS = {
    "Casablanca": "#16877C",
    "Rabat": "#4682B4",
    "Marrakech": "#F59E0B",
    "Tanger": "#8B5CF6",
}

PERIOD_LABELS = {
    "matin": "Matin",
    "journee": "Journée",
    "soir": "Soir",
}

PERIOD_ORDER = ["matin", "journee", "soir"]

ALL_CITIES = "Toutes les villes"
ALL_PERIODS = "Toutes les périodes"


@st.cache_data(ttl=60, show_spinner=False)
def get_rebalancing_data():
    return load_rebalancing_data()


def format_number(value):
    return f"{int(value):,}".replace(",", " ")


def format_decimal(value, decimals=2):
    return f"{value:,.{decimals}f}".replace(
        ",", " "
    ).replace(".", ",")


def format_period(value):
    return PERIOD_LABELS.get(value, value)


def show_metrics(items):

    columns = st.columns(len(items))

    for column, (label, value) in zip(columns, items):
        column.metric(
            label,
            value,
            border=True,
        )


def show_chart(fig, key):

    fig.update_layout(
        margin=dict(l=20, r=20, t=30, b=20),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        key=key,
        config={"displaylogo": False},
    )


def show_table(dataframe):

    st.dataframe(
        dataframe,
        use_container_width=True,
        hide_index=True,
    )


def prepare_coverage_table(dataframe):

    result = dataframe.copy()

    result["coverage_pct"] = result.apply(
        lambda row: (
            f'{row["coverage_pct"]:.2f} %'
            if row["estimated_demand"] > 0
            else "Non applicable"
        ),
        axis=1,
    )

    if "period" in result.columns:
        result["period"] = result["period"].map(
            format_period
        )

    return result.rename(
        columns={
            "city": "Ville",
            "period": "Période",
            "available_supply": "Offre estimée",
            "estimated_demand": "Demande estimée",
            "allocated_vehicles": "Véhicules alloués",
            "unused_supply": "Offre non utilisée",
            "remaining_deficit": "Déficit restant",
            "coverage_pct": "Couverture",
        }
    )


# ==========================================================
# TRANSFER MAP
# ==========================================================

def build_transfer_map(dataframe, show_basemap=True):

    fig = go.Figure()

    max_quantity = max(
        float(dataframe["vehicles_to_transfer"].max()),
        1,
    )

    middle_latitudes = []
    middle_longitudes = []
    route_details = []

    for row in dataframe.itertuples(index=False):

        width = max(
            2,
            9 * row.vehicles_to_transfer / max_quantity,
            )

        fig.add_trace(
            go.Scattermap(
                lat=[
                    row.source_latitude,
                    row.target_latitude,
                ],
                lon=[
                    row.source_longitude,
                    row.target_longitude,
                ],
                mode="lines",
                line=dict(
                    width=width,
                    color="#4682B4",
                ),
                hoverinfo="skip",
                showlegend=False,
            )
        )

        middle_latitudes.append(
            (
                    row.source_latitude
                    + row.target_latitude
            ) / 2
        )

        middle_longitudes.append(
            (
                    row.source_longitude
                    + row.target_longitude
            ) / 2
        )

        route_details.append(
            f"<b>{row.source_station} → "
            f"{row.target_station}</b><br>"
            f"Période : {format_period(row.period)}<br>"
            f"Véhicules : {row.vehicles_to_transfer}<br>"
            f"Distance : {row.distance_km:.2f} km<br>"
            f"Rotations : {row.estimated_truck_rotations}"
        )

    # Informations sur les transferts

    fig.add_trace(
        go.Scattermap(
            lat=middle_latitudes,
            lon=middle_longitudes,
            mode="markers",
            marker=dict(
                size=10,
                color="#4682B4",
                opacity=0.9,
            ),
            text=route_details,
            hovertemplate="%{text}<extra></extra>",
            name="Transfert recommandé",
        )
    )

    # Stations sources

    sources = (
        dataframe.groupby(
            [
                "source_station",
                "source_name",
                "source_latitude",
                "source_longitude",
            ],
            as_index=False,
        )["vehicles_to_transfer"]
        .sum()
    )

    fig.add_trace(
        go.Scattermap(
            lat=sources["source_latitude"],
            lon=sources["source_longitude"],
            mode="markers",
            marker=dict(
                size=16,
                color=SURPLUS_COLOR,
            ),
            customdata=sources[
                [
                    "source_station",
                    "source_name",
                    "vehicles_to_transfer",
                ]
            ].to_numpy(),
            hovertemplate=(
                "<b>%{customdata[1]}</b><br>"
                "Station : %{customdata[0]}<br>"
                "Véhicules à transférer : %{customdata[2]}"
                "<extra></extra>"
            ),
            name="Station source",
        )
    )

    # Stations destinataires

    targets = (
        dataframe.groupby(
            [
                "target_station",
                "target_name",
                "target_latitude",
                "target_longitude",
            ],
            as_index=False,
        )["vehicles_to_transfer"]
        .sum()
    )

    fig.add_trace(
        go.Scattermap(
            lat=targets["target_latitude"],
            lon=targets["target_longitude"],
            mode="markers",
            marker=dict(
                size=18,
                color=DEFICIT_COLOR,
            ),
            customdata=targets[
                [
                    "target_station",
                    "target_name",
                    "vehicles_to_transfer",
                ]
            ].to_numpy(),
            hovertemplate=(
                "<b>%{customdata[1]}</b><br>"
                "Station : %{customdata[0]}<br>"
                "Véhicules à recevoir : %{customdata[2]}"
                "<extra></extra>"
            ),
            name="Station destinataire",
        )
    )

    center_latitude = pd.concat([
        dataframe["source_latitude"],
        dataframe["target_latitude"],
    ]).mean()

    center_longitude = pd.concat([
        dataframe["source_longitude"],
        dataframe["target_longitude"],
    ]).mean()

    fig.update_layout(
        map=dict(
            style=(
                "open-street-map"
                if show_basemap
                else "white-bg"
            ),
            center=dict(
                lat=float(center_latitude),
                lon=float(center_longitude),
            ),
            zoom=11.5,
        ),
        height=620,
        legend=dict(
            orientation="h",
            y=-0.05,
        ),
        margin=dict(l=0, r=0, t=0, b=0),
    )

    return fig


# ==========================================================
# PAGE HEADER
# ==========================================================

render_page_header(
    "Rééquilibrage des véhicules",
    "Optimisation de la répartition des véhicules "
    "à partir des flux historiques de mobilité.",
)

st.warning(
    "Les recommandations reposent sur des estimations "
    "historiques. Elles ne représentent pas un inventaire "
    "de véhicules en temps réel."
)

if st.button(
        "Actualiser les données",
        icon=":material/refresh:",
        key="rebalancing_refresh",
):
    get_rebalancing_data.clear()

try:

    with st.spinner(
            "Chargement des résultats de rééquilibrage..."
    ):
        data = get_rebalancing_data()

except Exception as error:

    st.error(
        "Impossible de charger les données Gold "
        "du rééquilibrage."
    )

    st.exception(error)
    st.stop()


# ==========================================================
# FILTERS
# ==========================================================

st.subheader("Filtres opérationnels")

cities = sorted(
    data["balance"]["city"]
    .dropna()
    .unique()
    .tolist()
)

available_periods = (
    data["balance"]["period"]
    .dropna()
    .unique()
    .tolist()
)

periods = [
    period
    for period in PERIOD_ORDER
    if period in available_periods
]

col1, col2, col3 = st.columns(3)

with col1:

    selected_city = st.selectbox(
        "Ville",
        [ALL_CITIES] + cities,
        key="rebalancing_city",
        )

with col2:

    selected_period = st.selectbox(
        "Période",
        [ALL_PERIODS] + periods,
        format_func=format_period,
        key="rebalancing_period",
        )

with col3:

    st.caption("Source des données")
    st.success(
        "Gold GraphFrames",
        icon=":material/database:",
    )

city_filter = (
    None
    if selected_city == ALL_CITIES
    else selected_city
)

period_filter = (
    None
    if selected_period == ALL_PERIODS
    else selected_period
)

filtered = filter_rebalancing_data(
    data,
    city=city_filter,
    period=period_filter,
)

kpi = calculate_rebalancing_kpis(filtered)

balance_kpi = calculate_station_balance(
    filtered["balance"]
)

transfers = prepare_transfer_recommendations(
    filtered
)

st.divider()


# ==========================================================
# GLOBAL KPI
# ==========================================================

st.subheader("Indicateurs de rééquilibrage")

coverage_label = (
    f'{format_decimal(kpi["coverage_pct"])} %'
    if kpi["estimated_demand"] > 0
    else "N/A"
)

show_metrics([
    (
        "Offre estimée",
        format_number(kpi["estimated_supply"]),
    ),
    (
        "Demande estimée",
        format_number(kpi["estimated_demand"]),
    ),
    (
        "Véhicules alloués",
        format_number(kpi["allocated_vehicles"]),
    ),
    ("Couverture", coverage_label),
])

show_metrics([
    (
        "Déficit restant",
        format_number(kpi["remaining_deficit"]),
    ),
    (
        "Offre non utilisée",
        format_number(kpi["unused_supply"]),
    ),
    (
        "Recommandations",
        format_number(kpi["recommendations"]),
    ),
    (
        "Rotations estimées",
        format_number(kpi["estimated_truck_rotations"]),
    ),
])

if kpi["estimated_demand"] > 0:

    st.progress(
        min(kpi["coverage_pct"] / 100, 1),
        text=(
            f'{kpi["allocated_vehicles"]} véhicules alloués '
            f'sur {kpi["estimated_demand"]} demandés'
        ),
    )

else:

    st.info(
        "Aucun besoin de transfert identifié "
        "pour les filtres et les seuils sélectionnés."
    )

st.caption(
    "Les valeurs agrégées sur plusieurs périodes "
    "correspondent à des scénarios distincts."
)

st.divider()


# ==========================================================
# TABS
# ==========================================================

(
    coverage_tab,
    balance_tab,
    recommendations_tab,
    map_tab,
) = st.tabs([
    "Couverture",
    "Équilibre des stations",
    "Recommandations",
    "Carte des transferts",
])


# ==========================================================
# TAB 1 - COVERAGE
# ==========================================================

with coverage_tab:

    st.subheader("Couverture de la demande par ville")

    city_coverage = aggregate_coverage(
        filtered["coverage"],
        group_by="city",
    )

    fig = px.bar(
        city_coverage,
        x="city",
        y=[
            "allocated_vehicles",
            "remaining_deficit",
        ],
        barmode="stack",
        color_discrete_sequence=[
            PRIMARY_COLOR,
            DEFICIT_COLOR,
        ],
        labels={
            "city": "Ville",
            "value": "Véhicules",
            "variable": "Situation",
        },
        height=420,
    )

    fig.for_each_trace(
        lambda trace: trace.update(
            name={
                "allocated_vehicles": "Véhicules alloués",
                "remaining_deficit": "Déficit restant",
            }.get(trace.name, trace.name)
        )
    )

    show_chart(fig, "rebalancing_city_coverage")

    show_table(
        prepare_coverage_table(city_coverage)
    )

    st.divider()

    st.subheader("Couverture par période")

    period_coverage = aggregate_coverage(
        filtered["coverage"],
        group_by="period",
    )

    period_coverage["period_label"] = (
        period_coverage["period"].map(format_period)
    )

    fig = px.bar(
        period_coverage,
        x="period_label",
        y=[
            "estimated_demand",
            "allocated_vehicles",
        ],
        barmode="group",
        color_discrete_sequence=[
            "#4682B4",
            PRIMARY_COLOR,
        ],
        category_orders={
            "period_label": [
                "Matin",
                "Journée",
                "Soir",
            ]
        },
        labels={
            "period_label": "Période",
            "value": "Véhicules",
            "variable": "Indicateur",
        },
        height=420,
    )

    fig.for_each_trace(
        lambda trace: trace.update(
            name={
                "estimated_demand": "Demande estimée",
                "allocated_vehicles": "Véhicules alloués",
            }.get(trace.name, trace.name)
        )
    )

    show_chart(fig, "rebalancing_period_coverage")

    show_table(
        prepare_coverage_table(
            period_coverage.drop(
                columns=["period_label"]
            )
        )
    )

    with st.expander(
            "Détail de la couverture par ville et période"
    ):
        show_table(
            prepare_coverage_table(
                filtered["coverage"]
            )
        )


# ==========================================================
# TAB 2 - STATION BALANCE
# ==========================================================

with balance_tab:

    st.subheader("Analyse de l'équilibre des stations")

    show_metrics([
        (
            "Observations station-période",
            format_number(
                balance_kpi["station_period_records"]
            ),
        ),
        (
            "Observations déficitaires",
            format_number(
                balance_kpi["deficit_records"]
            ),
        ),
        (
            "Observations excédentaires",
            format_number(
                balance_kpi["surplus_records"]
            ),
        ),
        (
            "Observations équilibrées",
            format_number(
                balance_kpi["balanced_records"]
            ),
        ),
    ])

    st.caption(
        "Une station peut être déficitaire le matin "
        "et excédentaire le soir. Ces indicateurs comptent "
        "donc les couples station-période et non les "
        "stations distinctes."
    )

    distribution = pd.DataFrame({
        "status": [
            "Déficitaire",
            "Excédentaire",
            "Équilibrée",
        ],
        "count": [
            balance_kpi["deficit_records"],
            balance_kpi["surplus_records"],
            balance_kpi["balanced_records"],
        ],
    })

    fig = px.pie(
        distribution,
        names="status",
        values="count",
        hole=0.45,
        color="status",
        color_discrete_map={
            "Déficitaire": DEFICIT_COLOR,
            "Excédentaire": SURPLUS_COLOR,
            "Équilibrée": BALANCED_COLOR,
        },
        height=370,
    )

    show_chart(fig, "station_period_balance")

    st.divider()

    st.subheader("Stations candidates au rééquilibrage")

    limit = st.slider(
        "Nombre de stations-périodes à afficher",
        min_value=5,
        max_value=20,
        value=10,
        step=5,
        key="rebalancing_candidate_limit",
    )

    deficit = top_deficit_candidates(
        filtered["candidates"],
        limit=limit,
    ).copy()

    surplus = top_surplus_candidates(
        filtered["candidates"],
        limit=limit,
    ).copy()

    left, right = st.columns(2)

    with left:

        st.subheader("Candidats déficitaires")

        if deficit.empty:

            st.info(
                "Aucun candidat déficitaire identifié."
            )

        else:

            deficit["label"] = (
                    deficit["id"]
                    + " — "
                    + deficit["period"].map(format_period)
            )

            fig = px.bar(
                deficit.sort_values("avg_daily_balance"),
                x="avg_daily_balance",
                y="label",
                orientation="h",
                hover_name="name",
                color_discrete_sequence=[DEFICIT_COLOR],
                labels={
                    "avg_daily_balance": "Solde quotidien moyen",
                    "label": "Station et période",
                },
                height=450,
            )

            show_chart(fig, "rebalancing_deficit")

            show_table(
                deficit[
                    [
                        "id",
                        "city",
                        "period",
                        "avg_daily_balance",
                        "transfer_quantity",
                    ]
                ]
            )

    with right:

        st.subheader("Candidats excédentaires")

        if surplus.empty:

            st.info(
                "Aucun candidat excédentaire identifié."
            )

        else:

            surplus["label"] = (
                    surplus["id"]
                    + " — "
                    + surplus["period"].map(format_period)
            )

            fig = px.bar(
                surplus.sort_values("avg_daily_balance"),
                x="avg_daily_balance",
                y="label",
                orientation="h",
                hover_name="name",
                color_discrete_sequence=[SURPLUS_COLOR],
                labels={
                    "avg_daily_balance": "Solde quotidien moyen",
                    "label": "Station et période",
                },
                height=450,
            )

            show_chart(fig, "rebalancing_surplus")

            show_table(
                surplus[
                    [
                        "id",
                        "city",
                        "period",
                        "avg_daily_balance",
                        "transfer_quantity",
                    ]
                ]
            )

    st.divider()

    with st.expander(
            "Scénario métier — Hay Hassani"
    ):

        hay_hassani = filtered["candidates"][
            filtered["candidates"]["id"] == "S-CAS-002"
            ]

        if hay_hassani.empty:

            st.info(
                "Sélectionnez Casablanca pour consulter "
                "ce scénario."
            )

        else:

            st.warning(
                "La station S-CAS-002 présente un déficit "
                "historique important. Les quantités de transfert "
                "sont limitées par les règles de capacité retenues."
            )

            show_table(
                hay_hassani[
                    [
                        "id",
                        "name",
                        "period",
                        "capacity",
                        "avg_daily_balance",
                        "transfer_quantity",
                    ]
                ]
            )


# ==========================================================
# TAB 3 - RECOMMENDATIONS
# ==========================================================

with recommendations_tab:

    st.subheader("Plan de transfert recommandé")

    if transfers.empty:

        st.info(
            "Aucun transfert recommandé "
            "pour les filtres sélectionnés."
        )

    else:

        show_metrics([
            (
                "Stations sources distinctes",
                format_number(kpi["source_stations"]),
            ),
            (
                "Stations cibles distinctes",
                format_number(kpi["target_stations"]),
            ),
            (
                "Distance moyenne (km)",
                format_decimal(
                    kpi["average_transfer_distance_km"]
                ),
            ),
        ])

        transfer_chart = transfers.copy()

        transfer_chart["route"] = (
                transfer_chart["source_station"]
                + " → "
                + transfer_chart["target_station"]
        )

        fig = px.bar(
            transfer_chart.sort_values(
                "vehicles_to_transfer"
            ),
            x="vehicles_to_transfer",
            y="route",
            color="city",
            orientation="h",
            barmode="group",
            hover_data=[
                "period",
                "distance_km",
                "estimated_truck_rotations",
            ],
            color_discrete_map=CITY_COLORS,
            labels={
                "vehicles_to_transfer": "Véhicules à transférer",
                "route": "Transfert recommandé",
                "city": "Ville",
            },
            height=480,
        )

        show_chart(fig, "rebalancing_transfer_ranking")

        transfer_table = transfers[
            [
                "city",
                "period",
                "source_station",
                "source_name",
                "target_station",
                "target_name",
                "vehicles_to_transfer",
                "distance_km",
                "estimated_truck_rotations",
            ]
        ].copy()

        transfer_table["period"] = (
            transfer_table["period"].map(format_period)
        )

        show_table(
            transfer_table.rename(
                columns={
                    "city": "Ville",
                    "period": "Période",
                    "source_station": "ID source",
                    "source_name": "Station source",
                    "target_station": "ID destination",
                    "target_name": "Station destination",
                    "vehicles_to_transfer": "Véhicules",
                    "distance_km": "Distance (km)",
                    "estimated_truck_rotations": "Rotations estimées",
                }
            )
        )

        st.caption(
            "La capacité de camion retenue dans le scénario "
            "historique est de 20 véhicules. "
            "Les rotations ne correspondent pas à un nombre "
            "de camions distincts."
        )

        st.download_button(
            "Exporter les recommandations — CSV",
            data=export_recommendations_csv(transfers),
            file_name="pedali_rebalancing_recommendations.csv",
            mime="text/csv",
            icon=":material/download:",
        )


# ==========================================================
# TAB 4 - TRANSFER MAP
# ==========================================================

with map_tab:

    st.subheader("Carte interactive des transferts")

    if transfers.empty:

        st.info(
            "Aucun transfert à représenter "
            "pour les filtres sélectionnés."
        )

    else:

        map_cities = sorted(
            transfers["city"].unique().tolist()
        )

        map_col1, map_col2 = st.columns(2)

        with map_col1:

            map_city = st.selectbox(
                "Ville de la carte",
                map_cities,
                key="rebalancing_map_city",
            )

        city_transfers = transfers[
            transfers["city"] == map_city
            ]

        available_map_periods = (
            city_transfers["period"]
            .unique()
            .tolist()
        )

        map_periods = [
            period
            for period in PERIOD_ORDER
            if period in available_map_periods
        ]

        with map_col2:

            map_period = st.selectbox(
                "Période de la carte",
                map_periods,
                format_func=format_period,
                key="rebalancing_map_period",
            )

        map_data = city_transfers[
            city_transfers["period"] == map_period
            ].copy()

        show_metrics([
            (
                "Transferts affichés",
                format_number(len(map_data)),
            ),
            (
                "Véhicules concernés",
                format_number(
                    map_data["vehicles_to_transfer"].sum()
                ),
            ),
            (
                "Rotations estimées",
                format_number(
                    map_data[
                        "estimated_truck_rotations"
                    ].sum()
                ),
            ),
        ])

        show_basemap = st.checkbox(
            "Afficher le fond cartographique",
            value=True,
            key="rebalancing_basemap",
        )

        figure = build_transfer_map(
            map_data,
            show_basemap=show_basemap,
        )

        show_chart(
            figure,
            "rebalancing_transfer_map",
        )

        st.caption(
            "Vert : station source. "
            "Rouge : station destinataire. "
            "Bleu : liaison de transfert recommandée."
        )

        st.caption(
            "Les liaisons relient les coordonnées des stations "
            "et ne représentent pas des itinéraires routiers."
        )

        show_table(
            map_data[
                [
                    "source_station",
                    "target_station",
                    "vehicles_to_transfer",
                    "distance_km",
                    "estimated_truck_rotations",
                ]
            ]
        )
