
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard.components.layout import render_page_header

from dashboard.services.graph_service import (
    load_graph_data,
    filter_graph_data,
    calculate_graph_kpis,
    prepare_network,
    top_stations_by_metric,
    top_corridors,
    top_reciprocal_pairs,
    top_directed_triangles,
    component_statistics,
    filter_shortest_paths,
    calculate_shortest_path_kpis,
    landmark_accessibility,
    calculate_comparison_kpis,
)


# ==========================================================
# CONFIGURATION
# ==========================================================

PRIMARY_COLOR = "#16877C"

CITY_COLORS = {
    "Casablanca": "#16877C",
    "Rabat": "#4682B4",
    "Marrakech": "#F59E0B",
    "Tanger": "#8B5CF6",
}

ALL_CITIES = "Toutes les villes"


@st.cache_data(ttl=60, show_spinner=False)
def get_graph_data():
    return load_graph_data()


def format_number(value):
    return f"{int(value):,}".replace(",", " ")


def format_decimal(value, decimals=2):
    return f"{value:,.{decimals}f}".replace(
        ",", " "
    ).replace(".", ",")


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


def show_table(df):
    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
    )


def show_metrics(items):
    columns = st.columns(len(items))

    for column, (label, value) in zip(columns, items):
        column.metric(
            label,
            value,
            border=True,
        )


# ==========================================================
# NETWORK VISUALIZATION
# ==========================================================

def build_network_figure(nodes, edges, max_pagerank):

    fig = go.Figure()

    max_trips = (
        max(float(edges["trip_count"].max()), 1)
        if not edges.empty else 1
    )

    annotations = []
    hover_x = []
    hover_y = []
    hover_text = []

    for edge in edges.itertuples(index=False):

        x1 = float(edge.src_longitude)
        y1 = float(edge.src_latitude)

        x2 = float(edge.dst_longitude)
        y2 = float(edge.dst_latitude)

        weight = float(edge.trip_count)

        line_width = max(
            0.6,
            7 * weight / max_trips,
            )

        fig.add_trace(
            go.Scatter(
                x=[x1, x2],
                y=[y1, y2],
                mode="lines",
                line=dict(
                    width=line_width,
                    color="rgba(70,130,180,0.45)",
                ),
                hoverinfo="skip",
                showlegend=False,
            )
        )

        # Direction de l'arête
        annotations.append(
            dict(
                x=x1 + 0.75 * (x2 - x1),
                y=y1 + 0.75 * (y2 - y1),
                ax=x1 + 0.55 * (x2 - x1),
                ay=y1 + 0.55 * (y2 - y1),
                xref="x",
                yref="y",
                axref="x",
                ayref="y",
                text="",
                showarrow=True,
                arrowhead=2,
                arrowsize=1,
                arrowwidth=min(line_width, 3),
                arrowcolor="rgba(70,130,180,0.85)",
            )
        )

        hover_x.append((x1 + x2) / 2)
        hover_y.append((y1 + y2) / 2)

        hover_text.append(
            f"{edge.src} → {edge.dst}"
            f"<br>Trajets : {int(weight)}"
        )

    # Informations interactives sur les arêtes
    if hover_x:
        fig.add_trace(
            go.Scatter(
                x=hover_x,
                y=hover_y,
                mode="markers",
                marker=dict(
                    size=12,
                    opacity=0.01,
                ),
                text=hover_text,
                hovertemplate="%{text}<extra></extra>",
                showlegend=False,
            )
        )

    # Stations
    if not nodes.empty:

        pagerank = pd.to_numeric(
            nodes["pagerank"],
            errors="coerce",
        ).fillna(0)

        custom_data = nodes[
            [
                "id",
                "name",
                "pagerank",
                "arrivals",
                "departures",
                "net_balance",
            ]
        ].to_numpy()

        fig.add_trace(
            go.Scatter(
                x=nodes["longitude"],
                y=nodes["latitude"],
                mode="markers",
                name="Stations",
                customdata=custom_data,
                marker=dict(
                    size=pagerank,
                    sizemode="area",
                    sizeref=2 * max(max_pagerank, 0.01) / 34**2,
                    color=[
                        CITY_COLORS.get(city, PRIMARY_COLOR)
                        for city in nodes["city"]
                    ],
                    opacity=0.9,
                    line=dict(
                        width=1,
                        color="white",
                    ),
                ),
                hovertemplate=(
                    "<b>%{customdata[1]}</b><br>"
                    "Station : %{customdata[0]}<br>"
                    "PageRank : %{customdata[2]:.4f}<br>"
                    "Arrivées : %{customdata[3]}<br>"
                    "Départs : %{customdata[4]}<br>"
                    "Solde : %{customdata[5]}"
                    "<extra></extra>"
                ),
            )
        )

    fig.update_layout(
        annotations=annotations,
        height=650,
        dragmode="pan",
        hovermode="closest",
        showlegend=False,
        xaxis_title="Longitude",
        yaxis_title="Latitude",
        yaxis=dict(
            scaleanchor="x",
            scaleratio=1,
        ),
    )

    return fig


# ==========================================================
# PAGE HEADER AND DATA LOADING
# ==========================================================

render_page_header(
    "Graph Analytics",
    "Analyse du réseau de mobilité avec GraphFrames et GraphX.",
)

st.caption(
    "Les résultats proviennent des datasets Gold "
    "calculés par Spark et stockés dans MinIO."
)

if st.button(
        "Actualiser les données",
        icon=":material/refresh:",
        key="graph_refresh",
):
    get_graph_data.clear()

try:
    with st.spinner("Chargement des données du graphe..."):
        data = get_graph_data()

except Exception as error:
    st.error("Impossible de charger les données Graph Analytics.")
    st.exception(error)
    st.stop()


# ==========================================================
# FILTERS
# ==========================================================

st.subheader("Filtres")

cities = sorted(
    data["vertices"]["city"].dropna().unique().tolist()
)

filter_col, source_col = st.columns(2)

with filter_col:
    selected_city = st.selectbox(
        "Sélectionner une ville",
        [ALL_CITIES] + cities,
        key="graph_city",
        )

with source_col:
    st.caption("Sources analytiques")
    st.success(
        "Gold GraphFrames et GraphX",
        icon=":material/database:",
    )

city_filter = (
    None if selected_city == ALL_CITIES else selected_city
)

filtered = filter_graph_data(data, city_filter)

kpi = calculate_graph_kpis(filtered)

st.divider()


# ==========================================================
# GLOBAL GRAPH KPI
# ==========================================================

st.subheader("Indicateurs du réseau")

show_metrics([
    ("Stations", format_number(kpi["vertices"])),
    ("Arêtes orientées", format_number(kpi["edges"])),
    ("Trajets hors boucles", format_number(kpi["weighted_trips"])),
    ("Trajets en boucle", format_number(kpi["self_loop_trips"])),
])

show_metrics([
    ("Motifs réciproques", format_number(kpi["reciprocal_pairs"])),
    ("Triangles orientés", format_number(kpi["directed_triangles"])),
    ("Corridors fréquents", format_number(kpi["frequent_corridors"])),
    ("Composantes connexes", format_number(kpi["connected_components"])),
])

st.caption(
    "Les trajets en boucle sont conservés séparément "
    "et exclus du graphe orienté analysé."
)

st.divider()


# ==========================================================
# ANALYTICS TABS
# ==========================================================

(
    network_tab,
    degrees_tab,
    pagerank_tab,
    motifs_tab,
    components_tab,
    paths_tab,
    comparison_tab,
) = st.tabs([
    "Réseau",
    "Degrés",
    "PageRank",
    "Motifs et corridors",
    "Composantes connexes",
    "Plus courts chemins",
    "GraphFrames vs GraphX",
])


# ==========================================================
# TAB 1 - NETWORK
# ==========================================================

with network_tab:

    st.subheader("Réseau de mobilité interactif")

    st.caption(
        "La surface des nœuds représente le PageRank. "
        "L'épaisseur des arêtes représente le nombre de trajets. "
        "Les flèches indiquent le sens du déplacement."
    )

    col1, col2 = st.columns(2)

    with col1:
        network_city = st.selectbox(
            "Ville du réseau",
            cities if city_filter is None else [city_filter],
            key="network_city",
        )

    with col2:

        periods = sorted(
            data["gf_period_edges"]["period"]
            .dropna()
            .unique()
            .tolist()
        )

        period_choice = st.selectbox(
            "Période",
            ["Toutes les périodes"] + periods,
            key="network_period",
            )

    col3, col4 = st.columns(2)

    with col3:
        max_edges = st.slider(
            "Nombre maximal d'arêtes",
            min_value=10,
            max_value=150,
            value=50,
            step=10,
        )

    with col4:
        min_trips = st.slider(
            "Nombre minimal de trajets par arête",
            min_value=1,
            max_value=20,
            value=2,
        )

    period_filter = (
        None
        if period_choice == "Toutes les périodes"
        else period_choice
    )

    nodes, network_edges = prepare_network(
        data,
        city=network_city,
        max_edges=max_edges,
        min_trips=min_trips,
        period=period_filter,
    )

    show_metrics([
        ("Stations affichées", format_number(len(nodes))),
        ("Arêtes affichées", format_number(len(network_edges))),
        (
            "Trajets représentés",
            format_number(network_edges["trip_count"].sum()),
        ),
    ])

    if network_edges.empty:
        st.info(
            "Aucune arête ne correspond aux filtres actuels. "
            "Réduisez le seuil minimal de trajets."
        )

    max_pagerank = float(
        data["gf_station_metrics"]["pagerank"].max()
    )

    fig = build_network_figure(
        nodes,
        network_edges,
        max_pagerank,
    )

    show_chart(fig, "mobility_network")

    st.caption(
        "Visualisation filtrée des flux historiques : "
        "les arêtes affichées ne représentent pas "
        "nécessairement l'intégralité du réseau."
    )

    with st.expander("Consulter les arêtes affichées"):
        show_table(
            network_edges[
                [
                    "src",
                    "dst",
                    "src_name",
                    "dst_name",
                    "trip_count",
                ]
            ]
        )


# ==========================================================
# TAB 2 - DEGREES
# ==========================================================

with degrees_tab:

    st.subheader("Analyse des degrés")

    station_metrics = filtered["gf_station_metrics"]

    show_metrics([
        (
            "Degré entrant cumulé",
            format_number(station_metrics["inDegree"].sum()),
        ),
        (
            "Degré sortant cumulé",
            format_number(station_metrics["outDegree"].sum()),
        ),
        (
            "Arrivées cumulées",
            format_number(station_metrics["arrivals"].sum()),
        ),
        (
            "Départs cumulés",
            format_number(station_metrics["departures"].sum()),
        ),
    ])

    metrics = {
        "inDegree": "Degré entrant",
        "outDegree": "Degré sortant",
        "degree": "Degré total",
        "arrivals": "Arrivées",
        "departures": "Départs",
        "weighted_degree": "Degré pondéré",
    }

    selected_metric = st.selectbox(
        "Indicateur de classement",
        list(metrics),
        format_func=lambda value: metrics[value],
        key="degree_metric",
    )

    top_n = st.slider(
        "Nombre de stations",
        5,
        30,
        10,
        5,
        key="degrees_top",
    )

    ranked = top_stations_by_metric(
        station_metrics,
        metric=selected_metric,
        limit=top_n,
    )

    fig = px.bar(
        ranked.sort_values(selected_metric),
        x=selected_metric,
        y="id",
        color="city",
        orientation="h",
        hover_name="name",
        color_discrete_map=CITY_COLORS,
        labels={
            selected_metric: metrics[selected_metric],
            "id": "Station",
            "city": "Ville",
        },
        height=500,
    )

    show_chart(fig, "degree_ranking")

    show_table(
        ranked[
            [
                "id",
                "name",
                "city",
                "inDegree",
                "outDegree",
                "degree",
                "arrivals",
                "departures",
                "weighted_degree",
                "net_balance",
            ]
        ]
    )

    st.info(
        "Les degrés classiques mesurent le nombre de connexions. "
        "Les degrés pondérés mesurent les volumes de déplacements."
    )


# ==========================================================
# TAB 3 - PAGERANK
# ==========================================================

with pagerank_tab:

    st.subheader("Importance des stations — PageRank")

    engine = st.radio(
        "Moteur de calcul",
        ["GraphFrames", "GraphX"],
        horizontal=True,
        key="pagerank_engine",
    )

    pagerank_data = (
        filtered["gf_station_metrics"]
        if engine == "GraphFrames"
        else filtered["gx_pagerank"]
    )

    pagerank_top = st.slider(
        "Nombre de stations à afficher",
        5,
        30,
        15,
        5,
        key="pagerank_top",
    )

    ranked_pagerank = top_stations_by_metric(
        pagerank_data,
        metric="pagerank",
        limit=pagerank_top,
    )

    show_metrics([
        ("Stations classées", format_number(len(pagerank_data))),
        (
            "PageRank maximal",
            format_decimal(pagerank_data["pagerank"].max(), 4),
        ),
        (
            "PageRank moyen",
            format_decimal(pagerank_data["pagerank"].mean(), 4),
        ),
    ])

    fig = px.bar(
        ranked_pagerank.sort_values("pagerank"),
        x="pagerank",
        y="id",
        color="city",
        orientation="h",
        hover_name="name",
        color_discrete_map=CITY_COLORS,
        labels={
            "pagerank": "Score PageRank",
            "id": "Station",
            "city": "Ville",
        },
        height=550,
    )

    show_chart(fig, "pagerank_ranking")

    show_table(
        ranked_pagerank[
            ["id", "name", "city", "pagerank"]
        ]
    )

    st.info(
        "Un PageRank élevé traduit une position importante "
        "dans la structure du réseau orienté. "
        "Il ne représente pas directement le volume de trajets."
    )


# ==========================================================
# TAB 4 - MOTIFS AND CORRIDORS
# ==========================================================

with motifs_tab:

    st.subheader("Corridors fréquents")

    corridors = top_corridors(
        filtered["gf_corridors"],
        limit=10,
    ).copy()

    if corridors.empty:
        st.info(
            "Aucun corridor ne dépasse le seuil "
            "global de 20 trajets dans cette ville."
        )

    else:

        corridors["corridor"] = (
                corridors["src"] + " → " + corridors["dst"]
        )

        fig = px.bar(
            corridors.sort_values("trip_count"),
            x="trip_count",
            y="corridor",
            color="city",
            orientation="h",
            color_discrete_map=CITY_COLORS,
            labels={
                "trip_count": "Nombre de trajets",
                "corridor": "Corridor",
                "city": "Ville",
            },
        )

        show_chart(fig, "graph_corridors")

        show_table(corridors)

    with st.expander("Principaux corridors par ville"):
        show_table(filtered["gf_top_city_corridors"])

    st.divider()

    st.subheader("Motifs réciproques")

    reciprocal = top_reciprocal_pairs(
        filtered["gf_reciprocal_pairs"],
        limit=10,
    ).copy()

    reciprocal["pair"] = (
            reciprocal["station_a"]
            + " ↔ "
            + reciprocal["station_b"]
    )

    fig = px.bar(
        reciprocal.sort_values("total_trips"),
        x=["a_to_b", "b_to_a"],
        y="pair",
        orientation="h",
        barmode="group",
        color_discrete_sequence=[
            PRIMARY_COLOR,
            "#4682B4",
        ],
        labels={
            "value": "Nombre de trajets",
            "pair": "Paire de stations",
            "variable": "Direction",
        },
        height=450,
    )

    fig.for_each_trace(
        lambda trace: trace.update(
            name={
                "a_to_b": "A vers B",
                "b_to_a": "B vers A",
            }.get(trace.name, trace.name)
        )
    )

    show_chart(fig, "reciprocal_motifs")

    show_table(reciprocal)

    with st.expander("Réciprocité par ville"):
        show_table(filtered["gf_city_reciprocity"])

    st.divider()

    st.subheader("Triangles orientés")

    triangles = top_directed_triangles(
        filtered["gf_directed_triangles"],
        limit=10,
    ).copy()

    triangles["cycle"] = (
            triangles["station_a"]
            + " → "
            + triangles["station_b"]
            + " → "
            + triangles["station_c"]
            + " → A"
    )

    fig = px.bar(
        triangles.sort_values("total_trips"),
        x="total_trips",
        y="cycle",
        color="cycle_strength",
        orientation="h",
        color_continuous_scale="Teal",
        labels={
            "total_trips": "Nombre de trajets",
            "cycle": "Cycle orienté",
            "cycle_strength": "Force du cycle",
        },
        height=500,
    )

    show_chart(fig, "directed_triangles")

    show_table(triangles)

    with st.expander("Statistiques triangulaires par ville"):
        show_table(filtered["gf_city_triangles"])

    st.caption(
        "La force du cycle correspond au minimum "
        "des volumes des trois arêtes orientées."
    )


# ==========================================================
# TAB 5 - CONNECTED COMPONENTS
# ==========================================================

with components_tab:

    st.subheader("Composantes connexes — GraphX")

    components = component_statistics(
        filtered["gx_connected_components"]
    )

    show_metrics([
        (
            "Composantes",
            format_number(len(components)),
        ),
        (
            "Stations",
            format_number(components["station_count"].sum()),
        ),
        (
            "Capacité totale",
            format_number(components["total_capacity"].sum()),
        ),
    ])

    fig = px.bar(
        components,
        x="city",
        y="station_count",
        color="city",
        text="station_count",
        color_discrete_map=CITY_COLORS,
        labels={
            "city": "Ville",
            "station_count": "Nombre de stations",
        },
        height=400,
    )

    show_chart(fig, "connected_components")

    show_table(components)

    st.info(
        "Les composantes connexes faibles regroupent les stations "
        "reliées en ignorant le sens des arêtes. "
        "Elles ne garantissent pas l'accessibilité dans les deux sens."
    )


# ==========================================================
# TAB 6 - SHORTEST PATHS
# ==========================================================

with paths_tab:

    st.subheader("Plus courts chemins — GraphX")

    st.caption(
        "Distances orientées vers les points de référence, "
        "exprimées en nombre d'arêtes (sauts)."
    )

    path_data = filtered["gx_shortest_paths"]

    landmarks = sorted(
        path_data["landmark_station"]
        .dropna()
        .unique()
        .tolist()
    )

    col1, col2 = st.columns(2)

    with col1:

        landmark = st.selectbox(
            "Station de référence",
            ["Toutes les références"] + landmarks,
            key="path_landmark",
            )

    with col2:

        same_city_only = st.checkbox(
            "Limiter aux déplacements intra-ville",
            value=False,
            key="path_same_city",
        )

    selected_paths = filter_shortest_paths(
        path_data,
        landmark=(
            None if landmark == "Toutes les références"
            else landmark
        ),
        same_city_only=same_city_only,
        reachable_only=False,
    )

    path_kpi = calculate_shortest_path_kpis(selected_paths)

    show_metrics([
        (
            "Couples évalués",
            format_number(path_kpi["evaluated_pairs"]),
        ),
        (
            "Couples accessibles",
            format_number(path_kpi["reachable_pairs"]),
        ),
        (
            "Couples inaccessibles",
            format_number(path_kpi["unreachable_pairs"]),
        ),
    ])

    show_metrics([
        (
            "Accessibilité intra-ville",
            f'{format_decimal(path_kpi["same_city_accessibility_pct"])} %',
        ),
        (
            "Distance moyenne (sauts)",
            format_decimal(path_kpi["average_distance_hops"]),
        ),
        (
            "Couples inter-villes accessibles",
            format_number(path_kpi["reachable_cross_city"]),
        ),
    ])

    accessibility = landmark_accessibility(
        selected_paths
    )

    if not accessibility.empty:

        fig = px.bar(
            accessibility,
            x="accessibility_pct",
            y="landmark_name",
            color="landmark_city",
            orientation="h",
            color_discrete_map=CITY_COLORS,
            labels={
                "accessibility_pct": "Accessibilité intra-ville (%)",
                "landmark_name": "Point de référence",
                "landmark_city": "Ville",
            },
            height=420,
        )

        fig.update_xaxes(range=[0, 105])

        show_chart(fig, "landmark_accessibility")

        show_table(accessibility)

    reachable_paths = selected_paths[
        selected_paths["reachable"] == True
        ]

    if not reachable_paths.empty:

        st.subheader("Distribution des distances")

        distance_distribution = (
            reachable_paths.groupby("distance_hops")
            .size()
            .reset_index(name="pairs")
        )

        fig = px.bar(
            distance_distribution,
            x="distance_hops",
            y="pairs",
            color_discrete_sequence=[PRIMARY_COLOR],
            labels={
                "distance_hops": "Nombre de sauts",
                "pairs": "Couples accessibles",
            },
        )

        show_chart(fig, "shortest_path_distribution")

    with st.expander("Consulter les résultats détaillés"):

        reachable_only = st.checkbox(
            "Afficher uniquement les chemins accessibles",
            value=True,
            key="reachable_paths_only",
        )

        table_paths = (
            reachable_paths
            if reachable_only
            else selected_paths
        )

        show_table(
            table_paths[
                [
                    "origin_station",
                    "origin_name",
                    "origin_city",
                    "landmark_station",
                    "landmark_city",
                    "distance_hops",
                    "reachable",
                ]
            ]
        )


# ==========================================================
# TAB 7 - GRAPHFRAMES VS GRAPHX
# ==========================================================

with comparison_tab:

    st.subheader("Validation croisée des résultats")

    comparison = filtered["gx_comparison"]

    comparison_kpi = calculate_comparison_kpis(
        comparison
    )

    show_metrics([
        (
            "Stations comparées",
            format_number(comparison_kpi["compared_stations"]),
        ),
        (
            "Contrôles de métriques",
            format_number(comparison_kpi["total_metric_checks"]),
        ),
        (
            "Divergences",
            format_number(comparison_kpi["metric_mismatches"]),
        ),
        (
            "Concordance",
            f'{format_decimal(comparison_kpi["station_match_pct"])} %',
        ),
    ])

    st.caption(
        "Écart maximal PageRank : "
        f'{comparison_kpi["max_pagerank_difference"]:.3e}'
    )

    if comparison_kpi["metric_mismatches"] == 0:
        st.success(
            "Les résultats GraphFrames et GraphX "
            "sont concordants pour les métriques vérifiées."
        )
    else:
        st.warning(
            "Des divergences ont été détectées."
        )

    st.subheader("Comparaison du PageRank")

    fig = px.scatter(
        comparison,
        x="pagerank_gf",
        y="pagerank_gx",
        color="city",
        hover_name="id",
        color_discrete_map=CITY_COLORS,
        labels={
            "pagerank_gf": "PageRank GraphFrames",
            "pagerank_gx": "PageRank GraphX",
            "city": "Ville",
        },
        height=500,
    )

    if not comparison.empty:

        lower = min(
            comparison["pagerank_gf"].min(),
            comparison["pagerank_gx"].min(),
        )

        upper = max(
            comparison["pagerank_gf"].max(),
            comparison["pagerank_gx"].max(),
        )

        fig.add_shape(
            type="line",
            x0=lower,
            y0=lower,
            x1=upper,
            y1=upper,
            line=dict(
                color="gray",
                dash="dash",
            ),
        )

    show_chart(fig, "pagerank_engine_comparison")

    with st.expander("Détails de la validation"):
        show_table(
            comparison[
                [
                    "id",
                    "city",
                    "pagerank_gf",
                    "pagerank_gx",
                    "pagerank_difference",
                    "mismatch_count",
                    "comparison_status",
                ]
            ]
        )

    st.divider()

    st.subheader("Comparaison des performances")

    st.caption(
        "Benchmark global réalisé sur le même graphe. "
        "Les résultats ne dépendent pas du filtre de ville."
    )

    benchmark = data["gx_benchmark"].copy()

    melted = benchmark.melt(
        id_vars=["algorithm"],
        value_vars=[
            "graphframes_median_s",
            "graphx_median_s",
        ],
        var_name="engine",
        value_name="execution_time_s",
    )

    melted["engine"] = melted["engine"].map({
        "graphframes_median_s": "GraphFrames",
        "graphx_median_s": "GraphX",
    })

    fig = px.bar(
        melted,
        x="algorithm",
        y="execution_time_s",
        color="engine",
        barmode="group",
        color_discrete_map={
            "GraphFrames": "#4682B4",
            "GraphX": PRIMARY_COLOR,
        },
        labels={
            "algorithm": "Algorithme",
            "execution_time_s": "Temps médian (secondes)",
            "engine": "Moteur",
        },
        height=420,
    )

    show_chart(fig, "graph_benchmark")

    benchmark_columns = st.columns(len(benchmark))

    for column, row in zip(
            benchmark_columns,
            benchmark.itertuples(index=False),
    ):

        column.metric(
            f"Accélération — {row.algorithm}",
            f"{row.graphx_speedup:.2f}×",
            border=True,
        )

    show_table(
        benchmark[
            [
                "algorithm",
                "runs",
                "graphframes_median_s",
                "graphx_median_s",
                "graphx_speedup",
                "graphx_time_reduction_pct",
                "winner",
            ]
        ]
    )

    st.caption(
        "Ces performances correspondent à l'environnement "
        "et au dataset de cette expérimentation. "
        "Elles ne constituent pas une supériorité universelle "
        "d'un moteur sur l'autre."
    )


# ==========================================================
# DATA EXPORT
# ==========================================================

st.divider()

st.subheader("Export des résultats")

st.download_button(
    label="Télécharger les métriques des stations — CSV",
    data=filtered["gf_station_metrics"]
    .to_csv(index=False)
    .encode("utf-8-sig"),
    file_name="pedali_graph_station_metrics.csv",
    mime="text/csv",
    icon=":material/download:",
    )
