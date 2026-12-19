
import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components.layout import render_page_header

from dashboard.services.benchmark_service import (
    load_benchmark_data,
    get_benchmark_context,
    build_benchmark_runs,
    build_run_statistics,
    build_benchmark_summary,
    calculate_benchmark_kpis,
    filter_benchmark_runs,
    get_initial_rdd_times,
    export_benchmark_csv,
)


# ==========================================================
# CONFIGURATION
# ==========================================================

PRIMARY_COLOR = "#16877C"
REFERENCE_COLOR = "#4682B4"

ALL_FAMILIES = "Toutes les comparaisons"

ENGINE_COLORS = {
    "RDD": "#4682B4",
    "DataFrame": "#16877C",
    "Python UDF": "#4682B4",
    "Spark Native": "#16877C",
    "GraphFrames": "#4682B4",
    "GraphX": "#16877C",
}

OPERATION_LABELS = {
    "Revenue by city": "Chiffre d'affaires par ville",
    "Average duration": "Durée moyenne des trajets",
    "Top 5 stations": "Top 5 des stations",
    "Trip band classification": "Classification des trajets",
    "Degrees": "Degrees",
    "PageRank": "PageRank",
    "Full DAG": "DAG complet",
}


# ==========================================================
# HELPERS
# ==========================================================

@st.cache_data(ttl=60, show_spinner=False)
def get_benchmark_data():
    return load_benchmark_data()


def format_number(value):
    return f"{int(value):,}".replace(",", " ")


def format_decimal(value, decimals=2):
    return f"{value:,.{decimals}f}".replace(
        ",", " "
    ).replace(".", ",")


def operation_label(operation):
    return OPERATION_LABELS.get(
        operation,
        operation,
    )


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
        margin=dict(l=20, r=35, t=30, b=20),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend=dict(
            orientation="h",
            y=1.05,
        ),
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


def equality_label(value):

    if pd.isna(value):
        return "Non renseignée"

    if bool(value):
        return "Oui"

    return "Non"


# ==========================================================
# MEDIAN COMPARISON DATA
# ==========================================================

def prepare_median_comparison(summary, factor):

    rows = []

    for row in summary.itertuples(index=False):

        rows.append({
            "operation": operation_label(row.operation),
            "family": row.family,
            "engine": row.reference_engine,
            "role": "Méthode de référence",
            "execution_time": (
                    row.reference_median_s * factor
            ),
        })

        rows.append({
            "operation": operation_label(row.operation),
            "family": row.family,
            "engine": row.compared_engine,
            "role": "Méthode comparée",
            "execution_time": (
                    row.compared_median_s * factor
            ),
        })

    return pd.DataFrame(rows)


# ==========================================================
# PAGE HEADER
# ==========================================================

render_page_header(
    "Benchmarks et performances",
    "Comparaison expérimentale des performances "
    "des API et moteurs distribués Spark.",
)

st.caption(
    "Les mesures proviennent des rapports JSON "
    "enregistrés pendant les expérimentations."
)

if st.button(
        "Actualiser les résultats",
        icon=":material/refresh:",
        key="benchmark_refresh",
):
    get_benchmark_data.clear()


# ==========================================================
# DATA LOADING
# ==========================================================

try:

    with st.spinner(
            "Chargement des mesures de performance..."
    ):

        data = get_benchmark_data()

        context = get_benchmark_context(data)

        runs = build_benchmark_runs(data)

        summary = build_benchmark_summary(data)

except Exception as error:

    st.error(
        "Impossible de charger les rapports de benchmark."
    )

    st.exception(error)
    st.stop()


# ==========================================================
# FILTERS
# ==========================================================

st.subheader("Filtres")

families = (
    summary["family"]
    .drop_duplicates()
    .tolist()
)

col1, col2, col3 = st.columns(3)

with col1:

    selected_family = st.selectbox(
        "Famille de comparaison",
        [ALL_FAMILIES] + families,
        key="benchmark_family",
        )

with col2:

    selected_unit = st.radio(
        "Unité de temps",
        ["ms", "s"],
        horizontal=True,
        key="benchmark_unit",
    )

with col3:

    st.caption("Source des résultats")

    st.success(
        "Rapports JSON validés",
        icon=":material/database:",
    )

family_filter = (
    None
    if selected_family == ALL_FAMILIES
    else selected_family
)

factor = (
    1000
    if selected_unit == "ms"
    else 1
)

decimals = (
    2
    if selected_unit == "ms"
    else 4
)

filtered_runs = filter_benchmark_runs(
    runs,
    family=family_filter,
)

filtered_summary = summary.copy()

if family_filter is not None:

    filtered_summary = filtered_summary[
        filtered_summary["family"] == family_filter
        ].reset_index(drop=True)

statistics = build_run_statistics(
    filtered_runs
)

kpi = calculate_benchmark_kpis(
    filtered_summary,
    filtered_runs,
)

st.divider()


# ==========================================================
# GLOBAL KPI
# ==========================================================

st.subheader("Indicateurs de performance")

show_metrics([
    (
        "Comparaisons",
        format_number(kpi["comparisons"]),
    ),
    (
        "Mesures individuelles",
        format_number(kpi["total_runs"]),
    ),
    (
        "Meilleure accélération",
        f'{format_decimal(kpi["best_speedup"])}×',
    ),
    (
        "Réduction maximale",
        f'{format_decimal(kpi["maximum_time_reduction_pct"])} %',
    ),
])

show_metrics([
    (
        "Familles de benchmarks",
        format_number(kpi["benchmark_families"]),
    ),
    (
        "Opération la plus accélérée",
        operation_label(kpi["best_operation"]),
    ),
    (
        "Meilleur moteur associé",
        kpi["best_engine"],
    ),
    (
        "Comparaisons favorables",
        (
            f'{kpi["compared_engine_wins"]}'
            f'/{kpi["comparisons"]}'
        ),
    ),
])

st.caption(
    "Les indicateurs sont recalculés à partir "
    "des temps de mesure individuels."
)

st.divider()


# ==========================================================
# ANALYTICS TABS
# ==========================================================

(
    comparison_tab,
    speedup_tab,
    stability_tab,
    context_tab,
) = st.tabs([
    "Comparaison des performances",
    "Accélération et gains",
    "Stabilité des exécutions",
    "Contexte expérimental",
])


# ==========================================================
# TAB 1 - MEDIAN COMPARISON
# ==========================================================

with comparison_tab:

    st.subheader("Comparaison des temps médians")

    median_data = prepare_median_comparison(
        filtered_summary,
        factor,
    )

    fig = px.bar(
        median_data,
        x="execution_time",
        y="operation",
        color="role",
        orientation="h",
        barmode="group",
        hover_data=[
            "engine",
            "family",
        ],
        color_discrete_map={
            "Méthode de référence": REFERENCE_COLOR,
            "Méthode comparée": PRIMARY_COLOR,
        },
        labels={
            "operation": "Opération",
            "execution_time": (
                f"Temps médian ({selected_unit})"
            ),
            "role": "Méthode",
            "engine": "Moteur",
            "family": "Comparaison",
        },
        height=520,
    )

    show_chart(
        fig,
        "benchmark_median_comparison",
    )

    st.caption(
        "Un temps médian plus faible indique "
        "une exécution plus rapide."
    )

    st.subheader("Résultats détaillés")

    comparison_table = filtered_summary[
        [
            "family",
            "operation",
            "reference_engine",
            "compared_engine",
            "reference_median_s",
            "compared_median_s",
            "speedup",
            "time_reduction_pct",
            "winner",
            "results_equal",
        ]
    ].copy()

    comparison_table["operation"] = (
        comparison_table["operation"].map(
            operation_label
        )
    )

    comparison_table["reference_median_s"] *= factor
    comparison_table["compared_median_s"] *= factor

    comparison_table["results_equal"] = (
        comparison_table["results_equal"].map(
            equality_label
        )
    )

    comparison_table = comparison_table.round({
        "reference_median_s": decimals,
        "compared_median_s": decimals,
        "speedup": 2,
        "time_reduction_pct": 2,
    })

    show_table(
        comparison_table.rename(
            columns={
                "family": "Comparaison",
                "operation": "Opération",
                "reference_engine": "Référence",
                "compared_engine": "Méthode comparée",
                "reference_median_s": (
                    f"Médiane référence ({selected_unit})"
                ),
                "compared_median_s": (
                    f"Médiane comparée ({selected_unit})"
                ),
                "speedup": "Accélération (×)",
                "time_reduction_pct": "Réduction (%)",
                "winner": "Méthode la plus rapide",
                "results_equal": "Équivalence des résultats",
            }
        )
    )

    st.info(
        "L'équivalence des résultats RDD et DataFrame "
        "est explicitement enregistrée dans le rapport SQL. "
        "Pour GraphFrames et GraphX, la validation croisée "
        "est disponible dans le module Graph Analytics."
    )


# ==========================================================
# TAB 2 - SPEEDUP
# ==========================================================

with speedup_tab:

    st.subheader("Facteurs d'accélération")

    speedup_data = filtered_summary.copy()

    speedup_data["operation_label"] = (
        speedup_data["operation"].map(
            operation_label
        )
    )

    speedup_data = speedup_data.sort_values(
        "speedup"
    )

    fig = px.bar(
        speedup_data,
        x="speedup",
        y="operation_label",
        color="family",
        orientation="h",
        text_auto=".2f",
        color_discrete_map={
            "RDD vs DataFrame": "#16877C",
            "UDF vs Native": "#F59E0B",
            "GraphFrames vs GraphX": "#4682B4",
        },
        hover_data=[
            "winner",
            "time_reduction_pct",
        ],
        labels={
            "speedup": "Facteur d'accélération (×)",
            "operation_label": "Opération",
            "family": "Comparaison",
            "winner": "Méthode la plus rapide",
        },
        height=470,
    )

    fig.add_vline(
        x=1,
        line_dash="dash",
        line_color="gray",
    )

    fig.update_traces(
        textposition="outside",
        cliponaxis=False,
    )

    show_chart(
        fig,
        "benchmark_speedup",
    )

    st.caption(
        "Une accélération supérieure à 1 signifie que "
        "la méthode comparée est plus rapide."
    )

    st.divider()

    st.subheader("Réduction du temps d'exécution")

    reduction_data = speedup_data.sort_values(
        "time_reduction_pct"
    )

    fig = px.bar(
        reduction_data,
        x="time_reduction_pct",
        y="operation_label",
        color="family",
        orientation="h",
        text_auto=".2f",
        color_discrete_map={
            "RDD vs DataFrame": "#16877C",
            "UDF vs Native": "#F59E0B",
            "GraphFrames vs GraphX": "#4682B4",
        },
        labels={
            "time_reduction_pct": "Réduction du temps (%)",
            "operation_label": "Opération",
            "family": "Comparaison",
        },
        height=470,
    )

    fig.update_traces(
        textposition="outside",
        cliponaxis=False,
    )

    show_chart(
        fig,
        "benchmark_time_reduction",
    )

    with st.expander(
            "Méthode de calcul des gains"
    ):

        st.latex(
            r"Speedup = "
            r"\frac{T_{reference}}{T_{compare}}"
        )

        st.latex(
            r"Reduction(\%) = "
            r"\left(1 - "
            r"\frac{T_{compare}}{T_{reference}}"
            r"\right) \times 100"
        )

        st.write(
            "Les deux indicateurs utilisent les temps "
            "médians des exécutions de chaque méthode."
        )


# ==========================================================
# TAB 3 - EXECUTION STABILITY
# ==========================================================

with stability_tab:

    st.subheader("Analyse de la stabilité")

    operations = (
        filtered_runs["operation"]
        .drop_duplicates()
        .tolist()
    )

    selected_operation = st.selectbox(
        "Sélectionner une opération",
        operations,
        format_func=operation_label,
        key="benchmark_stability_operation",
    )

    operation_runs = filter_benchmark_runs(
        filtered_runs,
        operation=selected_operation,
    )

    operation_runs = operation_runs.sort_values(
        ["engine", "run"]
    )

    operation_runs["display_time"] = (
            operation_runs["seconds"] * factor
    )

    operation_statistics = build_run_statistics(
        operation_runs
    )

    # Execution evolution

    st.subheader("Évolution des cinq exécutions")

    fig = px.line(
        operation_runs,
        x="run",
        y="display_time",
        color="engine",
        markers=True,
        color_discrete_map=ENGINE_COLORS,
        labels={
            "run": "Numéro d'exécution",
            "display_time": (
                f"Temps d'exécution ({selected_unit})"
            ),
            "engine": "Moteur",
        },
        height=420,
    )

    fig.update_xaxes(
        tickmode="linear",
        dtick=1,
    )

    show_chart(
        fig,
        "benchmark_run_evolution",
    )

    st.divider()

    # Box plot

    left, right = st.columns(2)

    with left:

        st.subheader("Distribution des durées")

        fig = px.box(
            operation_runs,
            x="engine",
            y="display_time",
            color="engine",
            points="all",
            color_discrete_map=ENGINE_COLORS,
            labels={
                "engine": "Moteur",
                "display_time": (
                    f"Temps ({selected_unit})"
                ),
            },
            height=400,
        )

        fig.update_layout(
            showlegend=False
        )

        show_chart(
            fig,
            "benchmark_execution_distribution",
        )

    with right:

        st.subheader("Coefficient de variation")

        fig = px.bar(
            operation_statistics,
            x="engine",
            y="cv_pct",
            color="engine",
            text_auto=".2f",
            color_discrete_map=ENGINE_COLORS,
            labels={
                "engine": "Moteur",
                "cv_pct": "Coefficient de variation (%)",
            },
            height=400,
        )

        fig.update_traces(
            textposition="outside",
            cliponaxis=False,
        )

        fig.update_layout(
            showlegend=False
        )

        show_chart(
            fig,
            "benchmark_coefficient_variation",
        )

    st.caption(
        "Un coefficient de variation inférieur indique "
        "une dispersion relative plus faible. "
        "Les statistiques sont descriptives et reposent "
        "sur cinq mesures par méthode."
    )

    st.subheader("Statistiques des exécutions")

    statistics_table = statistics.copy()

    statistics_table["operation"] = (
        statistics_table["operation"].map(
            operation_label
        )
    )

    time_columns = [
        "mean_s",
        "median_s",
        "min_s",
        "max_s",
        "std_s",
        "range_s",
    ]

    statistics_table[time_columns] = (
            statistics_table[time_columns] * factor
    ).round(decimals)

    statistics_table["cv_pct"] = (
        statistics_table["cv_pct"].round(2)
    )

    show_table(
        statistics_table[
            [
                "family",
                "operation",
                "engine",
                "runs",
                "mean_s",
                "median_s",
                "min_s",
                "max_s",
                "std_s",
                "cv_pct",
            ]
        ].rename(
            columns={
                "family": "Comparaison",
                "operation": "Opération",
                "engine": "Moteur",
                "runs": "Exécutions",
                "mean_s": f"Moyenne ({selected_unit})",
                "median_s": f"Médiane ({selected_unit})",
                "min_s": f"Minimum ({selected_unit})",
                "max_s": f"Maximum ({selected_unit})",
                "std_s": f"Écart-type ({selected_unit})",
                "cv_pct": "Variation (%)",
            }
        )
    )

    with st.expander(
            "Calcul du coefficient de variation"
    ):

        st.latex(
            r"CV(\%) = "
            r"\frac{s}{\bar{x}} \times 100"
        )

        st.write(
            "Le coefficient de variation rapporte "
            "l'écart-type échantillonnal à la moyenne."
        )

    with st.expander(
            "Mesures individuelles de l'opération"
    ):

        show_table(
            operation_runs[
                [
                    "engine",
                    "run",
                    "display_time",
                ]
            ].rename(
                columns={
                    "engine": "Moteur",
                    "run": "Exécution",
                    "display_time": (
                        f"Temps ({selected_unit})"
                    ),
                }
            ).round(decimals)
        )


# ==========================================================
# TAB 4 - EXPERIMENTAL CONTEXT
# ==========================================================

with context_tab:

    st.subheader("Environnement expérimental")

    st.caption(
        "Contexte du benchmark SQL et du dataset historique."
    )

    show_metrics([
        (
            "Version Spark",
            context["spark_version"],
        ),
        (
            "Partitions SQL",
            format_number(context["sql_partitions"]),
        ),
        (
            "Répétitions SQL",
            format_number(context["sql_repetitions"]),
        ),
        (
            "AQE durant le benchmark SQL",
            (
                "Activée"
                if context["sql_aqe_enabled"]
                else "Désactivée"
            ),
        ),
    ])

    show_metrics([
        (
            "Événements bruts",
            format_number(context["raw_events"]),
        ),
        (
            "Événements uniques",
            format_number(context["unique_events"]),
        ),
        (
            "Trajets terminés",
            format_number(context["completed_trips"]),
        ),
        (
            "Stations",
            format_number(context["stations"]),
        ),
    ])

    st.divider()

    st.subheader("Écriture de la couche Silver")

    st.metric(
        "Temps d'écriture Silver",
        (
            f'{format_decimal(context["silver_write_time_s"], 4)} s'
        ),
        border=True,
    )

    st.code(
        context["silver_path"],
        language="text",
    )

    st.divider()

    st.subheader("Mesures initiales du notebook RDD")

    initial_times = get_initial_rdd_times(data)

    initial_times["operation_label"] = (
        initial_times["operation"].map(
            operation_label
        )
    )

    initial_times["display_time"] = (
            initial_times["seconds"] * factor
    )

    fig = px.bar(
        initial_times,
        x="operation_label",
        y="display_time",
        color_discrete_sequence=[
            REFERENCE_COLOR
        ],
        text_auto=".2f",
        labels={
            "operation_label": "Opération",
            "display_time": (
                f"Temps initial ({selected_unit})"
            ),
        },
        height=400,
    )

    show_chart(
        fig,
        "benchmark_initial_rdd",
    )

    st.warning(
        "Ces mesures initiales du notebook RDD "
        "ne sont pas utilisées dans le calcul des "
        "accélérations des benchmarks contrôlés."
    )

    st.divider()

    st.subheader("Interprétation des performances")

    st.markdown(
        """
        - **RDD vs DataFrame :** les API structurées permettent
          à Spark d'appliquer des optimisations de requêtes.
        - **UDF vs Native :** les fonctions natives évitent
          une partie des coûts liés à l'exécution Python.
        - **GraphFrames vs GraphX :** les performances
          dépendent de l'algorithme et de son implémentation.
        - **Stabilité :** la médiane, l'écart-type et le
          coefficient de variation complètent la comparaison
          des durées.
        """
    )

    st.info(
        "Les résultats sont propres au dataset, "
        "au cluster et aux conditions de cette expérimentation. "
        "Ils ne constituent pas une garantie universelle "
        "de performance."
    )


# ==========================================================
# DATA EXPORT
# ==========================================================

st.divider()

st.subheader("Export des résultats")

left, right = st.columns(2)

with left:

    st.download_button(
        "Exporter les comparaisons — CSV",
        data=export_benchmark_csv(
            filtered_summary
        ),
        file_name="pedali_benchmark_comparisons.csv",
        mime="text/csv",
        icon=":material/download:",
    )

with right:

    st.download_button(
        "Exporter les mesures individuelles — CSV",
        data=export_benchmark_csv(
            filtered_runs
        ),
        file_name="pedali_benchmark_raw_runs.csv",
        mime="text/csv",
        icon=":material/download:",
    )
