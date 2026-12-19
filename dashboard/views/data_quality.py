from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components.layout import render_page_header
from dashboard.services.quality_service import (
    load_quality_data,
    calculate_quality_kpis,
    get_kafka_offset_quality,
    get_recovery_quality,
    get_gold_recovery_quality,
    get_current_gold_quality,
    build_quality_checks,
    calculate_quality_summary,
    filter_quality_checks,
    export_quality_csv,
)


# ============================================================
# CONFIGURATION
# ============================================================

COLORS = {
    "primary": "#16877C",
    "secondary": "#4682B4",
    "success": "#16A34A",
    "warning": "#F59E0B",
    "danger": "#DC2626",
    "neutral": "#94A3B8",
}

STATUS_COLORS = {
    "PASS": COLORS["success"],
    "WARN": COLORS["warning"],
    "FAIL": COLORS["danger"],
}


# ============================================================
# DATA CACHE
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def get_quality_data():
    data = load_quality_data()

    loaded_at = datetime.now(timezone.utc)

    return data, loaded_at


# ============================================================
# FORMATTING
# ============================================================

def format_number(value):
    return f"{value:,.0f}".replace(",", " ")


def format_decimal(value, decimals=2):
    return (
        f"{float(value):,.{decimals}f}"
        .replace(",", " ")
        .replace(".", ",")
    )


def format_percentage(value):
    if value is None:
        return "N/A"

    return f"{format_decimal(value)} %"


def style_chart(fig, height=380):
    fig.update_layout(
        height=height,
        margin=dict(l=20, r=20, t=20, b=20),
        legend_title_text="",
    )

    return fig


# ============================================================
# GLOBAL QUALITY OVERVIEW
# ============================================================

def render_quality_overview(checks, summary):

    st.subheader("Synthèse de la qualité des données")

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric(
        "Contrôles qualité",
        format_number(summary["total_checks"]),
        border=True,
    )

    c2.metric(
        "Contrôles réussis",
        format_number(summary["passed"]),
        border=True,
    )

    c3.metric(
        "Avertissements",
        format_number(summary["warnings"]),
        border=True,
    )

    c4.metric(
        "Échecs",
        format_number(summary["failed"]),
        border=True,
    )

    c5.metric(
        "Conformité",
        format_percentage(summary["conformity_pct"]),
        border=True,
    )

    st.caption(
        "Le taux de conformité est calculé sur les contrôles "
        "PASS et FAIL, hors avertissements."
    )

    if summary["status"] == "PASS":

        st.success(
            "Tous les contrôles qualité sont conformes.",
            icon=":material/check_circle:",
        )

    elif summary["status"] == "PASS_WITH_WARNINGS":

        st.warning(
            "Aucun contrôle en échec. "
            "Des avertissements nécessitent une interprétation.",
            icon=":material/warning:",
        )

    else:

        st.error(
            "Des anomalies de qualité ont été détectées.",
            icon=":material/error:",
        )

    left, right = st.columns(2)

    with left:

        with st.container(border=True):

            st.markdown("#### Répartition des contrôles")

            status_counts = (
                checks.groupby("status")
                .size()
                .reset_index(name="count")
            )

            fig = px.pie(
                status_counts,
                names="status",
                values="count",
                hole=0.60,
                color="status",
                color_discrete_map=STATUS_COLORS,
            )

            fig.update_traces(
                textposition="inside",
                textinfo="label+value",
            )

            st.plotly_chart(
                style_chart(fig, 330),
                use_container_width=True,
                key="quality_status_distribution",
            )

    with right:

        with st.container(border=True):

            st.markdown("#### Contrôles par couche")

            layer_counts = (
                checks.groupby(["layer", "status"])
                .size()
                .reset_index(name="count")
            )

            fig = px.bar(
                layer_counts,
                x="layer",
                y="count",
                color="status",
                barmode="stack",
                text_auto=True,
                color_discrete_map=STATUS_COLORS,
                labels={
                    "layer": "Couche",
                    "count": "Contrôles",
                },
            )

            st.plotly_chart(
                style_chart(fig, 330),
                use_container_width=True,
                key="quality_controls_by_layer",
            )


# ============================================================
# HISTORICAL QUALITY
# ============================================================

def render_historical_quality(kpis):

    st.subheader("Qualité des données historiques")

    st.caption(
        "Comparaison entre la source JSONL locale "
        "et les données Silver Parquet."
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Événements bruts",
        format_number(kpis["raw_events"]),
        border=True,
    )

    c2.metric(
        "Doublons détectés",
        format_number(kpis["raw_duplicates"]),
        border=True,
    )

    c3.metric(
        "Événements nettoyés",
        format_number(kpis["clean_historical_events"]),
        border=True,
    )

    c4.metric(
        "Doublons résiduels",
        format_number(kpis["historical_duplicates"]),
        border=True,
    )

    left, right = st.columns(2)

    with left:

        with st.container(border=True):

            st.markdown("#### Avant et après nettoyage")

            cleaning_data = pd.DataFrame({
                "stage": [
                    "Source brute",
                    "Silver nettoyé",
                ],
                "events": [
                    kpis["raw_events"],
                    kpis["clean_historical_events"],
                ],
            })

            fig = px.bar(
                cleaning_data,
                x="stage",
                y="events",
                color="stage",
                text_auto=True,
                color_discrete_sequence=[
                    COLORS["secondary"],
                    COLORS["primary"],
                ],
                labels={
                    "stage": "Étape",
                    "events": "Événements",
                },
            )

            fig.update_layout(showlegend=False)

            st.plotly_chart(
                style_chart(fig),
                use_container_width=True,
                key="quality_historical_cleaning",
            )

    with right:

        with st.container(border=True):

            st.markdown("#### Doublons dans la source brute")

            duplicate_data = pd.DataFrame({
                "category": [
                    "Événements uniques",
                    "Doublons",
                ],
                "events": [
                    kpis["raw_events"] - kpis["raw_duplicates"],
                    kpis["raw_duplicates"],
                    ],
            })

            fig = px.pie(
                duplicate_data,
                names="category",
                values="events",
                hole=0.55,
                color_discrete_sequence=[
                    COLORS["primary"],
                    COLORS["warning"],
                ],
            )

            fig.update_traces(
                textinfo="percent",
            )

            st.plotly_chart(
                style_chart(fig),
                use_container_width=True,
                key="quality_duplicate_distribution",
            )

    st.metric(
        "Taux de doublons avant nettoyage",
        format_percentage(kpis["raw_duplicate_rate_pct"]),
        border=True,
    )

    st.markdown("#### Cohérence des indicateurs métier")

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Trajets terminés",
        format_number(kpis["historical_completed_trips"]),
        border=True,
    )

    c2.metric(
        "Chiffre d'affaires (MAD)",
        format_decimal(kpis["historical_revenue_mad"]),
        border=True,
    )

    c3.metric(
        "Stations référencées",
        format_number(kpis["stations"]),
        border=True,
    )

    if kpis["historical_duplicates"] == 0:

        st.success(
            "Aucun doublon métier résiduel détecté "
            "dans le dataset historique Silver."
        )


# ============================================================
# KAFKA AND WATERMARK
# ============================================================

def render_streaming_quality(data, kpis):

    st.subheader("Intégrité du streaming")

    st.markdown("#### État des données Silver")

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Événements Silver",
        format_number(kpis["current_streaming_events"]),
        border=True,
    )

    c2.metric(
        "Doublons métier",
        format_number(kpis["streaming_business_duplicates"]),
        border=True,
    )

    c3.metric(
        "Doublons techniques",
        format_number(kpis["streaming_technical_duplicates"]),
        border=True,
    )

    st.divider()

    st.markdown("#### Continuité des offsets Kafka")

    st.caption(
        "Résultats de l'expérience Structured Streaming "
        "enregistrée dans streaming_results.json."
    )

    offsets = get_kafka_offset_quality(data)

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Partitions Kafka",
        format_number(len(offsets)),
        border=True,
    )

    c2.metric(
        "Messages analysés",
        format_number(offsets["total_events"].sum()),
        border=True,
    )

    c3.metric(
        "Offsets manquants",
        format_number(offsets["missing_offsets"].sum()),
        border=True,
    )

    offset_chart = offsets.copy()

    offset_chart["partition"] = (
            "Partition "
            + offset_chart["kafka_partition"].astype(str)
    )

    offset_chart = offset_chart.melt(
        id_vars=["partition"],
        value_vars=[
            "total_events",
            "expected_events",
            "unique_offsets",
        ],
        var_name="indicator",
        value_name="events",
    )

    offset_chart["indicator"] = (
        offset_chart["indicator"].replace({
            "total_events": "Messages reçus",
            "expected_events": "Messages attendus",
            "unique_offsets": "Offsets uniques",
        })
    )

    fig = px.bar(
        offset_chart,
        x="partition",
        y="events",
        color="indicator",
        barmode="group",
        text_auto=True,
        color_discrete_sequence=[
            COLORS["primary"],
            COLORS["secondary"],
            COLORS["neutral"],
        ],
        labels={
            "partition": "Partition",
            "events": "Messages",
        },
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True,
        key="quality_kafka_offsets",
    )

    st.dataframe(
        offsets,
        hide_index=True,
        use_container_width=True,
    )

    if offsets["missing_offsets"].sum() == 0:

        st.success(
            "Aucune rupture de continuité des offsets "
            "dans l'expérience Kafka analysée."
        )

    st.divider()

    st.markdown("#### Analyse du watermark")

    streaming_report = data["reports"]["streaming"]

    watermark = streaming_report["watermark"]
    delay = streaming_report["event_delay"]

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Watermark",
        f'{watermark["delay_minutes"]} min',
        border=True,
    )

    c2.metric(
        "Événements retardés > 10 min",
        format_number(kpis["historical_late_events"]),
        border=True,
    )

    c3.metric(
        "Lignes rejetées",
        format_number(kpis["watermark_dropped_rows"]),
        border=True,
    )

    c4.metric(
        "Taux de rejet",
        format_percentage(kpis["watermark_drop_rate_pct"]),
        border=True,
    )

    left, right = st.columns(2)

    with left:

        with st.container(border=True):

            st.markdown("#### Résultat de la politique watermark")

            watermark_data = pd.DataFrame({
                "category": [
                    "Lignes non rejetées",
                    "Lignes rejetées",
                ],
                "events": [
                    watermark["input_rows"]
                    - watermark["dropped_rows"],
                    watermark["dropped_rows"],
                    ],
            })

            fig = px.pie(
                watermark_data,
                names="category",
                values="events",
                hole=0.55,
                color_discrete_sequence=[
                    COLORS["primary"],
                    COLORS["warning"],
                ],
            )

            fig.update_traces(
                textinfo="percent",
            )

            st.plotly_chart(
                style_chart(fig, 350),
                use_container_width=True,
                key="quality_watermark_distribution",
            )

    with right:

        with st.container(border=True):

            st.markdown("#### Statistiques temporelles")

            st.metric(
                "Retard moyen (s)",
                format_decimal(delay["average_seconds"]),
            )

            st.metric(
                "Retard maximal (s)",
                format_number(delay["max_seconds"]),
            )

            st.metric(
                "Micro-batches analysés",
                format_number(watermark["micro_batches"]),
            )

    st.info(
        "Les événements présentant un retard supérieur à "
        "10 minutes et les lignes rejetées par le watermark "
        "sont deux indicateurs distincts. Le rejet dépend "
        "de la progression du temps événementiel."
    )


# ============================================================
# PIPELINE RECOVERY
# ============================================================

def render_recovery_quality(data, kpis):

    st.subheader("Reprise après interruption")

    pipeline = data["reports"]["pipeline"]

    st.caption(
        "Résultats de l'expérience de reprise par checkpoints "
        "enregistrée dans pipeline_results.json."
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Événements Kafka récupérés",
        format_number(kpis["recovered_kafka_events"]),
        border=True,
    )

    c2.metric(
        "Doublons supprimés",
        format_number(kpis["recovery_duplicates_removed"]),
        border=True,
    )

    c3.metric(
        "Offsets manquants",
        format_number(pipeline["bronze"]["missing_offsets"]),
        border=True,
    )

    c4.metric(
        "Rejets watermark à la reprise",
        format_number(
            pipeline["silver"]["recovery_watermark_dropped"]
        ),
        border=True,
    )

    recovery = get_recovery_quality(data)

    recovery_chart = recovery.melt(
        id_vars=["layer"],
        value_vars=["before", "after"],
        var_name="stage",
        value_name="events",
    )

    recovery_chart["stage"] = (
        recovery_chart["stage"].replace({
            "before": "Avant interruption",
            "after": "Après reprise",
        })
    )

    fig = px.bar(
        recovery_chart,
        x="layer",
        y="events",
        color="stage",
        barmode="group",
        text_auto=True,
        color_discrete_sequence=[
            COLORS["secondary"],
            COLORS["primary"],
        ],
        labels={
            "layer": "Couche Medallion",
            "events": "Événements",
        },
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True,
        key="quality_recovery_comparison",
    )

    st.dataframe(
        recovery,
        use_container_width=True,
        hide_index=True,
    )

    st.markdown("#### Reprise des offsets par partition")

    recovery_info = pipeline["recovery"]

    offsets_before = recovery_info["offsets_before"]
    offsets_after = recovery_info["offsets_after"]

    partition_rows = []

    for partition in sorted(
            offsets_before.keys(),
            key=int,
    ):

        before = int(offsets_before[partition])
        after = int(offsets_after[partition])

        partition_rows.append({
            "partition": partition,
            "offset_before": before,
            "offset_after": after,
            "recovered_events": after - before,
        })

    partition_df = pd.DataFrame(partition_rows)

    st.dataframe(
        partition_df,
        hide_index=True,
        use_container_width=True,
    )

    c1, c2 = st.columns(2)

    with c1:

        if recovery_info["query_id_preserved"]:

            st.success("Query ID conservé")

        else:

            st.error("Query ID non conservé")

    with c2:

        if recovery_info["run_id_changed"]:

            st.success("Run ID renouvelé")

        else:

            st.warning("Run ID non renouvelé")

    st.divider()

    st.subheader("Idempotence du pipeline")

    st.caption(
        "Vérification qu'un redémarrage sans nouveaux "
        "événements ne modifie pas les données."
    )

    idempotence = pipeline["idempotence"]

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Bronze",
        "Stable" if idempotence["bronze_unchanged"]
        else "Modifié",
        border=True,
    )

    c2.metric(
        "Silver",
        "Stable" if idempotence["silver_unchanged"]
        else "Modifié",
        border=True,
    )

    c3.metric(
        "Résultat expérimental",
        idempotence["status"],
        border=True,
    )

    gold_recovery = get_gold_recovery_quality(data)

    st.dataframe(
        gold_recovery,
        hide_index=True,
        use_container_width=True,
        column_config={
            "table": "Table Gold",
            "version_before": "Version avant",
            "version_after": "Version après",
            "rows_before": "Lignes avant",
            "rows_after": "Lignes après",
            "lost_rows": "Lignes perdues",
            "idempotent": st.column_config.CheckboxColumn(
                "Idempotente"
            ),
        },
    )

    if idempotence["status"] == "SUCCESS":

        st.success(
            "Le rapport de reprise confirme l'idempotence "
            "du pipeline Bronze, Silver et Gold."
        )


# ============================================================
# GOLD AND GRAPH QUALITY
# ============================================================

def render_gold_graph_quality(data, kpis):

    st.subheader("Intégrité des tables Gold")

    current_gold = get_current_gold_quality(data)

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Tables Delta Lake",
        format_number(len(current_gold)),
        border=True,
    )

    c2.metric(
        "Clés dupliquées",
        format_number(
            current_gold["duplicate_keys"].sum()
        ),
        border=True,
    )

    c3.metric(
        "Clés manquantes",
        format_number(
            current_gold["missing_keys"].sum()
        ),
        border=True,
    )

    c4.metric(
        "Fenêtres invalides",
        format_number(
            current_gold["invalid_windows"].sum()
        ),
        border=True,
    )

    st.dataframe(
        current_gold,
        use_container_width=True,
        hide_index=True,
        column_config={
            "table": "Table",
            "rows": "Lignes",
            "duplicate_keys": "Clés dupliquées",
            "missing_keys": "Clés manquantes",
            "invalid_windows": "Fenêtres invalides",
        },
    )

    st.markdown("#### Volumétrie avant et après reprise")

    gold_recovery = get_gold_recovery_quality(data)

    gold_chart = gold_recovery.melt(
        id_vars=["table"],
        value_vars=["rows_before", "rows_after"],
        var_name="stage",
        value_name="rows",
    )

    gold_chart["stage"] = gold_chart["stage"].replace({
        "rows_before": "Avant reprise",
        "rows_after": "Après reprise",
    })

    fig = px.bar(
        gold_chart,
        x="table",
        y="rows",
        color="stage",
        barmode="group",
        text_auto=True,
        color_discrete_sequence=[
            COLORS["secondary"],
            COLORS["primary"],
        ],
        labels={
            "table": "Table Gold",
            "rows": "Lignes",
        },
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True,
        key="quality_gold_recovery",
    )

    st.divider()

    st.subheader("Intégrité des graphes")

    graphframes = data["reports"]["graphframes"]
    graphx = data["reports"]["graphx"]

    comparison = graphx["graphframes_comparison"]
    structure = graphframes["graph"]

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Sommets",
        format_number(kpis["graph_vertices"]),
        border=True,
    )

    c2.metric(
        "Arêtes",
        format_number(kpis["graph_edges"]),
        border=True,
    )

    c3.metric(
        "Métriques comparées",
        format_number(comparison["total_metric_checks"]),
        border=True,
    )

    c4.metric(
        "Métriques différentes",
        format_number(kpis["graph_metric_mismatches"]),
        border=True,
    )

    graph_integrity = pd.DataFrame([
        {
            "control": "Sources orphelines",
            "observed": structure["orphan_sources"],
        },
        {
            "control": "Destinations orphelines",
            "observed": structure["orphan_destinations"],
        },
        {
            "control": "Arêtes interurbaines",
            "observed": structure["cross_city_edges"],
        },
        {
            "control": "Écarts de métriques",
            "observed": kpis["graph_metric_mismatches"],
        },
    ])

    graph_integrity["expected"] = 0

    graph_integrity["status"] = (
        graph_integrity["observed"]
        .eq(0)
        .map({
            True: "PASS",
            False: "FAIL",
        })
    )

    st.dataframe(
        graph_integrity,
        hide_index=True,
        use_container_width=True,
        column_config={
            "control": "Contrôle",
            "observed": "Valeur observée",
            "expected": "Valeur attendue",
            "status": "Statut",
        },
    )

    if kpis["graph_metric_mismatches"] == 0:

        st.success(
            "Aucun écart de métriques détecté entre "
            "GraphFrames et GraphX par les contrôles."
        )


# ============================================================
# QUALITY AUDIT
# ============================================================

def render_quality_audit(checks):

    st.subheader("Registre des contrôles qualité")

    st.caption(
        "Les contrôles combinent les lectures MinIO, "
        "les sources locales et les rapports expérimentaux."
    )

    c1, c2, c3 = st.columns(3)

    layer = c1.selectbox(
        "Couche",
        ["Toutes"] + sorted(
            checks["layer"].unique().tolist()
        ),
        key="quality_layer_filter",
        )

    status = c2.selectbox(
        "Statut",
        ["Tous", "PASS", "WARN", "FAIL"],
        key="quality_status_filter",
    )

    scope = c3.selectbox(
        "Périmètre",
        ["Tous"] + sorted(
            checks["scope"].unique().tolist()
        ),
        key="quality_scope_filter",
        )

    filtered = filter_quality_checks(
        checks,
        layer=None if layer == "Toutes" else layer,
        status=None if status == "Tous" else status,
        scope=None if scope == "Tous" else scope,
    )

    filtered_summary = calculate_quality_summary(filtered)

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Contrôles affichés",
        format_number(filtered_summary["total_checks"]),
        border=True,
    )

    c2.metric(
        "PASS",
        format_number(filtered_summary["passed"]),
        border=True,
    )

    c3.metric(
        "WARN",
        format_number(filtered_summary["warnings"]),
        border=True,
    )

    c4.metric(
        "FAIL",
        format_number(filtered_summary["failed"]),
        border=True,
    )

    if filtered.empty:

        st.info(
            "Aucun contrôle ne correspond aux filtres."
        )

    else:

        st.dataframe(
            filtered,
            use_container_width=True,
            hide_index=True,
            height=520,
            column_config={
                "control_id": "Identifiant",
                "layer": "Couche",
                "scope": "Périmètre",
                "control": st.column_config.TextColumn(
                    "Contrôle",
                    width="large",
                ),
                "observed": "Observé",
                "expected": "Attendu",
                "status": "Statut",
            },
        )

    st.divider()

    st.markdown("#### Export du rapport qualité")

    c1, c2 = st.columns(2)

    with c1:

        st.download_button(
            label="Exporter tous les contrôles",
            data=export_quality_csv(checks),
            file_name="pedali_data_quality_full.csv",
            mime="text/csv",
            icon=":material/download:",
            use_container_width=True,
        )

    with c2:

        st.download_button(
            label="Exporter les contrôles filtrés",
            data=export_quality_csv(filtered),
            file_name="pedali_data_quality_filtered.csv",
            mime="text/csv",
            icon=":material/download:",
            use_container_width=True,
            disabled=filtered.empty,
        )


# ============================================================
# MAIN PAGE
# ============================================================

def render():

    render_page_header(
        "Data Quality",
        "Surveillance de l'intégrité, de la cohérence "
        "et de la fiabilité des données Pedali.",
    )

    refresh_col, timestamp_col = st.columns([1, 3])

    with refresh_col:

        if st.button(
                "Actualiser les données",
                icon=":material/refresh:",
                key="refresh_quality_data",
                use_container_width=True,
        ):

            get_quality_data.clear()

    try:

        with st.spinner("Exécution des contrôles qualité..."):

            data, loaded_at = get_quality_data()

            kpis = calculate_quality_kpis(data)

            checks = build_quality_checks(data)

            summary = calculate_quality_summary(checks)

    except Exception as exc:

        st.error(
            f"Impossible de charger les données qualité : {exc}"
        )

        st.stop()

    with timestamp_col:

        st.caption(
            "Dernière lecture des données : "
            + loaded_at.strftime("%d/%m/%Y %H:%M:%S UTC")
        )

    render_quality_overview(checks, summary)

    st.divider()

    tabs = st.tabs([
        "Qualité historique",
        "Kafka et Watermark",
        "Reprise et idempotence",
        "Gold et graphes",
        "Contrôles qualité",
    ])

    with tabs[0]:

        render_historical_quality(kpis)

    with tabs[1]:

        render_streaming_quality(data, kpis)

    with tabs[2]:

        render_recovery_quality(data, kpis)

    with tabs[3]:

        render_gold_graph_quality(data, kpis)

    with tabs[4]:

        render_quality_audit(checks)

    st.caption(
        "Les contrôles portent sur les données consultées "
        "et sur les expériences enregistrées. "
        "Les rapports expérimentaux ne constituent pas "
        "une mesure continue en temps réel."
    )


render_data_quality = render


if __name__ == "__main__":
    render()