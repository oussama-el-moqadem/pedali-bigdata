
import json

from pathlib import Path

import pandas as pd

from dashboard.services.parquet_service import read_parquet
from dashboard.services.delta_service import read_delta


# ==========================================================
# CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIRECTORY = PROJECT_ROOT / "data"
RESULTS_DIRECTORY = DATA_DIRECTORY / "results"

REPORTS = {
    "rdd": "rdd_results.json",
    "sql": "sql_benchmark_results.json",
    "streaming": "streaming_results.json",
    "pipeline": "pipeline_results.json",
    "graphframes": "graphframes_results.json",
    "graphx": "graphx_results.json",
}

GOLD_TABLES = {
    "Tumbling": "gold/kpi_city_10min",
    "Sliding": "gold/kpi_fault_cancel_10min",
    "Session": "gold/kpi_user_sessions",
}

BUSINESS_KEY = [
    "trip_id",
    "status",
]

KAFKA_KEY = [
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
]


# ==========================================================
# DATA LOADING
# ==========================================================

def load_quality_data():

    reports = {}

    for name, filename in REPORTS.items():

        with (
                RESULTS_DIRECTORY / filename
        ).open(
            "r",
            encoding="utf-8-sig",
        ) as file:

            reports[name] = json.load(file)

    raw = pd.read_json(
        DATA_DIRECTORY
        / "generated"
        / "trips_history.jsonl",
        lines=True,
        )

    # ------------------------------------------------------
    # STATIONS JSON / JSONL COMPATIBILITY
    # ------------------------------------------------------

    with (
            DATA_DIRECTORY / "stations.json"
    ).open(
        "r",
        encoding="utf-8-sig",
    ) as file:

        content = file.read()

        try:
            # Standard JSON format
            station_records = json.loads(content)

        except json.JSONDecodeError as exc:

            # If the file contains multiple JSON objects,
            # read it as JSONL (one JSON object per line).
            if exc.msg != "Extra data":
                raise

            station_records = [
                json.loads(line)
                for line in content.splitlines()
                if line.strip()
            ]

    # Support JSON objects containing a "stations" key.
    if isinstance(station_records, dict):

        station_records = station_records["stations"]

    stations = pd.DataFrame(station_records)

    return {
        "reports": reports,
        "raw": raw,
        "stations": stations,

        "history": read_parquet(
            "silver/trips_history"
        ),

        "streaming": read_parquet(
            "silver/trips_clean"
        ),

        "gold": {
            name: read_delta(path)
            for name, path in GOLD_TABLES.items()
        },

        "vertices": read_parquet(
            "gold/graph_input/vertices"
        ),

        "edges": read_parquet(
            "gold/graph_input/edges"
        ),

        "graph_comparison": read_parquet(
            "gold/graphx_analysis/result=comparison"
        ),
    }


# ==========================================================
# QUALITY HELPERS
# ==========================================================

def count_duplicates(dataframe, columns):

    return int(
        dataframe.duplicated(
            subset=columns
        ).sum()
    )


def count_missing_keys(dataframe, columns):

    return int(
        dataframe[columns]
        .isna()
        .any(axis=1)
        .sum()
    )


def get_station_ids(stations):

    if "station_id" in stations.columns:

        column = "station_id"

    elif "id" in stations.columns:

        column = "id"

    else:

        raise ValueError(
            "Station identifier column not found."
        )

    return stations[column]


def get_completed_trips(dataframe):

    return dataframe[
        dataframe["status"] == "ENDED"
        ].copy()


def calculate_revenue(dataframe):

    return round(
        float(
            pd.to_numeric(
                dataframe["price_mad"],
                errors="coerce",
            ).sum()
        ),
        2,
    )


def count_invalid_windows(
        dataframe,
        start_column,
        end_column,
):

    start = pd.to_datetime(
        dataframe[start_column],
        utc=True,
        errors="coerce",
    )

    end = pd.to_datetime(
        dataframe[end_column],
        utc=True,
        errors="coerce",
    )

    return int(
        (
                start.isna()
                | end.isna()
                | (end <= start)
        ).sum()
    )


# ==========================================================
# QUALITY KPI
# ==========================================================

def calculate_quality_kpis(data):

    raw = data["raw"]
    history = data["history"]
    streaming = data["streaming"]

    streaming_report = data["reports"]["streaming"]
    pipeline = data["reports"]["pipeline"]

    raw_duplicates = count_duplicates(
        raw,
        BUSINESS_KEY,
    )

    completed = get_completed_trips(history)

    return {
        "raw_events": len(raw),

        "raw_duplicates": raw_duplicates,

        "raw_duplicate_rate_pct": (
            round(
                raw_duplicates / len(raw) * 100,
                2,
                )
            if len(raw) > 0
            else 0.0
        ),

        "clean_historical_events": len(history),

        "historical_duplicates": count_duplicates(
            history,
            BUSINESS_KEY,
        ),

        "historical_completed_trips": len(completed),

        "historical_revenue_mad": calculate_revenue(
            completed
        ),

        "stations": len(data["stations"]),

        "current_streaming_events": len(streaming),

        "streaming_business_duplicates": (
            count_duplicates(
                streaming,
                BUSINESS_KEY,
            )
        ),

        "streaming_technical_duplicates": (
            count_duplicates(
                streaming,
                KAFKA_KEY,
            )
        ),

        "historical_late_events": (
            streaming_report["event_delay"][
                "events_over_10_minutes"
            ]
        ),

        "watermark_dropped_rows": (
            streaming_report["watermark"][
                "dropped_rows"
            ]
        ),

        "watermark_drop_rate_pct": round(
            streaming_report["watermark"][
                "drop_rate_pct"
            ],
            2,
        ),

        "recovered_kafka_events": (
            pipeline["recovery"][
                "new_kafka_events"
            ]
        ),

        "recovery_duplicates_removed": (
            pipeline["silver"][
                "recovery_duplicates_removed"
            ]
        ),

        "graph_vertices": len(data["vertices"]),

        "graph_edges": len(data["edges"]),

        "graph_metric_mismatches": int(
            data["graph_comparison"][
                "mismatch_count"
            ].sum()
        ),
    }


# ==========================================================
# KAFKA OFFSET REPORT
# ==========================================================

def get_kafka_offset_quality(data):

    rows = data["reports"]["streaming"][
        "kafka"
    ]["offset_validation"]

    return pd.DataFrame(rows).sort_values(
        "kafka_partition"
    ).reset_index(drop=True)


# ==========================================================
# RECOVERY REPORT
# ==========================================================

def get_recovery_quality(data):

    pipeline = data["reports"]["pipeline"]

    rows = []

    for layer in ["bronze", "silver"]:

        values = pipeline[layer]

        rows.append({
            "layer": layer.capitalize(),
            "before": values["before_recovery"],
            "after": values["after_recovery"],
            "new_events": values["new_events"],
        })

    return pd.DataFrame(rows)


def get_gold_recovery_quality(data):

    gold = data["reports"]["pipeline"]["gold"]

    idempotence = data["reports"]["pipeline"][
        "idempotence"
    ]["gold"]

    rows = []

    for name in GOLD_TABLES:

        before = gold["before_recovery"][name]
        after = gold["after_recovery"][name]

        rows.append({
            "table": name,
            "version_before": before["version"],
            "version_after": after["version"],
            "rows_before": before["rows"],
            "rows_after": after["rows"],
            "lost_rows": after["lost_rows"],

            "idempotent": (
                    idempotence[name]["new_rows"] == 0
                    and idempotence[name]["lost_rows"] == 0
                    and (
                            idempotence[name]["previous_version"]
                            == idempotence[name]["current_version"]
                    )
            ),
        })

    return pd.DataFrame(rows)


# ==========================================================
# CURRENT GOLD QUALITY
# ==========================================================

def get_current_gold_quality(data):

    rows = []

    for name, dataframe in data["gold"].items():

        if name == "Session":

            keys = [
                "user_id",
                "session_start",
                "session_end",
            ]

            start_column = "session_start"
            end_column = "session_end"

        else:

            keys = [
                "city",
                "window_start",
                "window_end",
            ]

            start_column = "window_start"
            end_column = "window_end"

        rows.append({
            "table": name,

            "rows": len(dataframe),

            "duplicate_keys": count_duplicates(
                dataframe,
                keys,
            ),

            "missing_keys": count_missing_keys(
                dataframe,
                keys,
            ),

            "invalid_windows": count_invalid_windows(
                dataframe,
                start_column,
                end_column,
            ),
        })

    return pd.DataFrame(rows)


# ==========================================================
# QUALITY CONTROL ENGINE
# ==========================================================

def build_quality_checks(data):

    reports = data["reports"]

    rdd = reports["rdd"]
    sql = reports["sql"]
    stream = reports["streaming"]
    pipeline = reports["pipeline"]

    raw = data["raw"]
    historical = data["history"]
    streaming = data["streaming"]

    metrics = calculate_quality_kpis(data)

    checks = []

    def add(
            control_id,
            layer,
            scope,
            control,
            observed,
            expected,
            condition,
            warning=False,
    ):

        status = "PASS" if condition else (
            "WARN" if warning else "FAIL"
        )

        checks.append({
            "control_id": control_id,
            "layer": layer,
            "scope": scope,
            "control": control,
            "observed": str(observed),
            "expected": str(expected),
            "status": status,
        })

    def equal(
            control_id,
            layer,
            scope,
            control,
            observed,
            expected,
    ):

        add(
            control_id,
            layer,
            scope,
            control,
            observed,
            expected,
            observed == expected,
            )

    # ======================================================
    # RAW HISTORICAL DATA
    # ======================================================

    equal(
        "RAW-01",
        "Bronze",
        "Source locale",
        "Volume historique brut",
        len(raw),
        rdd["raw_events"],
    )

    equal(
        "RAW-02",
        "Bronze",
        "Source locale",
        "Doublons conformes au rapport RDD",
        metrics["raw_duplicates"],
        rdd["duplicates_removed"],
    )

    add(
        "RAW-03",
        "Bronze",
        "Source locale",
        "Présence de doublons avant nettoyage",
        metrics["raw_duplicates"],
        0,
        metrics["raw_duplicates"] == 0,
        warning=True,
        )

    equal(
        "RAW-04",
        "Bronze",
        "Source locale",
        "Clés métier manquantes",
        count_missing_keys(raw, BUSINESS_KEY),
        0,
    )

    # ======================================================
    # HISTORICAL SILVER
    # ======================================================

    equal(
        "HIS-01",
        "Silver",
        "Lecture MinIO",
        "Événements historiques nettoyés",
        len(historical),
        rdd["unique_events"],
    )

    equal(
        "HIS-02",
        "Silver",
        "Lecture MinIO",
        "Doublons métier historiques",
        metrics["historical_duplicates"],
        0,
    )

    equal(
        "HIS-03",
        "Silver",
        "Lecture MinIO",
        "Conservation après déduplication",
        len(historical),
        len(raw) - metrics["raw_duplicates"],
        )

    equal(
        "HIS-04",
        "Silver",
        "Lecture MinIO",
        "Trajets historiques terminés",
        metrics["historical_completed_trips"],
        rdd["completed_trips"],
    )

    equal(
        "HIS-05",
        "Silver",
        "Lecture MinIO",
        "Cohérence du chiffre d'affaires RDD",
        metrics["historical_revenue_mad"],
        round(float(rdd["total_revenue_mad"]), 2),
    )

    equal(
        "HIS-06",
        "Silver",
        "Lecture MinIO",
        "Cohérence du chiffre d'affaires SQL",
        metrics["historical_revenue_mad"],
        round(
            float(
                sql["silver"]["total_revenue_mad"]
            ),
            2,
        ),
    )

    equal(
        "HIS-07",
        "Silver",
        "Lecture MinIO",
        "Clés métier historiques manquantes",
        count_missing_keys(
            historical,
            BUSINESS_KEY,
        ),
        0,
    )

    completed = get_completed_trips(historical)

    prices = pd.to_numeric(
        completed["price_mad"],
        errors="coerce",
    )

    invalid_prices = int(
        (prices.isna() | (prices < 0)).sum()
    )

    equal(
        "HIS-08",
        "Silver",
        "Lecture MinIO",
        "Prix invalides des trajets terminés",
        invalid_prices,
        0,
    )

    # ======================================================
    # STATION REFERENTIAL INTEGRITY
    # ======================================================

    station_ids = get_station_ids(
        data["stations"]
    )

    station_set = set(
        station_ids.dropna()
    )

    equal(
        "REF-01",
        "Référentiel",
        "Source locale",
        "Nombre de stations distinctes",
        len(station_set),
        rdd["stations"],
    )

    equal(
        "REF-02",
        "Référentiel",
        "Source locale",
        "Identifiants dupliqués",
        int(station_ids.duplicated().sum()),
        0,
    )

    orphan_starts = int(
        (
            ~completed["start_station"].isin(
                station_set
            )
        ).sum()
    )

    orphan_ends = int(
        (
            ~completed["end_station"].isin(
                station_set
            )
        ).sum()
    )

    equal(
        "REF-03",
        "Silver",
        "Lecture MinIO",
        "Stations de départ orphelines",
        orphan_starts,
        0,
    )

    equal(
        "REF-04",
        "Silver",
        "Lecture MinIO",
        "Stations d'arrivée orphelines",
        orphan_ends,
        0,
    )

    # ======================================================
    # CURRENT STREAMING SILVER
    # ======================================================

    equal(
        "STR-01",
        "Silver",
        "Lecture MinIO",
        "Doublons métier streaming",
        metrics["streaming_business_duplicates"],
        0,
    )

    equal(
        "STR-02",
        "Silver",
        "Lecture MinIO",
        "Doublons techniques Kafka",
        metrics["streaming_technical_duplicates"],
        0,
    )

    equal(
        "STR-03",
        "Silver",
        "Lecture MinIO",
        "Clés métier streaming manquantes",
        count_missing_keys(
            streaming,
            BUSINESS_KEY,
        ),
        0,
    )

    equal(
        "STR-04",
        "Silver",
        "Lecture MinIO",
        "Clés Kafka manquantes",
        count_missing_keys(
            streaming,
            KAFKA_KEY,
        ),
        0,
    )

    # ======================================================
    # RECORDED KAFKA AND WATERMARK VALIDATION
    # ======================================================

    offsets = get_kafka_offset_quality(data)

    equal(
        "KAF-01",
        "Bronze",
        "Rapport expérimental",
        "Offsets Kafka manquants",
        int(offsets["missing_offsets"].sum()),
        0,
    )

    offset_errors = int(
        (
                (
                        offsets["max_offset"]
                        - offsets["min_offset"]
                        + 1
                        != offsets["expected_events"]
                )
                | (
                        offsets["unique_offsets"]
                        != offsets["total_events"]
                )
                | (
                        offsets["expected_events"]
                        != offsets["total_events"]
                )
        ).sum()
    )

    equal(
        "KAF-02",
        "Bronze",
        "Rapport expérimental",
        "Partitions avec offsets incohérents",
        offset_errors,
        0,
    )

    equal(
        "KAF-03",
        "Bronze",
        "Rapport expérimental",
        "Conservation des messages Kafka",
        int(offsets["total_events"].sum()),
        stream["bronze"]["total_events"],
    )

    watermark = stream["watermark"]

    expected_drop_rate = (
            watermark["dropped_rows"]
            / watermark["input_rows"]
            * 100
    )

    add(
        "WAT-01",
        "Streaming",
        "Rapport expérimental",
        "Cohérence du taux de rejet watermark",
        round(watermark["drop_rate_pct"], 4),
        round(expected_drop_rate, 4),
        abs(
            watermark["drop_rate_pct"]
            - expected_drop_rate
        ) < 0.0001,
        )

    add(
        "WAT-02",
        "Streaming",
        "Rapport expérimental",
        "Rejets attendus par la politique watermark",
        watermark["dropped_rows"],
        "0 si aucun rejet",
        watermark["dropped_rows"] == 0,
        warning=True,
        )

    # ======================================================
    # PIPELINE RECOVERY
    # ======================================================

    bronze = pipeline["bronze"]
    silver = pipeline["silver"]
    recovery = pipeline["recovery"]

    equal(
        "REC-01",
        "Bronze",
        "Rapport expérimental",
        "Conservation Bronze après reprise",
        bronze["after_recovery"],
        (
                bronze["before_recovery"]
                + bronze["new_events"]
        ),
    )

    equal(
        "REC-02",
        "Bronze",
        "Rapport expérimental",
        "Offsets manquants après reprise",
        bronze["missing_offsets"],
        0,
    )

    equal(
        "REC-03",
        "Bronze",
        "Rapport expérimental",
        "Doublons techniques après reprise",
        bronze["technical_duplicates"],
        0,
    )

    recovered_offsets = sum(
        recovery["offsets_after"][partition]
        - recovery["offsets_before"][partition]

        for partition in recovery["offsets_before"]
    )

    equal(
        "REC-04",
        "Streaming",
        "Rapport expérimental",
        "Conservation des offsets récupérés",
        recovered_offsets,
        recovery["new_kafka_events"],
    )

    equal(
        "REC-05",
        "Silver",
        "Rapport expérimental",
        "Conservation Silver après reprise",
        silver["after_recovery"],
        (
                silver["before_recovery"]
                + silver["new_events"]
        ),
    )

    equal(
        "REC-06",
        "Silver",
        "Rapport expérimental",
        "Nouveaux événements après nettoyage",
        silver["new_events"],
        (
                bronze["new_events"]
                - silver["recovery_duplicates_removed"]
                - silver["recovery_watermark_dropped"]
        ),
    )

    equal(
        "REC-07",
        "Silver",
        "Rapport expérimental",
        "Doublons métier et techniques après reprise",
        (
                silver["business_duplicates"]
                + silver["technical_duplicates"]
        ),
        0,
    )

    equal(
        "REC-08",
        "Streaming",
        "Rapport expérimental",
        "Identifiant de requête préservé",
        recovery["query_id_preserved"],
        True,
    )

    equal(
        "REC-09",
        "Streaming",
        "Rapport expérimental",
        "Nouvel identifiant d'exécution",
        recovery["run_id_changed"],
        True,
    )

    # ======================================================
    # GOLD REPORT AND IDEMPOTENCE
    # ======================================================

    gold_recovery = get_gold_recovery_quality(data)

    equal(
        "GOLD-01",
        "Gold",
        "Rapport expérimental",
        "Lignes perdues après reprise",
        int(gold_recovery["lost_rows"].sum()),
        0,
    )

    initial_comparison = pipeline["gold"][
        "initial_batch_comparison"
    ]

    discrepancies = sum(
        table["missing_or_different"]
        + table["unexpected_or_different"]

        for table in initial_comparison.values()
    )

    equal(
        "GOLD-02",
        "Gold",
        "Rapport expérimental",
        "Écarts entre batch et streaming initial",
        discrepancies,
        0,
    )

    idempotence = pipeline["idempotence"]

    equal(
        "IDE-01",
        "Bronze",
        "Rapport expérimental",
        "Bronze inchangé au redémarrage",
        idempotence["bronze_unchanged"],
        True,
    )

    equal(
        "IDE-02",
        "Silver",
        "Rapport expérimental",
        "Silver inchangé au redémarrage",
        idempotence["silver_unchanged"],
        True,
    )

    equal(
        "IDE-03",
        "Gold",
        "Rapport expérimental",
        "Tables Gold sans modification inattendue",
        int(gold_recovery["idempotent"].sum()),
        len(GOLD_TABLES),
    )

    equal(
        "IDE-04",
        "Streaming",
        "Rapport expérimental",
        "Statut du test d'idempotence",
        idempotence["status"],
        "SUCCESS",
    )

    # ======================================================
    # CURRENT GOLD QUALITY
    # ======================================================

    current_gold = get_current_gold_quality(data)

    for row in current_gold.itertuples(index=False):

        equal(
            f"LIVE-{row.table}-01",
            "Gold",
            "Lecture MinIO",
            f"{row.table} : clés dupliquées",
            row.duplicate_keys,
            0,
        )

        equal(
            f"LIVE-{row.table}-02",
            "Gold",
            "Lecture MinIO",
            f"{row.table} : clés manquantes",
            row.missing_keys,
            0,
        )

        equal(
            f"LIVE-{row.table}-03",
            "Gold",
            "Lecture MinIO",
            f"{row.table} : fenêtres invalides",
            row.invalid_windows,
            0,
        )

    sliding = data["gold"]["Sliding"]

    rate_columns = [
        "fault_rate_pct",
        "cancellation_rate_pct",
    ]

    rates = sliding[rate_columns].apply(
        pd.to_numeric,
        errors="coerce",
    )

    invalid_rates = int(
        (
                rates.isna()
                | (rates < 0)
                | (rates > 100)
        ).any(axis=1).sum()
    )

    equal(
        "LIVE-04",
        "Gold",
        "Lecture MinIO",
        "Taux Sliding hors intervalle valide",
        invalid_rates,
        0,
    )

    # ======================================================
    # GRAPH INTEGRITY
    # ======================================================

    vertices = data["vertices"]
    edges = data["edges"]

    vertex_ids = set(vertices["id"])

    equal(
        "GR-01",
        "Gold",
        "Lecture MinIO",
        "Sommets du graphe",
        len(vertex_ids),
        len(station_set),
    )

    equal(
        "GR-02",
        "Gold",
        "Lecture MinIO",
        "Écart entre sommets et référentiel",
        len(
            vertex_ids.symmetric_difference(
                station_set
            )
        ),
        0,
    )

    orphan_edges = int(
        (
                ~edges["src"].isin(vertex_ids)
                | ~edges["dst"].isin(vertex_ids)
        ).sum()
    )

    equal(
        "GR-03",
        "Gold",
        "Lecture MinIO",
        "Arêtes orphelines",
        orphan_edges,
        0,
    )

    equal(
        "GR-04",
        "Gold",
        "Lecture MinIO",
        "Boucles dans le graphe filtré",
        int(
            (edges["src"] == edges["dst"]).sum()
        ),
        0,
    )

    self_loop_trips = int(
        (
                completed["start_station"]
                == completed["end_station"]
        ).sum()
    )

    equal(
        "GR-05",
        "Gold",
        "Lecture MinIO",
        "Conservation des trajets du graphe",
        int(edges["trip_count"].sum())
        + self_loop_trips,
        len(completed),
        )

    equal(
        "GR-06",
        "Gold",
        "Lecture MinIO",
        "Divergences GraphFrames et GraphX",
        metrics["graph_metric_mismatches"],
        0,
    )

    return pd.DataFrame(checks)


# ==========================================================
# QUALITY SUMMARY
# ==========================================================

def calculate_quality_summary(checks):

    passed = int(
        (checks["status"] == "PASS").sum()
    )

    failed = int(
        (checks["status"] == "FAIL").sum()
    )

    warnings = int(
        (checks["status"] == "WARN").sum()
    )

    evaluated = passed + failed

    return {
        "total_checks": len(checks),
        "passed": passed,
        "failed": failed,
        "warnings": warnings,

        "conformity_pct": (
            round(passed / evaluated * 100, 2)
            if evaluated > 0
            else None
        ),

        "status": (
            "FAIL"
            if failed > 0
            else "PASS_WITH_WARNINGS"
            if warnings > 0
            else "PASS"
        ),
    }


def filter_quality_checks(
        checks,
        layer=None,
        status=None,
        scope=None,
):

    result = checks.copy()

    if layer is not None:

        result = result[
            result["layer"] == layer
            ]

    if status is not None:

        result = result[
            result["status"] == status
            ]

    if scope is not None:

        result = result[
            result["scope"] == scope
            ]

    return result.reset_index(drop=True)


def export_quality_csv(checks):

    return checks.to_csv(
        index=False
    ).encode("utf-8-sig")
