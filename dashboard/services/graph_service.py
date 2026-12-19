
import pandas as pd

from dashboard.services.parquet_service import read_parquet


# ============================================================
# DATA LAKE PATHS
# ============================================================

GRAPH_INPUT = "gold/graph_input"
GRAPHFRAMES_ROOT = "gold/graph_analysis"
GRAPHX_ROOT = "gold/graphx_analysis"

GRAPHFRAMES_DATASETS = [
    "station_metrics",
    "city_statistics",
    "global_edges",
    "period_edges",
    "self_loops",
    "corridors",
    "top_city_corridors",
    "reciprocal_pairs",
    "city_reciprocity",
    "directed_triangles",
    "city_triangles",
    "period_balance",
    "rebalancing_candidates",
    "rebalancing_recommendations",
    "rebalancing_coverage",
    "top_city_pagerank",
]

GRAPHX_DATASETS = [
    "degrees",
    "pagerank",
    "connected_components",
    "shortest_paths",
    "comparison",
    "benchmark",
]


# ============================================================
# DATA LOADING
# ============================================================

def load_graph_partition(engine, name):

    if engine == "graphframes":

        root = GRAPHFRAMES_ROOT
        allowed = GRAPHFRAMES_DATASETS

    elif engine == "graphx":

        root = GRAPHX_ROOT
        allowed = GRAPHX_DATASETS

    else:

        raise ValueError(
            f"Graph engine inconnu : {engine}"
        )

    if name not in allowed:

        raise ValueError(
            f"Dataset inconnu : {name}"
        )

    return read_parquet(
        f"{root}/result={name}"
    ).copy()


def load_graph_data():

    data = {
        "vertices": read_parquet(
            f"{GRAPH_INPUT}/vertices"
        ),
        "edges": read_parquet(
            f"{GRAPH_INPUT}/edges"
        ),
    }

    for name in GRAPHFRAMES_DATASETS:

        data[f"gf_{name}"] = (
            load_graph_partition(
                "graphframes",
                name,
            )
        )

    for name in GRAPHX_DATASETS:

        data[f"gx_{name}"] = (
            load_graph_partition(
                "graphx",
                name,
            )
        )

    return data


# ============================================================
# GEOGRAPHICAL FILTER
# ============================================================

def filter_graph_city(df, city=None):

    if city is None or city == "Toutes les villes":

        return df.copy()

    if "city" not in df.columns:

        raise ValueError(
            "Le dataset ne contient pas la dimension ville."
        )

    return df.loc[
        df["city"] == city
        ].copy()


def filter_graph_data(data, city=None):

    result = {}

    for name, df in data.items():

        if "city" in df.columns:

            result[name] = filter_graph_city(
                df,
                city=city,
            )

        else:

            # Benchmarks are global measurements.
            result[name] = df.copy()

    return result


# ============================================================
# GRAPH KPI
# ============================================================

def calculate_graph_kpis(data):

    vertices = data["vertices"]
    edges = data["edges"]
    loops = data["gf_self_loops"]
    components = data["gx_connected_components"]

    return {
        "vertices": len(vertices),
        "edges": len(edges),
        "weighted_trips": int(
            edges["trip_count"].sum()
        ),
        "self_loop_trips": int(
            loops["trip_count"].sum()
        ),
        "self_loop_stations": int(
            loops["id"].nunique()
        ),
        "reciprocal_pairs": len(
            data["gf_reciprocal_pairs"]
        ),
        "directed_triangles": len(
            data["gf_directed_triangles"]
        ),
        "frequent_corridors": len(
            data["gf_corridors"]
        ),
        "connected_components": int(
            components["component_id"].nunique()
        ),
        "cities": int(
            vertices["city"].nunique()
        ),
    }


# ============================================================
# NETWORK VISUALIZATION DATA
# ============================================================

def prepare_network(
        data,
        city,
        max_edges=100,
        min_trips=1,
        period=None,
):

    if max_edges < 1 or min_trips < 1:

        raise ValueError(
            "Les seuils doivent être positifs."
        )

    vertices = filter_graph_city(
        data["vertices"],
        city=city,
    )

    metrics = filter_graph_city(
        data["gf_station_metrics"],
        city=city,
    )

    metric_columns = [
        "id",
        "pagerank",
        "inDegree",
        "outDegree",
        "degree",
        "arrivals",
        "departures",
        "weighted_degree",
        "net_balance",
    ]

    nodes = vertices.merge(
        metrics[metric_columns],
        on="id",
        how="left",
        validate="one_to_one",
    )

    if period is None or period == "Toutes les périodes":

        edges = filter_graph_city(
            data["edges"],
            city=city,
        )

    else:

        edges = filter_graph_city(
            data["gf_period_edges"],
            city=city,
        )

        edges = edges.loc[
            edges["period"] == period
            ].copy()

    ids = set(nodes["id"])

    edges = edges.loc[
        edges["src"].isin(ids)
        & edges["dst"].isin(ids)
        & edges["trip_count"].ge(min_trips)
        ]

    edges = (
        edges.sort_values(
            ["trip_count", "src", "dst"],
            ascending=[False, True, True],
        )
        .head(max_edges)
        .copy()
    )

    positions = nodes.set_index("id")

    for endpoint in ["src", "dst"]:

        for field in [
            "latitude",
            "longitude",
            "name",
        ]:

            edges[f"{endpoint}_{field}"] = (
                edges[endpoint].map(
                    positions[field]
                )
            )

    return nodes, edges


# ============================================================
# DEGREE AND PAGERANK ANALYTICS
# ============================================================

def top_stations_by_metric(
        df,
        metric="pagerank",
        limit=10,
        ascending=False,
):

    return df.sort_values(
        [metric, "id"],
        ascending=[ascending, True],
    ).head(limit)


# ============================================================
# MOTIF ANALYTICS
# ============================================================

def top_corridors(df, limit=10):

    return df.sort_values(
        ["trip_count", "src", "dst"],
        ascending=[False, True, True],
    ).head(limit)


def top_reciprocal_pairs(df, limit=10):

    return df.sort_values(
        [
            "total_trips",
            "station_a",
            "station_b",
        ],
        ascending=[False, True, True],
    ).head(limit)


def top_directed_triangles(df, limit=10):

    return df.sort_values(
        [
            "cycle_strength",
            "total_trips",
            "station_a",
            "station_b",
            "station_c",
        ],
        ascending=[
            False,
            False,
            True,
            True,
            True,
        ],
    ).head(limit)


# ============================================================
# CONNECTED COMPONENTS
# ============================================================

def component_statistics(df):

    return (
        df.groupby(
            ["city", "component_id"],
            as_index=False,
        )
        .agg(
            station_count=("id", "size"),
            total_capacity=("capacity", "sum"),
            average_pagerank=("pagerank", "mean"),
        )
        .sort_values(
            "station_count",
            ascending=False,
        )
    )


# ============================================================
# SHORTEST PATHS
# ============================================================

def filter_shortest_paths(
        df,
        city=None,
        landmark=None,
        same_city_only=True,
        reachable_only=False,
):

    result = df.copy()

    if city is not None and city != "Toutes les villes":

        result = result.loc[
            result["origin_city"] == city
            ]

    if landmark is not None:

        result = result.loc[
            result["landmark_station"] == landmark
            ]

    if same_city_only:

        result = result.loc[
            result["same_city"]
        ]

    if reachable_only:

        result = result.loc[
            result["reachable"]
        ]

    return result.copy()


def calculate_shortest_path_kpis(df):

    same_city = df.loc[
        df["same_city"]
    ]

    reachable = df.loc[
        df["reachable"]
    ]

    reachable_same_city = int(
        same_city["reachable"].sum()
    )

    return {
        "evaluated_pairs": len(df),
        "reachable_pairs": len(reachable),
        "unreachable_pairs": (
                len(df) - len(reachable)
        ),
        "same_city_pairs": len(same_city),
        "reachable_same_city": reachable_same_city,
        "reachable_cross_city": int(
            (
                    df["reachable"]
                    & ~df["same_city"]
            ).sum()
        ),
        "same_city_accessibility_pct": (
            round(
                reachable_same_city
                / len(same_city)
                * 100,
                2,
                )
            if not same_city.empty
            else 0.0
        ),
        "average_distance_hops": (
            round(
                float(
                    reachable["distance_hops"].mean()
                ),
                2,
            )
            if not reachable.empty
            else 0.0
        ),
    }


def landmark_accessibility(df):

    same_city = df.loc[
        df["same_city"]
    ]

    result = (
        same_city.groupby(
            [
                "landmark_station",
                "landmark_name",
                "landmark_city",
            ],
            as_index=False,
        )
        .agg(
            evaluated_pairs=(
                "origin_station",
                "size",
            ),
            reachable_pairs=(
                "reachable",
                "sum",
            ),
        )
    )

    result["accessibility_pct"] = (
            result["reachable_pairs"]
            / result["evaluated_pairs"]
            * 100
    ).round(2)

    return result


# ============================================================
# GRAPHFRAMES / GRAPHX COMPARISON
# ============================================================

COMPARISON_METRICS = [
    "inDegree",
    "outDegree",
    "degree",
    "arrivals",
    "departures",
    "net_balance",
    "pagerank",
]


def calculate_comparison_kpis(df):

    present = df["present_gx"] & df["present_gf"]

    compared = int(present.sum())

    mismatches = int(
        df["mismatch_count"].sum()
    )

    failed = int(
        df["comparison_status"].ne("PASS").sum()
    )

    passed = int(
        df["comparison_status"].eq("PASS").sum()
    )

    return {
        "compared_stations": compared,
        "metrics_per_station": len(
            COMPARISON_METRICS
        ),
        "total_metric_checks": (
                compared * len(COMPARISON_METRICS)
        ),
        "metric_mismatches": mismatches,
        "failed_stations": failed,
        "passed_stations": passed,
        "station_match_pct": (
            round(passed / len(df) * 100, 2)
            if not df.empty
            else 0.0
        ),
        "max_pagerank_difference": (
            float(
                df["pagerank_difference"].abs().max()
            )
            if not df.empty
            else 0.0
        ),
    }
