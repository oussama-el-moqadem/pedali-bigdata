
import numpy as np
import pandas as pd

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


def main():

    print("=" * 70)
    print("PEDALI - GRAPH ANALYTICS TESTS")
    print("=" * 70)

    data = load_graph_data()

    vertices = data["vertices"]
    edges = data["edges"]
    metrics = data["gf_station_metrics"]
    kpis = calculate_graph_kpis(data)

    expected_datasets = {
        "vertices": 400,
        "edges": 10791,
        "gf_station_metrics": 400,
        "gf_city_statistics": 4,
        "gf_global_edges": 10791,
        "gf_period_edges": 11781,
        "gf_self_loops": 205,
        "gf_corridors": 5,
        "gf_top_city_corridors": 20,
        "gf_reciprocal_pairs": 1729,
        "gf_city_reciprocity": 4,
        "gf_directed_triangles": 32801,
        "gf_city_triangles": 4,
        "gf_period_balance": 1200,
        "gf_rebalancing_candidates": 1200,
        "gf_rebalancing_recommendations": 8,
        "gf_rebalancing_coverage": 12,
        "gf_top_city_pagerank": 20,
        "gx_degrees": 400,
        "gx_pagerank": 400,
        "gx_connected_components": 400,
        "gx_shortest_paths": 2800,
        "gx_comparison": 400,
        "gx_benchmark": 2,
    }

    # ========================================================
    # TEST 1 - DATASET AVAILABILITY
    # ========================================================

    for name, expected in expected_datasets.items():

        assert len(data[name]) == expected, name

    print("[PASS] All 24 graph datasets")

    # ========================================================
    # TEST 2 - VERTEX INTEGRITY
    # ========================================================

    assert vertices["id"].is_unique

    assert vertices["vertex_id"].is_unique

    assert set(vertices["id"]) == set(metrics["id"])

    assert (
            vertices.groupby("city").size() == 100
    ).all()

    print("[PASS] Vertex integrity")

    # ========================================================
    # TEST 3 - EDGE INTEGRITY
    # ========================================================

    vertex_ids = set(vertices["id"])

    assert set(edges["src"]).issubset(vertex_ids)
    assert set(edges["dst"]).issubset(vertex_ids)

    assert not edges.duplicated(
        subset=["src", "dst"]
    ).any()

    assert edges["src"].ne(edges["dst"]).all()

    assert edges["trip_count"].gt(0).all()

    ids = vertices.set_index("id")["vertex_id"]

    assert edges["src"].map(ids).eq(
        edges["src_id"]
    ).all()

    assert edges["dst"].map(ids).eq(
        edges["dst_id"]
    ).all()

    cities = vertices.set_index("id")["city"]

    assert edges["src"].map(cities).eq(
        edges["city"]
    ).all()

    assert edges["dst"].map(cities).eq(
        edges["city"]
    ).all()

    print("[PASS] Edge integrity and geography")

    # ========================================================
    # TEST 4 - TRIP CONSERVATION
    # ========================================================

    assert kpis["weighted_trips"] == 14816
    assert kpis["self_loop_trips"] == 299

    assert (
            kpis["weighted_trips"]
            + kpis["self_loop_trips"]
            == 15115
    )

    print("[PASS] Trip conservation")

    # ========================================================
    # TEST 5 - GLOBAL EDGE COMPARISON
    # ========================================================

    columns = ["src", "dst", "trip_count"]

    gx_edges = (
        edges[columns]
        .sort_values(["src", "dst"])
        .reset_index(drop=True)
    )

    gf_edges = (
        data["gf_global_edges"][columns]
        .sort_values(["src", "dst"])
        .reset_index(drop=True)
    )

    pd.testing.assert_frame_equal(
        gx_edges,
        gf_edges,
        check_dtype=False,
    )

    print("[PASS] GraphFrames and GraphX edge consistency")

    # ========================================================
    # TEST 6 - DEGREES
    # ========================================================

    in_degree = edges.groupby("dst").size()
    out_degree = edges.groupby("src").size()

    arrivals = (
        edges.groupby("dst")["trip_count"].sum()
    )

    departures = (
        edges.groupby("src")["trip_count"].sum()
    )

    expected_metrics = {
        "inDegree": in_degree,
        "outDegree": out_degree,
        "arrivals": arrivals,
        "departures": departures,
    }

    for name, expected in expected_metrics.items():

        assert metrics["id"].map(
            expected
        ).fillna(0).eq(
            metrics[name]
        ).all(), name

    assert (
            metrics["inDegree"]
            + metrics["outDegree"]
    ).eq(metrics["degree"]).all()

    assert (
            metrics["arrivals"]
            + metrics["departures"]
    ).eq(metrics["weighted_degree"]).all()

    assert (
            metrics["arrivals"]
            - metrics["departures"]
    ).eq(metrics["net_balance"]).all()

    assert metrics["net_balance"].sum() == 0

    print("[PASS] Classical and weighted degrees")

    # ========================================================
    # TEST 7 - PERIOD ANALYTICS
    # ========================================================

    period_edges = data["gf_period_edges"]
    period_balance = data["gf_period_balance"]

    assert period_edges["trip_count"].sum() == 14816

    assert set(
        period_edges["period"]
    ) == {
               "matin",
               "journee",
               "soir",
           }

    assert not period_balance.duplicated(
        subset=["id", "period"]
    ).any()

    assert (
            period_balance["arrivals"]
            - period_balance["departures"]
    ).eq(
        period_balance["net_balance"]
    ).all()

    assert (
            period_balance.groupby(
                ["city", "period"]
            )["net_balance"].sum() == 0
    ).all()

    print("[PASS] Period analytics")

    # ========================================================
    # TEST 8 - RECIPROCAL MOTIFS
    # ========================================================

    reciprocal = data["gf_reciprocal_pairs"]

    assert len(reciprocal) == 1729

    assert reciprocal["a_to_b"].gt(0).all()
    assert reciprocal["b_to_a"].gt(0).all()

    assert (
            reciprocal["a_to_b"]
            + reciprocal["b_to_a"]
    ).eq(
        reciprocal["total_trips"]
    ).all()

    assert (
            data["gf_city_reciprocity"][
                "reciprocal_pairs"
            ].sum() == 1729
    )

    print("[PASS] Reciprocal motifs")

    # ========================================================
    # TEST 9 - DIRECTED TRIANGLES
    # ========================================================

    triangles = data["gf_directed_triangles"]

    cycle_columns = [
        "a_to_b",
        "b_to_c",
        "c_to_a",
    ]

    assert len(triangles) == 32801

    assert triangles[cycle_columns].gt(0).all().all()

    assert triangles[
        cycle_columns
    ].sum(axis=1).eq(
        triangles["total_trips"]
    ).all()

    assert triangles[
        cycle_columns
    ].min(axis=1).eq(
        triangles["cycle_strength"]
    ).all()

    assert (
            triangles["cycle_strength"].max() == 145
    )

    print("[PASS] Directed triangles")

    # ========================================================
    # TEST 10 - CORRIDORS
    # ========================================================

    corridors = data["gf_corridors"]

    assert len(corridors) == 5

    assert corridors["trip_count"].ge(20).all()

    assert (
        data["gf_top_city_corridors"]
        .groupby("city")
        .size()
        .eq(5)
        .all()
    )

    print("[PASS] Frequent corridors")

    # ========================================================
    # TEST 11 - PAGERANK
    # ========================================================

    pagerank = metrics[
        ["id", "pagerank"]
    ].merge(
        data["gx_pagerank"][
            ["id", "pagerank"]
        ],
        on="id",
        suffixes=("_gf", "_gx"),
        validate="one_to_one",
    )

    assert len(pagerank) == 400

    assert np.allclose(
        pagerank["pagerank_gf"],
        pagerank["pagerank_gx"],
        rtol=0,
        atol=1e-8,
    )

    top5 = top_stations_by_metric(
        metrics,
        metric="pagerank",
        limit=5,
    )

    assert top5.iloc[0]["id"] == "S-MAR-048"

    print("[PASS] PageRank consistency")

    # ========================================================
    # TEST 12 - CONNECTED COMPONENTS
    # ========================================================

    components = component_statistics(
        data["gx_connected_components"]
    )

    assert len(components) == 4

    assert (
            components["station_count"] == 100
    ).all()

    assert components["station_count"].sum() == 400

    print("[PASS] Connected components")

    # ========================================================
    # TEST 13 - SHORTEST PATHS
    # ========================================================

    paths = data["gx_shortest_paths"]

    path_kpis = calculate_shortest_path_kpis(paths)

    assert path_kpis["evaluated_pairs"] == 2800

    assert path_kpis["reachable_pairs"] == 601

    assert path_kpis["unreachable_pairs"] == 2199

    assert path_kpis["same_city_pairs"] == 700

    assert path_kpis["reachable_cross_city"] == 0

    assert path_kpis[
               "same_city_accessibility_pct"
           ] == 85.86

    assert paths.loc[
        paths["reachable"],
        "distance_hops",
    ].ge(0).all()

    assert paths["city"].eq(
        paths["origin_city"]
    ).all()

    same_city_paths = filter_shortest_paths(
        paths,
        same_city_only=True,
    )

    assert len(same_city_paths) == 700

    print("[PASS] Shortest path accessibility")

    # ========================================================
    # TEST 14 - GRAPHFRAMES / GRAPHX COMPARISON
    # ========================================================

    comparison = calculate_comparison_kpis(
        data["gx_comparison"]
    )

    assert comparison["compared_stations"] == 400

    assert comparison["total_metric_checks"] == 2800

    assert comparison["metric_mismatches"] == 0

    assert comparison["failed_stations"] == 0

    assert comparison["station_match_pct"] == 100

    assert comparison[
               "max_pagerank_difference"
           ] < 1e-8

    print("[PASS] GraphFrames and GraphX comparison")

    # ========================================================
    # TEST 15 - BENCHMARK
    # ========================================================

    benchmark = data["gx_benchmark"]

    assert set(benchmark["algorithm"]) == {
        "Degrees",
        "PageRank",
    }

    assert benchmark["runs"].eq(5).all()

    assert np.allclose(
        benchmark["graphx_speedup"],
        (
                benchmark["graphframes_median_s"]
                / benchmark["graphx_median_s"]
        ),
        atol=1e-6,
        rtol=0,
    )

    print("[PASS] Benchmark consistency")

    # ========================================================
    # TEST 16 - NETWORK VISUALIZATION
    # ========================================================

    nodes, network_edges = prepare_network(
        data,
        city="Casablanca",
        max_edges=100,
        min_trips=2,
    )

    assert len(nodes) == 100

    assert 0 < len(network_edges) <= 100

    assert nodes["pagerank"].notna().all()

    assert network_edges["trip_count"].ge(2).all()

    assert network_edges[
        [
            "src_latitude",
            "src_longitude",
            "dst_latitude",
            "dst_longitude",
        ]
    ].notna().all().all()

    print("[PASS] Network visualization data")

    # ========================================================
    # TEST 17 - CITY FILTER
    # ========================================================

    casablanca = filter_graph_data(
        data,
        city="Casablanca",
    )

    casablanca_kpis = calculate_graph_kpis(
        casablanca
    )

    assert casablanca_kpis["vertices"] == 100

    assert casablanca_kpis["edges"] == 3882

    assert casablanca_kpis["weighted_trips"] == 5951

    assert casablanca_kpis[
               "connected_components"
           ] == 1

    print("[PASS] Geographic graph filtering")

    # ========================================================
    # TEST 18 - HAY HASSANI SCENARIO
    # ========================================================

    station = metrics.loc[
        metrics["id"] == "S-CAS-002"
        ].iloc[0]

    assert station["arrivals"] == 0

    assert station["departures"] == 833

    assert station["net_balance"] == -833

    assert np.isclose(
        station["pagerank"],
        0.15,
        atol=1e-8,
    )

    print("[PASS] Hay Hassani business scenario")

    # ========================================================
    # FINAL BUSINESS REPORT
    # ========================================================

    print("\nGLOBAL GRAPH KPI")

    for name, value in kpis.items():

        print(f"{name:35} : {value}")

    print("\nTOP 5 PAGERANK")

    print(
        top5[
            ["id", "name", "city", "pagerank"]
        ].to_string(index=False)
    )

    print("\nTOP CORRIDORS")

    print(
        top_corridors(corridors, limit=5)
        [["src", "dst", "city", "trip_count"]]
        .to_string(index=False)
    )

    print("\nTOP RECIPROCAL PAIRS")

    print(
        top_reciprocal_pairs(
            reciprocal,
            limit=5,
        )[
            [
                "station_a",
                "station_b",
                "total_trips",
                "city",
            ]
        ].to_string(index=False)
    )

    print("\nTOP DIRECTED TRIANGLES")

    print(
        top_directed_triangles(
            triangles,
            limit=5,
        )[
            [
                "station_a",
                "station_b",
                "station_c",
                "total_trips",
                "cycle_strength",
            ]
        ].to_string(index=False)
    )

    print("\nCONNECTED COMPONENTS")

    print(components.to_string(index=False))

    print("\nSHORTEST PATH KPI")

    for name, value in path_kpis.items():

        print(f"{name:35} : {value}")

    print("\nLANDMARK ACCESSIBILITY")

    print(
        landmark_accessibility(paths)
        .to_string(index=False)
    )

    print("\nGRAPHFRAMES / GRAPHX COMPARISON")

    for name, value in comparison.items():

        print(f"{name:35} : {value}")

    print("\nBENCHMARK")

    print(
        benchmark[
            [
                "algorithm",
                "graphframes_median_s",
                "graphx_median_s",
                "graphx_speedup",
                "winner",
            ]
        ].to_string(index=False)
    )

    print("\nNETWORK VISUALIZATION")
    print("City :", "Casablanca")
    print("Nodes :", len(nodes))
    print("Displayed edges :", len(network_edges))

    print("\n" + "=" * 70)
    print("FINAL GRAPH ANALYTICS REPORT")
    print("=" * 70)
    print("Tests passed : 18/18")
    print("GRAPH ANALYTICS SERVICE : SUCCESS")
    print("=" * 70)


if __name__ == "__main__":

    main()
