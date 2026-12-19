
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


def main():

    print("=" * 70)
    print("PEDALI - DATA QUALITY TESTS")
    print("=" * 70)

    data = load_quality_data()

    metrics = calculate_quality_kpis(data)

    checks = build_quality_checks(data)

    summary = calculate_quality_summary(checks)

    offsets = get_kafka_offset_quality(data)

    recovery = get_recovery_quality(data)

    gold_recovery = get_gold_recovery_quality(data)

    gold_current = get_current_gold_quality(data)

    statuses = checks.set_index(
        "control_id"
    )["status"]

    tests = []

    def passed(*control_ids):

        return all(
            statuses.get(control_id) == "PASS"
            for control_id in control_ids
        )

    def check(name, condition):

        assert condition, f"[FAIL] {name}"

        tests.append(name)

        print(f"[PASS] {name}")


    # 1. Report access

    check(
        "All quality source reports",
        len(data["reports"]) == 6,
        )


    # 2. Raw source access

    check(
        "Historical source availability",
        metrics["raw_events"] == 50000
        and metrics["stations"] == 400,
        )


    # 3. Raw duplicates

    check(
        "Historical duplicate validation",
        metrics["raw_duplicates"] == 976
        and passed("RAW-01", "RAW-02", "RAW-04"),
        )


    # 4. Historical Silver

    check(
        "Historical Silver integrity",
        metrics["clean_historical_events"] == 49024
        and metrics["historical_duplicates"] == 0
        and passed(
            "HIS-01",
            "HIS-02",
            "HIS-03",
            "HIS-07",
            "HIS-08",
        ),
        )


    # 5. Business KPI consistency

    check(
        "Historical business KPI consistency",
        metrics["historical_completed_trips"] == 15115
        and metrics["historical_revenue_mad"] == 294120.35
        and passed(
            "HIS-04",
            "HIS-05",
            "HIS-06",
        ),
        )


    # 6. Station reference integrity

    check(
        "Station referential integrity",
        passed(
            "REF-01",
            "REF-02",
            "REF-03",
            "REF-04",
        ),
    )


    # 7. Current streaming quality

    check(
        "Streaming Silver integrity",
        metrics["streaming_business_duplicates"] == 0
        and metrics["streaming_technical_duplicates"] == 0
        and passed(
            "STR-01",
            "STR-02",
            "STR-03",
            "STR-04",
        ),
        )


    # 8. Kafka offsets

    check(
        "Kafka offset continuity",
        len(offsets) == 3
        and offsets["total_events"].sum() == 2400
        and offsets["missing_offsets"].sum() == 0
        and passed(
            "KAF-01",
            "KAF-02",
            "KAF-03",
        ),
        )


    # 9. Watermark analysis

    check(
        "Watermark quality metrics",
        metrics["historical_late_events"] == 52
        and metrics["watermark_dropped_rows"] == 38
        and metrics["watermark_drop_rate_pct"] == 1.58
        and passed("WAT-01"),
        )


    # 10. Bronze recovery

    check(
        "Bronze checkpoint recovery",
        metrics["recovered_kafka_events"] == 3600
        and passed(
            "REC-01",
            "REC-02",
            "REC-03",
            "REC-04",
        ),
        )


    # 11. Silver recovery

    check(
        "Silver recovery consistency",
        metrics["recovery_duplicates_removed"] == 71
        and passed(
            "REC-05",
            "REC-06",
            "REC-07",
        ),
        )


    # 12. Query identity

    check(
        "Streaming query recovery identity",
        passed(
            "REC-08",
            "REC-09",
        ),
    )


    # 13. Gold recovery

    check(
        "Gold recovery and batch equivalence",
        len(gold_recovery) == 3
        and gold_recovery["lost_rows"].sum() == 0
        and passed(
            "GOLD-01",
            "GOLD-02",
        ),
        )


    # 14. Idempotence

    check(
        "Pipeline restart idempotence",
        gold_recovery["idempotent"].all()
        and passed(
            "IDE-01",
            "IDE-02",
            "IDE-03",
            "IDE-04",
        ),
        )


    # 15. Current Gold quality

    check(
        "Current Gold Delta table integrity",
        len(gold_current) == 3
        and gold_current["duplicate_keys"].sum() == 0
        and gold_current["missing_keys"].sum() == 0
        and gold_current["invalid_windows"].sum() == 0
        and passed("LIVE-04"),
        )


    # 16. Graph quality

    check(
        "Graph data integrity",
        metrics["graph_vertices"] == 400
        and metrics["graph_edges"] == 10791
        and metrics["graph_metric_mismatches"] == 0
        and passed(
            "GR-01",
            "GR-02",
            "GR-03",
            "GR-04",
            "GR-05",
            "GR-06",
        ),
        )


    # 17. Quality assessment

    warnings = filter_quality_checks(
        checks,
        status="WARN",
    )

    check(
        "Quality assessment and expected warnings",
        summary["failed"] == 0
        and summary["warnings"] == 2
        and summary["conformity_pct"] == 100.0
        and summary["status"] == "PASS_WITH_WARNINGS"
        and set(warnings["control_id"]) == {
            "RAW-03",
            "WAT-02",
        }
        and not checks["control_id"].duplicated().any(),
        )


    # 18. CSV export

    csv = export_quality_csv(checks)

    check(
        "Quality controls CSV export",
        isinstance(csv, bytes)
        and len(csv) > 0,
        )


    # ======================================================
    # FINAL REPORT
    # ======================================================

    print("\nGLOBAL DATA QUALITY KPI")

    for key, value in metrics.items():

        print(f"{key:40s} : {value}")

    print("\nKAFKA OFFSET QUALITY")

    print(offsets.to_string(index=False))

    print("\nPIPELINE RECOVERY")

    print(recovery.to_string(index=False))

    print("\nGOLD RECOVERY")

    print(gold_recovery.to_string(index=False))

    print("\nCURRENT GOLD QUALITY")

    print(gold_current.to_string(index=False))

    print("\nQUALITY CONTROL SUMMARY")

    for key, value in summary.items():

        print(f"{key:40s} : {value}")

    print("\nEXPECTED QUALITY WARNINGS")

    print(
        warnings[
            [
                "control_id",
                "layer",
                "control",
                "observed",
                "status",
            ]
        ].to_string(index=False)
    )

    print("\n" + "=" * 70)
    print("FINAL DATA QUALITY REPORT")
    print("=" * 70)

    print(f"Tests passed : {len(tests)}/18")

    print("DATA QUALITY SERVICE : SUCCESS")

    print("=" * 70)


if __name__ == "__main__":
    main()
