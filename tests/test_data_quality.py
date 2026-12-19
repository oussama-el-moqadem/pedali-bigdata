
import json

from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path


# ==========================================
# CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

STATIONS_FILE = PROJECT_ROOT / "data" / "stations.json"

HISTORY_FILE = (
        PROJECT_ROOT
        / "data"
        / "generated"
        / "trips_history.jsonl"
)

EXPECTED_FIELDS = {
    "trip_id",
    "user_id",
    "vehicle_id",
    "vehicle_type",
    "start_station",
    "end_station",
    "city",
    "status",
    "duration_s",
    "distance_km",
    "battery_pct",
    "price_mad",
    "event_time"
}

VALID_STATUSES = {
    "RESERVED",
    "UNLOCKED",
    "ENDED",
    "CANCELLED",
    "FAULT_REPORTED"
}

VALID_VEHICLE_TYPES = {
    "BIKE",
    "EBIKE",
    "SCOOTER"
}

ENDED_FIELDS = [
    "end_station",
    "duration_s",
    "distance_km",
    "price_mad"
]


# ==========================================
# UTILITIES
# ==========================================

def load_jsonl(path):

    with path.open(encoding="utf-8") as file:

        return [
            json.loads(line)
            for line in file
            if line.strip()
        ]


def parse_time(value):

    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def require(condition, message):

    if not condition:
        raise AssertionError(message)


def success(message):

    print(f"[PASS] {message}")


# ==========================================
# TEST 1 : VOLUME
# ==========================================

def test_volume(stations, events):

    require(
        len(stations) == 400,
        "Nombre de stations incorrect"
    )

    require(
        len(events) == 50000,
        "Nombre d'evenements incorrect"
    )

    require(
        len({s["station_id"] for s in stations}) == 400,
        "Identifiants de stations dupliques"
    )

    success("400 stations et 50000 evenements")


# ==========================================
# TEST 2 : SCHEMA
# ==========================================

def test_schema(events):

    for index, event in enumerate(events, start=1):

        require(
            set(event.keys()) == EXPECTED_FIELDS,
            f"Schema invalide - ligne {index}"
        )

        required_strings = [
            "trip_id",
            "user_id",
            "vehicle_id",
            "vehicle_type",
            "start_station",
            "city",
            "status",
            "event_time"
        ]

        for field in required_strings:

            require(
                isinstance(event[field], str)
                and bool(event[field].strip()),
                f"Champ invalide : {field}, ligne {index}"
            )

        require(
            event["status"] in VALID_STATUSES,
            f"Statut invalide - ligne {index}"
        )

        require(
            event["vehicle_type"] in VALID_VEHICLE_TYPES,
            f"Type de vehicule invalide - ligne {index}"
        )

    require(
        {e["status"] for e in events} == VALID_STATUSES,
        "Certains statuts sont absents"
    )

    success("Schema JSON et statuts valides")


# ==========================================
# TEST 3 : INTEGRITE REFERENTIELLE
# ==========================================

def test_references(stations_by_id, events):

    for event in events:

        start = event["start_station"]

        require(
            start in stations_by_id,
            f"Station de depart inconnue : {start}"
        )

        require(
            stations_by_id[start]["city"] == event["city"],
            "Ville incoherente avec la station de depart"
        )

        end = event["end_station"]

        if end is not None:

            require(
                end in stations_by_id,
                f"Station d'arrivee inconnue : {end}"
            )

            require(
                stations_by_id[end]["city"] == event["city"],
                "Ville incoherente avec la station d'arrivee"
            )

    success("Aucune station orpheline")


# ==========================================
# TEST 4 : REGLES METIER
# ==========================================

def test_business_rules(events):

    for event in events:

        trip_id = event["trip_id"]

        if event["status"] == "ENDED":

            for field in ENDED_FIELDS:

                require(
                    event[field] is not None,
                    f"{trip_id} : {field} manquant"
                )

            require(
                type(event["duration_s"]) is int
                and event["duration_s"] > 0,
                f"Duree invalide : {trip_id}"
            )

            for field in ["distance_km", "price_mad"]:

                require(
                    type(event[field]) in (int, float)
                    and event[field] > 0,
                    f"Valeur invalide : {field}"
                )

        else:

            for field in ENDED_FIELDS:

                require(
                    event[field] is None,
                    f"{trip_id} : {field} doit etre null"
                )

        if event["vehicle_type"] == "BIKE":

            require(
                event["battery_pct"] is None,
                "Un velo classique ne doit pas avoir de batterie"
            )

        else:

            battery = event["battery_pct"]

            require(
                type(battery) is int
                and 0 <= battery <= 100,
                "Niveau de batterie invalide"
            )

    success("Toutes les regles metier sont respectees")


# ==========================================
# TEST 5 : DOUBLONS
# ==========================================

def test_duplicates(events):

    unique = {}

    for event in events:

        key = (
            event["trip_id"],
            event["status"]
        )

        if key in unique:

            require(
                unique[key] == event,
                f"Doublon avec contenu different : {key}"
            )

        else:

            unique[key] = event

    duplicates = len(events) - len(unique)

    duplicate_rate = duplicates / len(events)

    require(
        0.01 <= duplicate_rate <= 0.03,
        "Taux de doublons hors tolerance"
    )

    print(f"    Doublons : {duplicates}")
    print(f"    Taux : {duplicate_rate:.2%}")
    print(f"    Evenements uniques : {len(unique)}")

    success("Taux de doublons conforme")

    return list(unique.values())


# ==========================================
# TEST 6 : COHERENCE DES TRAJETS
# ==========================================

def test_lifecycle(unique_events):

    trips = defaultdict(dict)

    for event in unique_events:

        trips[event["trip_id"]][event["status"]] = event

    stable_fields = [
        "user_id",
        "vehicle_id",
        "vehicle_type",
        "city",
        "start_station"
    ]

    for trip_id, states in trips.items():

        first = next(iter(states.values()))

        for event in states.values():

            for field in stable_fields:

                require(
                    event[field] == first[field],
                    f"{trip_id} : {field} incoherent"
                )

        require(
            not (
                    "CANCELLED" in states
                    and "ENDED" in states
            ),
            f"Trajet annule et termine : {trip_id}"
        )

        require(
            not (
                    "CANCELLED" in states
                    and "UNLOCKED" in states
            ),
            f"Trajet annule apres deverrouillage : {trip_id}"
        )

        if "UNLOCKED" in states and "ENDED" in states:

            start = parse_time(
                states["UNLOCKED"]["event_time"]
            )

            end = parse_time(
                states["ENDED"]["event_time"]
            )

            duration = (end - start).total_seconds()

            require(
                duration == states["ENDED"]["duration_s"],
                f"Duree incoherente : {trip_id}"
            )

        ordered_statuses = [
            "RESERVED",
            "UNLOCKED",
            "FAULT_REPORTED",
            "ENDED"
        ]

        timestamps = [
            parse_time(states[status]["event_time"])
            for status in ordered_statuses
            if status in states
        ]

        require(
            timestamps == sorted(timestamps),
            f"Chronologie metier invalide : {trip_id}"
        )

        if "RESERVED" in states and "CANCELLED" in states:

            require(
                parse_time(states["CANCELLED"]["event_time"])
                >= parse_time(states["RESERVED"]["event_time"]),
                f"Annulation avant reservation : {trip_id}"
            )

    print(f"    Trajets distincts : {len(trips)}")

    success("Cycles de vie coherents")

    return trips


# ==========================================
# TEST 7 : EVENEMENTS DESORDONNES
# ==========================================

def test_temporal_disorder(events):

    max_seen = None
    out_of_order = 0
    max_disorder = 0
    beyond_10min = 0

    for event in events:

        current = parse_time(event["event_time"])

        require(
            current.utcoffset() is not None
            and current.utcoffset().total_seconds() == 0,
            "Timestamp non UTC"
        )

        if max_seen is not None and current < max_seen:

            disorder = (
                    max_seen - current
            ).total_seconds()

            out_of_order += 1

            max_disorder = max(
                max_disorder,
                disorder
            )

            if disorder > 600:
                beyond_10min += 1

        if max_seen is None or current > max_seen:

            max_seen = current

    require(
        out_of_order > 0,
        "Aucun evenement desordonne detecte"
    )

    require(
        max_disorder <= 900,
        "Desordre temporel superieur a 15 minutes"
    )

    print(f"    Evenements desordonnes : {out_of_order}")
    print(f"    Desordre maximal : {max_disorder:.0f} s")
    print(f"    Desordre > 10 min : {beyond_10min}")

    success("Simulation du desordre temporel valide")


# ==========================================
# TEST 8 : STATION DEFICITAIRE
# ==========================================

def test_deficit_station(ended_events):

    station_id = "S-CAS-002"

    departures = sum(
        e["start_station"] == station_id
        for e in ended_events
    )

    arrivals = sum(
        e["end_station"] == station_id
        for e in ended_events
    )

    net_balance = arrivals - departures

    require(
        departures > 0 and arrivals == 0,
        "Scenario de station deficitaire absent"
    )

    print(f"    Station : {station_id}")
    print(f"    Departs : {departures}")
    print(f"    Arrivees : {arrivals}")
    print(f"    Solde net : {net_balance}")

    success("Station deficitaire detectee")


# ==========================================
# TEST 9 : BOUCLE TOURISTIQUE
# ==========================================

def test_tourist_loop(ended_events):

    routes = Counter(
        (
            e["start_station"],
            e["end_station"]
        )
        for e in ended_events
    )

    loop = [
        ("S-MAR-004", "S-MAR-005"),
        ("S-MAR-005", "S-MAR-006"),
        ("S-MAR-006", "S-MAR-004")
    ]

    for source, destination in loop:

        count = routes[(source, destination)]

        require(
            count > 0,
            f"Arete touristique manquante : {source}"
        )

        print(
            f"    {source} -> {destination} : "
            f"{count} trajets"
        )

    success("Boucle touristique detectee")


# ==========================================
# TEST 10 : PANNES REPETITIVES
# ==========================================

def test_fault_vehicle(unique_events):

    faults = Counter(
        e["vehicle_id"]
        for e in unique_events
        if e["status"] == "FAULT_REPORTED"
    )

    vehicle = "V-EB-FAULT-001"

    require(
        faults[vehicle] > 1,
        "Scenario de panne repetitive absent"
    )

    print(f"    Vehicule : {vehicle}")
    print(f"    Pannes : {faults[vehicle]}")

    success("Vehicule en panne repetitive detecte")


# ==========================================
# TEST 11 : FLUX PENDULAIRES
# ==========================================

def test_commuting_flows(
        trips,
        stations_by_id
):

    morning = 0
    evening = 0

    morning_reverse = 0
    evening_reverse = 0

    for states in trips.values():

        if "ENDED" not in states:
            continue

        if "RESERVED" not in states:
            continue

        event = states["ENDED"]

        hour = parse_time(
            states["RESERVED"]["event_time"]
        ).hour

        source_zone = stations_by_id[
            event["start_station"]
        ]["zone_type"]

        destination_zone = stations_by_id[
            event["end_station"]
        ]["zone_type"]

        forward = (
                source_zone == "residentiel"
                and destination_zone == "centre_affaires"
        )

        reverse = (
                source_zone == "centre_affaires"
                and destination_zone == "residentiel"
        )

        if 7 <= hour < 10:

            morning += int(forward)
            morning_reverse += int(reverse)

        if 17 <= hour < 20:

            evening += int(reverse)
            evening_reverse += int(forward)

    require(
        morning > morning_reverse,
        "Flux pendulaire du matin non significatif"
    )

    require(
        evening > evening_reverse,
        "Flux pendulaire du soir non significatif"
    )

    print(f"    Matin - Residentiel vers affaires : {morning}")
    print(f"    Matin - Sens inverse : {morning_reverse}")
    print(f"    Soir - Affaires vers residentiel : {evening}")
    print(f"    Soir - Sens inverse : {evening_reverse}")

    success("Flux pendulaires detectes")


# ==========================================
# MAIN
# ==========================================

def main():

    print("=" * 60)
    print("PEDALI - DATA QUALITY TESTS")
    print("=" * 60)

    stations = load_jsonl(STATIONS_FILE)
    events = load_jsonl(HISTORY_FILE)

    stations_by_id = {
        s["station_id"]: s
        for s in stations
    }

    test_volume(stations, events)

    test_schema(events)

    test_references(stations_by_id, events)

    test_business_rules(events)

    unique_events = test_duplicates(events)

    trips = test_lifecycle(unique_events)

    test_temporal_disorder(events)

    ended_events = [
        e for e in unique_events
        if e["status"] == "ENDED"
    ]

    test_deficit_station(ended_events)

    test_tourist_loop(ended_events)

    test_fault_vehicle(unique_events)

    test_commuting_flows(trips, stations_by_id)

    print("\n" + "=" * 60)
    print("FINAL DATA QUALITY REPORT")
    print("=" * 60)

    print("Tests passed : 11/11")
    print("Total events :", len(events))
    print("Unique events :", len(unique_events))
    print("Unique trips :", len(trips))
    print("Completed trips :", len(ended_events))

    print(
        "Total revenue MAD :",
        round(
            sum(e["price_mad"] for e in ended_events),
            2
        )
    )

    print("DATA QUALITY : SUCCESS")
    print("=" * 60)


if __name__ == "__main__":

    main()
