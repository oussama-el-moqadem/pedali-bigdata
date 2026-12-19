
import argparse
import heapq
import itertools
import json
import os
import random
import time
import uuid

from collections import Counter
from datetime import datetime, timezone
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

SEED = 42

LATE_PROBABILITY = 0.05
DUPLICATE_PROBABILITY = 0.02
MAX_DELAY_SECONDS = 900

VEHICLE_TYPES = [
    "BIKE",
    "EBIKE",
    "SCOOTER"
]

VEHICLE_CODES = {
    "BIKE": "BI",
    "EBIKE": "EB",
    "SCOOTER": "SC"
}

PRICE_PER_MINUTE = {
    "BIKE": 0.40,
    "EBIKE": 0.80,
    "SCOOTER": 1.00
}

DEFICIT_STATION = "S-CAS-002"

TOURIST_LOOP = [
    "S-MAR-004",
    "S-MAR-005",
    "S-MAR-006"
]

FAULT_VEHICLE = "V-EB-FAULT-001"


# ==========================================
# STATIONS
# ==========================================

def load_stations():

    with STATIONS_FILE.open(
            encoding="utf-8"
    ) as file:

        stations = [
            json.loads(line)
            for line in file
            if line.strip()
        ]

    if len(stations) != 400:
        raise ValueError(
            "400 stations sont attendues"
        )

    return stations


def to_iso(timestamp):

    return datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc
    ).strftime("%Y-%m-%dT%H:%M:%SZ")


# ==========================================
# GENERATEUR METIER
# ==========================================

class TripGenerator:

    def __init__(self, stations, seed, run_id):

        self.rng = random.Random(seed)

        self.run_id = run_id

        self.trip_counter = 0

        self.stations_by_city = {}

        self.stations_by_id = {
            s["station_id"]: s
            for s in stations
        }

        for station in stations:

            city = station["city"]

            self.stations_by_city.setdefault(
                city, []
            ).append(station)

    # --------------------------------------
    # SCENARIOS DE DEPLACEMENT
    # --------------------------------------

    def choose_route(self, city, timestamp):

        rng = self.rng

        stations = self.stations_by_city[city]

        hour = datetime.fromtimestamp(
            timestamp,
            tz=timezone.utc
        ).hour

        morning = 7 <= hour < 10
        evening = 17 <= hour < 20

        destinations = [
            s for s in stations
            if s["station_id"] != DEFICIT_STATION
        ]

        # Scenario 1 : station qui se vide

        if city == "Casablanca" and rng.random() < 0.12:

            return (
                DEFICIT_STATION,
                rng.choice(destinations)["station_id"]
            )

        # Scenario 2 : boucle touristique

        if city == "Marrakech" and rng.random() < 0.15:

            index = rng.randrange(3)

            return (
                TOURIST_LOOP[index],
                TOURIST_LOOP[(index + 1) % 3]
            )

        # Scenario 3 : flux pendulaires

        if (morning or evening) and rng.random() < 0.60:

            if city == "Rabat" and rng.random() < 0.50:

                if morning:
                    return "S-RAB-002", "S-RAB-003"

                return "S-RAB-003", "S-RAB-002"

            start_zone = (
                "residentiel"
                if morning
                else "centre_affaires"
            )

            end_zone = (
                "centre_affaires"
                if morning
                else "residentiel"
            )

            starts = [
                s for s in stations
                if s["zone_type"] == start_zone
            ]

            ends = [
                s for s in destinations
                if s["zone_type"] == end_zone
            ]

            if starts and ends:

                return (
                    rng.choice(starts)["station_id"],
                    rng.choice(ends)["station_id"]
                )

        # Scenario 4 : trajet ordinaire

        start = rng.choice(stations)["station_id"]

        # Boucle sur une meme station

        if start != DEFICIT_STATION and rng.random() < 0.025:

            return start, start

        possible_ends = [
            s for s in destinations
            if s["station_id"] != start
        ]

        end = rng.choice(
            possible_ends
        )["station_id"]

        return start, end

    # --------------------------------------
    # GENERATION DU CYCLE DE VIE
    # --------------------------------------

    def create_trip(self, timestamp):

        rng = self.rng

        self.trip_counter += 1

        trip_id = (
            f"T-{self.run_id}-"
            f"{self.trip_counter:08d}"
        )

        city = rng.choices(
            [
                "Casablanca",
                "Rabat",
                "Marrakech",
                "Tanger"
            ],
            weights=[40, 25, 20, 15],
            k=1
        )[0]

        vehicle_type = rng.choices(
            VEHICLE_TYPES,
            weights=[35, 40, 25],
            k=1
        )[0]

        user_id = f"U-{rng.randint(1, 10000):05d}"

        vehicle_id = (
            f"V-{VEHICLE_CODES[vehicle_type]}-"
            f"{self.run_id}-{self.trip_counter:08d}"
        )

        # Scenario 5 : vehicule souvent en panne

        faulty_vehicle = (
                city == "Casablanca"
                and rng.random() < 0.08
        )

        if faulty_vehicle:

            vehicle_type = "EBIKE"

            vehicle_id = FAULT_VEHICLE

        start_station, end_station = (
            self.choose_route(city, timestamp)
        )

        duration = rng.randint(240, 2700)

        speed = rng.uniform(10, 20)

        distance = round(
            duration / 3600 * speed,
            2
        )

        price = round(
            2 + (
                    duration / 60
                    * PRICE_PER_MINUTE[vehicle_type]
            ),
            2
        )

        battery = (
            None
            if vehicle_type == "BIKE"
            else rng.randint(25, 100)
        )

        base_event = {
            "trip_id": trip_id,
            "user_id": user_id,
            "vehicle_id": vehicle_id,
            "vehicle_type": vehicle_type,
            "start_station": start_station,
            "end_station": None,
            "city": city,
            "status": None,
            "duration_s": None,
            "distance_km": None,
            "battery_pct": battery,
            "price_mad": None,
            "event_time": None
        }

        def make_event(status, event_timestamp):

            event = base_event.copy()

            event["status"] = status

            event["event_time"] = to_iso(
                event_timestamp
            )

            if status == "ENDED":

                event["end_station"] = end_station
                event["duration_s"] = duration
                event["distance_km"] = distance
                event["price_mad"] = price

                if battery is not None:

                    event["battery_pct"] = max(
                        0,
                        battery - rng.randint(2, 20)
                    )

            return event_timestamp, event

        events = [
            make_event("RESERVED", timestamp)
        ]

        # Annulation avant deverrouillage

        if rng.random() < 0.08:

            events.append(
                make_event(
                    "CANCELLED",
                    timestamp + rng.randint(10, 90)
                )
            )

            return events

        unlock_time = timestamp + rng.randint(20, 90)

        events.append(
            make_event("UNLOCKED", unlock_time)
        )

        # Signalement de panne

        if faulty_vehicle or rng.random() < 0.03:

            events.append(
                make_event(
                    "FAULT_REPORTED",
                    unlock_time + duration // 2
                )
            )

        # Fin du trajet

        events.append(
            make_event(
                "ENDED",
                unlock_time + duration
            )
        )

        return events


# ==========================================
# PLANIFICATION DES EVENEMENTS
# ==========================================

def generate_events(
        generator,
        start_time,
        target_rate,
        warmup=False
):

    rng = generator.rng

    queue = []

    sequence = itertools.count()

    # En moyenne, environ 3 evenements par trajet.

    trip_rate = target_rate / 3

    next_trip_time = (
        start_time - 4200
        if warmup
        else start_time
    )

    while True:

        if (
                not queue
                or next_trip_time <= queue[0][0]
        ):

            events = generator.create_trip(
                next_trip_time
            )

            for event_time, event in events:

                is_late = (
                        rng.random() < LATE_PROBABILITY
                )

                delay = (
                    rng.randint(1, MAX_DELAY_SECONDS)
                    if is_late
                    else 0
                )

                arrival_time = event_time + delay

                heapq.heappush(
                    queue,
                    (
                        arrival_time,
                        next(sequence),
                        event,
                        is_late,
                        False
                    )
                )

                # Doublon metier volontaire

                if rng.random() < (
                        DUPLICATE_PROBABILITY
                        / (1 - DUPLICATE_PROBABILITY)
                ):

                    heapq.heappush(
                        queue,
                        (
                            arrival_time,
                            next(sequence),
                            event.copy(),
                            is_late,
                            True
                        )
                    )

            next_trip_time += rng.expovariate(
                trip_rate
            )

        else:

            arrival, _, event, late, duplicate = (
                heapq.heappop(queue)
            )

            if arrival >= start_time:

                yield (
                    arrival,
                    event,
                    late,
                    duplicate
                )


# ==========================================
# STATISTIQUES
# ==========================================

def update_statistics(
        stats,
        statuses,
        event,
        late,
        duplicate
):

    stats["total"] += 1

    stats["late"] += int(late)

    stats["duplicates"] += int(duplicate)

    statuses[event["status"]] += 1


def print_statistics(stats, statuses):

    total = stats["total"]

    if total == 0:
        return

    print("\n" + "=" * 50)
    print("PEDALI - PRODUCER STATISTICS")
    print("=" * 50)

    print(f"Total evenements : {total}")

    print(
        f"Retards : {stats['late']} "
        f"({stats['late'] / total:.2%})"
    )

    print(
        f"Doublons : {stats['duplicates']} "
        f"({stats['duplicates'] / total:.2%})"
    )

    print("\nEvenements par statut :")

    for status, count in sorted(statuses.items()):

        print(f"  {status}: {count}")

    print("=" * 50)


# ==========================================
# MODE FILE
# ==========================================

def run_file(stations, args):

    generator = TripGenerator(
        stations,
        args.seed,
        "HIST"
    )

    start_time = datetime(
        2026, 11, 15,
        tzinfo=timezone.utc
    ).timestamp()

    events = generate_events(
        generator,
        start_time,
        args.history_rate
    )

    output = Path(args.output)

    output.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    stats = Counter()
    statuses = Counter()

    number = (
        args.n
        if args.n is not None
        else 50000
    )

    with output.open(
            "w",
            encoding="utf-8"
    ) as file:

        for _ in range(number):

            _, event, late, duplicate = next(events)

            file.write(
                json.dumps(
                    event,
                    ensure_ascii=False
                ) + "\n"
            )

            update_statistics(
                stats,
                statuses,
                event,
                late,
                duplicate
            )

    print(f"Fichier genere : {output}")

    print_statistics(stats, statuses)


# ==========================================
# MODE KAFKA
# ==========================================

def run_kafka(stations, args):

    from confluent_kafka import Producer

    run_id = uuid.uuid4().hex[:10]

    generator = TripGenerator(
        stations,
        args.seed,
        run_id
    )

    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "client.id": "pedali-producer",
        "acks": "all",
        "enable.idempotence": True
    })

    stats = Counter()
    statuses = Counter()

    delivery = Counter()

    def delivery_report(error, message):

        if error is not None:

            delivery["failed"] += 1

            print(f"Erreur Kafka : {error}")

        else:

            delivery["success"] += 1

    start_time = time.time()

    clock = time.monotonic()

    events = generate_events(
        generator,
        start_time,
        args.rate,
        warmup=True
    )

    print("=" * 50)
    print("PEDALI - KAFKA PRODUCER")
    print("=" * 50)

    print("Topic :", args.topic)

    print("Bootstrap :", args.bootstrap_servers)

    print("Debit cible :", args.rate, "evt/s")

    print("Ctrl+C pour arreter.\n")

    try:

        for arrival, event, late, duplicate in events:

            # Respecter le calendrier de publication.

            due_time = clock + arrival - start_time

            time.sleep(
                max(0, due_time - time.monotonic())
            )

            while True:

                try:

                    producer.produce(
                        topic=args.topic,

                        key=event["trip_id"].encode(
                            "utf-8"
                        ),

                        value=json.dumps(
                            event
                        ).encode("utf-8"),

                        callback=delivery_report
                    )

                    break

                except BufferError:

                    producer.poll(0.5)

            producer.poll(0)

            update_statistics(
                stats,
                statuses,
                event,
                late,
                duplicate
            )

            if delivery["failed"]:

                raise RuntimeError(
                    "Echec de publication Kafka"
                )

            if stats["total"] % 200 == 0:

                elapsed = max(
                    time.monotonic() - clock,
                    0.001
                )

                actual_rate = (
                        stats["total"] / elapsed
                )

                print(
                    f"Publies : {stats['total']} | "
                    f"Confirmes : {delivery['success']} | "
                    f"Debit moyen : {actual_rate:.2f} evt/s"
                )

            if (
                    args.n is not None
                    and stats["total"] >= args.n
            ):

                break

    except KeyboardInterrupt:

        print("\nArret du Producer...")

    finally:

        pending = producer.flush(30)

        print_statistics(stats, statuses)

        print(
            "Messages confirmes :",
            delivery["success"]
        )

        print(
            "Messages en echec :",
            delivery["failed"]
        )

        print("Messages en attente :", pending)

        if pending or delivery["failed"]:

            raise RuntimeError(
                "Publication Kafka incomplete"
            )


# ==========================================
# ARGUMENTS CLI
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="Pedali Event Producer"
    )

    parser.add_argument(
        "--mode",
        choices=["file", "kafka"],
        required=True
    )

    parser.add_argument(
        "--n",
        type=int,
        default=None
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=20
    )

    parser.add_argument(
        "--history-rate",
        type=float,
        default=0.12
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=SEED
    )

    parser.add_argument(
        "--output",
        default=str(HISTORY_FILE)
    )

    parser.add_argument(
        "--topic",
        default=os.getenv(
            "KAFKA_TOPIC",
            "trips"
        )
    )

    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092"
        )
    )

    args = parser.parse_args()

    if args.rate <= 0 or args.history_rate <= 0:

        parser.error(
            "Les debits doivent etre positifs"
        )

    if args.n is not None and args.n <= 0:

        parser.error(
            "--n doit etre strictement positif"
        )

    stations = load_stations()

    if args.mode == "file":

        run_file(stations, args)

    else:

        run_kafka(stations, args)


if __name__ == "__main__":

    main()
