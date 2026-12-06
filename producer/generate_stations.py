import json
import random
from pathlib import Path
from collections import Counter


# ==========================================
# CONFIGURATION
# ==========================================

SEED = 42
STATIONS_PER_CITY = 100

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_FILE = PROJECT_ROOT / "data" / "stations.json"


# ==========================================
# CONFIGURATION DES VILLES
# ==========================================

CITIES = {
    "Casablanca": {
        "code": "CAS",
        "latitude": 33.5731,
        "longitude": -7.5898,
        "zones": {
            "gare": ["Casa Voyageurs", "Casa Port"],
            "universite": ["Ain Chock", "Ben M'Sik"],
            "plage": ["Ain Diab", "Corniche"],
            "centre_affaires": ["Sidi Maarouf", "Maarif"],
            "residentiel": ["Hay Hassani", "Oulfa"],
            "tourisme": ["Medina", "Habous"]
        }
    },

    "Rabat": {
        "code": "RAB",
        "latitude": 34.0209,
        "longitude": -6.8416,
        "zones": {
            "gare": ["Agdal", "Centre Ville"],
            "universite": ["Madinat Al Irfane"],
            "plage": ["Ocean"],
            "centre_affaires": ["Agdal", "Hay Riad"],
            "residentiel": ["Hay Riad", "Yacoub El Mansour"],
            "tourisme": ["Hassan", "Oudayas", "Medina"]
        }
    },

    "Marrakech": {
        "code": "MAR",
        "latitude": 31.6295,
        "longitude": -7.9811,
        "zones": {
            "gare": ["Gueliz"],
            "universite": ["Semlalia"],
            "centre_affaires": ["Gueliz", "Hivernage"],
            "residentiel": ["Daoudiate", "Massira"],
            "tourisme": ["Medina", "Kasbah", "Gueliz"]
        }
    },

    "Tanger": {
        "code": "TAN",
        "latitude": 35.7595,
        "longitude": -5.8340,
        "zones": {
            "gare": ["Tanger Ville"],
            "universite": ["Boukhalef"],
            "plage": ["Malabata", "Corniche"],
            "centre_affaires": ["Centre Ville", "Malabata"],
            "residentiel": ["Beni Makada", "Branes"],
            "tourisme": ["Medina", "Kasbah"]
        }
    }
}


# ==========================================
# STATIONS RESERVEES AUX SCENARIOS METIER
# ==========================================

SPECIAL_STATIONS = {
    "S-RAB-002": ("residentiel", "Hay Riad"),
    "S-RAB-003": ("centre_affaires", "Agdal"),

    "S-CAS-002": ("residentiel", "Hay Hassani"),

    "S-MAR-004": ("tourisme", "Medina"),
    "S-MAR-005": ("tourisme", "Kasbah"),
    "S-MAR-006": ("tourisme", "Gueliz")
}


# ==========================================
# GENERATION DES STATIONS
# ==========================================

def generate_stations():

    rng = random.Random(SEED)

    stations = []

    for city, config in CITIES.items():

        for number in range(1, STATIONS_PER_CITY + 1):

            station_id = (
                f"S-{config['code']}-{number:03d}"
            )

            # Gare principale de chaque ville
            if number == 1:

                zone_type = "gare"

                district = config["zones"]["gare"][0]

                name = f"Gare principale {city}"

            # Stations des scénarios métier
            elif station_id in SPECIAL_STATIONS:

                zone_type, district = (
                    SPECIAL_STATIONS[station_id]
                )

                name = f"Station {district} {number:03d}"

            # Stations ordinaires
            else:

                zone_type = rng.choice(
                    list(config["zones"].keys())
                )

                district = rng.choice(
                    config["zones"][zone_type]
                )

                name = f"Station {district} {number:03d}"

            # Coordonnées géographiques simulées
            latitude = round(
                config["latitude"]
                + rng.uniform(-0.035, 0.035),
                6
            )

            longitude = round(
                config["longitude"]
                + rng.uniform(-0.035, 0.035),
                6
            )

            station = {
                "station_id": station_id,
                "name": name,
                "city": city,
                "district": district,
                "zone_type": zone_type,
                "capacity": rng.randint(15, 80),
                "latitude": latitude,
                "longitude": longitude
            }

            stations.append(station)

    return stations


# ==========================================
# VALIDATION
# ==========================================

def validate_stations(stations):

    assert len(stations) == 400, (
        "Le nombre de stations doit être égal à 400"
    )

    station_ids = {
        station["station_id"]
        for station in stations
    }

    assert len(station_ids) == 400, (
        "Des identifiants sont dupliqués"
    )

    city_counts = Counter(
        station["city"]
        for station in stations
    )

    for city in CITIES:

        assert city_counts[city] == 100

    for station in stations:

        assert 15 <= station["capacity"] <= 80

        assert -90 <= station["latitude"] <= 90

        assert -180 <= station["longitude"] <= 180

        city = station["city"]
        zone = station["zone_type"]

        assert zone in CITIES[city]["zones"]

        assert station["district"] in CITIES[city]["zones"][zone]

    stations_by_id = {
        station["station_id"]: station
        for station in stations
    }

    for station_id, (zone, district) in SPECIAL_STATIONS.items():

        station = stations_by_id[station_id]

        assert station["zone_type"] == zone

        assert station["district"] == district

    print("Validation des stations : SUCCESS")


# ==========================================
# EXPORT JSON LINES
# ==========================================

def save_stations(stations):

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with OUTPUT_FILE.open(
            "w",
            encoding="utf-8"
    ) as file:

        for station in stations:

            file.write(
                json.dumps(
                    station,
                    ensure_ascii=False
                ) + "\n"
            )

    print(f"Fichier généré : {OUTPUT_FILE}")


# ==========================================
# STATISTIQUES
# ==========================================

def display_statistics(stations):

    city_counts = Counter(
        station["city"]
        for station in stations
    )

    zone_counts = Counter(
        station["zone_type"]
        for station in stations
    )

    total_capacity = sum(
        station["capacity"]
        for station in stations
    )

    print("\n" + "=" * 50)
    print("PEDALI - STATIONS GENERATOR")
    print("=" * 50)

    print(f"Nombre total de stations : {len(stations)}")

    print("\nStations par ville :")

    for city, count in city_counts.items():
        print(f"  {city}: {count}")

    print("\nStations par type de zone :")

    for zone, count in zone_counts.items():
        print(f"  {zone}: {count}")

    print(f"\nCapacité totale : {total_capacity} bornes")

    print("=" * 50)


# ==========================================
# MAIN
# ==========================================

if __name__ == "__main__":

    stations = generate_stations()

    validate_stations(stations)

    save_stations(stations)

    display_statistics(stations)

    print("\nGeneration terminee avec succes !")