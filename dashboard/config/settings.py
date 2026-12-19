
import os

from pathlib import Path
from dotenv import load_dotenv


# Project directories
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DASHBOARD_ROOT = PROJECT_ROOT / "dashboard"

RESULTS_DIR = PROJECT_ROOT / "data" / "results"


# Environment configuration
load_dotenv(PROJECT_ROOT / ".env")


# MinIO configuration
MINIO_ENDPOINT = os.getenv(
    "DASHBOARD_MINIO_ENDPOINT",
    "http://127.0.0.1:9000"
)

MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")

MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

MINIO_BUCKET = os.getenv("MINIO_BUCKET", "lake")

MINIO_REGION = os.getenv("MINIO_REGION", "us-east-1")


# Dashboard configuration
DASHBOARD_PORT = int(
    os.getenv("DASHBOARD_PORT", "8501")
)

APP_NAME = "Pedali Mobility Analytics"

CACHE_TTL = 60


# Data Lake paths
BRONZE_HISTORY_PATH = "bronze/history/"

BRONZE_STATIONS_PATH = "bronze/reference/"

BRONZE_STREAM_PATH = "bronze/trips_raw/"

SILVER_HISTORY_PATH = "silver/trips_history/"

SILVER_STREAM_PATH = "silver/trips_clean/"


# Gold Delta Lake tables
GOLD_TUMBLING_PATH = "gold/kpi_city_10min/"

GOLD_SLIDING_PATH = "gold/kpi_fault_cancel_10min/"

GOLD_SESSIONS_PATH = "gold/kpi_user_sessions/"


# Graph analytics
GRAPH_ANALYSIS_PATH = "gold/graph_analysis/"

GRAPH_INPUT_PATH = "gold/graph_input/"

GRAPHX_ANALYSIS_PATH = "gold/graphx_analysis/"


# Supported cities
CITIES = [
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Tanger"
]


def validate_settings():

    if not MINIO_ACCESS_KEY:
        raise ValueError("MINIO_ROOT_USER is missing")

    if not MINIO_SECRET_KEY:
        raise ValueError("MINIO_ROOT_PASSWORD is missing")

    if not MINIO_BUCKET:
        raise ValueError("MINIO_BUCKET is missing")
