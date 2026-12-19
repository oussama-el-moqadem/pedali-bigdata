
import json

from dashboard.config.settings import RESULTS_DIR


def list_json_reports():

    return sorted(
        file.name
        for file in RESULTS_DIR.glob("*.json")
    )


def load_report(filename):

    if "/" in filename or "\\" in filename:
        raise ValueError("Invalid report filename")

    if not filename.endswith(".json"):
        raise ValueError("Expected a JSON report")

    path = RESULTS_DIR / filename

    if not path.is_file():
        raise FileNotFoundError(
            f"Report not found: {filename}"
        )

    with path.open(
            "r",
            encoding="utf-8-sig"
    ) as file:

        return json.load(file)


def load_all_reports():

    return {
        filename: load_report(filename)
        for filename in list_json_reports()
    }
