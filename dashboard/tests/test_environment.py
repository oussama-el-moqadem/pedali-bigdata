
import sys
import platform
from importlib.metadata import version

import streamlit
import plotly
import pandas
import numpy
import pyarrow
import deltalake
import networkx
import dotenv

from pyarrow import fs
from deltalake import DeltaTable


def main():

    print("=" * 65)
    print("PEDALI - DASHBOARD ENVIRONMENT")
    print("=" * 65)

    print(f"Python version : {platform.python_version()}")
    print(f"Python executable : {sys.executable}")
    print(f"Platform : {platform.system()}")
    print(f"Virtual environment : {sys.prefix != sys.base_prefix}")

    assert sys.version_info[:2] == (3, 11)
    assert sys.prefix != sys.base_prefix

    print()
    print("=" * 65)
    print("DEPENDENCIES VALIDATION")
    print("=" * 65)

    dependencies = {
        "streamlit": "1.52.2",
        "plotly": "6.4.0",
        "pandas": "2.3.3",
        "numpy": "2.3.4",
        "pyarrow": "22.0.0",
        "deltalake": "1.3.3",
        "networkx": "3.5",
        "python-dotenv": "1.2.1",
    }

    passed = 0

    for package, expected_version in dependencies.items():

        installed_version = version(package)

        assert installed_version == expected_version, (
            f"{package}: expected {expected_version}, "
            f"found {installed_version}"
        )

        print(f"[PASS] {package:<20} {installed_version}")

        passed += 1

    print()
    print("=" * 65)
    print("DATA ACCESS LIBRARIES")
    print("=" * 65)

    assert hasattr(fs, "S3FileSystem")
    assert callable(DeltaTable)

    print("[PASS] PyArrow S3 filesystem")
    print("[PASS] Delta Lake reader")

    print()
    print("=" * 65)
    print("FINAL ENVIRONMENT REPORT")
    print("=" * 65)

    print(f"Dependencies validated : {passed}/{len(dependencies)}")
    print("Python environment : SUCCESS")
    print("S3 library : SUCCESS")
    print("Delta Lake library : SUCCESS")

    print()
    print("DASHBOARD ENVIRONMENT : SUCCESS")
    print("=" * 65)


if __name__ == "__main__":
    main()
