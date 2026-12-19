
import pandas as pd

from deltalake import DeltaTable

from dashboard.config.settings import (
    MINIO_ENDPOINT,
    MINIO_ACCESS_KEY,
    MINIO_SECRET_KEY,
    MINIO_BUCKET,
    MINIO_REGION,
    validate_settings,
)


def get_storage_options():

    validate_settings()

    return {
        "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
        "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
        "AWS_REGION": MINIO_REGION,
        "AWS_ALLOW_HTTP": str(
            MINIO_ENDPOINT.startswith("http://")
        ).lower(),
        "AWS_S3_ADDRESSING_STYLE": "path",
    }


def get_delta_table(path, version=None):

    clean_path = path.strip("/")

    table_uri = (
        f"s3://{MINIO_BUCKET}/{clean_path}"
    )

    return DeltaTable(
        table_uri,
        version=version,
        storage_options=get_storage_options(),
    )


def read_delta(
        path,
        version=None,
        columns=None,
) -> pd.DataFrame:

    table = get_delta_table(
        path,
        version=version
    )

    return table.to_pandas(
        columns=columns
    )


def get_delta_version(path):

    table = get_delta_table(path)

    return table.version()


def get_delta_history(path, limit=10):

    table = get_delta_table(path)

    return pd.DataFrame(
        table.history(limit=limit)
    )


def get_delta_information(path):

    table = get_delta_table(path)

    dataframe = table.to_pandas()

    return {
        "path": path,
        "version": table.version(),
        "rows": len(dataframe),
        "columns": len(dataframe.columns),
    }
