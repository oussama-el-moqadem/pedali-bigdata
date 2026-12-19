
import pandas as pd

import pyarrow.dataset as ds

from dashboard.services.minio_service import (
    get_s3_filesystem,
    get_object_path,
)


def get_parquet_dataset(path):

    filesystem = get_s3_filesystem()

    return ds.dataset(
        get_object_path(path),
        filesystem=filesystem,
        format="parquet",
        partitioning="hive",
        ignore_prefixes=[".", "_"],
    )


def read_parquet(
        path,
        columns=None,
        city=None,
) -> pd.DataFrame:

    dataset = get_parquet_dataset(path)

    filter_expression = None

    if city is not None:

        if "city" not in dataset.schema.names:
            raise ValueError(
                "City column is not available"
            )

        filter_expression = ds.field("city") == city

    table = dataset.to_table(
        columns=columns,
        filter=filter_expression,
    )

    return table.to_pandas()


def count_parquet_rows(path):

    dataset = get_parquet_dataset(path)

    return dataset.count_rows()


def get_parquet_schema(path):

    dataset = get_parquet_dataset(path)

    return dataset.schema
