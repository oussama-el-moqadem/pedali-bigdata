
from functools import lru_cache
from urllib.parse import urlparse

from pyarrow import fs

from dashboard.config.settings import (
    MINIO_ENDPOINT,
    MINIO_ACCESS_KEY,
    MINIO_SECRET_KEY,
    MINIO_BUCKET,
    MINIO_REGION,
    validate_settings,
)


@lru_cache(maxsize=1)
def get_s3_filesystem():

    validate_settings()

    endpoint = urlparse(MINIO_ENDPOINT)

    return fs.S3FileSystem(
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        region=MINIO_REGION,
        force_virtual_addressing=False,
        connect_timeout=10,
        request_timeout=30,
    )


def get_object_path(path=""):

    clean_path = path.strip("/")

    if not clean_path:
        return MINIO_BUCKET

    return f"{MINIO_BUCKET}/{clean_path}"


def list_objects(path="", recursive=False):

    filesystem = get_s3_filesystem()

    selector = fs.FileSelector(
        get_object_path(path),
        recursive=recursive,
    )

    return filesystem.get_file_info(selector)


def path_exists(path):

    filesystem = get_s3_filesystem()

    info = filesystem.get_file_info(
        get_object_path(path)
    )

    return info.type != fs.FileType.NotFound


def test_minio_connection():

    filesystem = get_s3_filesystem()

    info = filesystem.get_file_info(MINIO_BUCKET)

    if info.type != fs.FileType.Directory:
        raise ConnectionError(
            f"Bucket {MINIO_BUCKET} not accessible"
        )

    return True
