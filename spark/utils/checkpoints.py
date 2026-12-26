"""Stable identities for streaming checkpoint lineages."""

from __future__ import annotations

import uuid

from pyspark.sql import SparkSession

DEFAULT_STREAM_ID_FILE = "_stream_id"


def load_or_create_stream_id(
    spark: SparkSession,
    checkpoint_path: str,
    *,
    identity_file: str = DEFAULT_STREAM_ID_FILE,
) -> str:
    """Keep the Delta transaction identity stable for one checkpoint lineage."""

    if not identity_file or "/" in identity_file:
        raise ValueError("identity_file must be a plain filename")

    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(
        f"{checkpoint_path.rstrip('/')}/{identity_file}"
    )
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())

    if filesystem.exists(hadoop_path):
        if filesystem.getFileStatus(hadoop_path).getLen() > 0:
            stream = filesystem.open(hadoop_path)
            try:
                stream_id = stream.readUTF().strip()
            finally:
                stream.close()
            if stream_id:
                return stream_id

    stream_id = str(uuid.uuid4())
    stream = filesystem.create(hadoop_path, True)
    try:
        stream.writeUTF(stream_id)
    finally:
        stream.close()
    return stream_id
