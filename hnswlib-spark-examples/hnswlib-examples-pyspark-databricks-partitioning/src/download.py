import argparse
import struct
import time
import urllib.request

import numpy as np
from pyspark.sql import SparkSession

VECTORS_PER_TASK = 250_000
ATTEMPTS = 5

SCHEMA = "id long, features array<float>"


def read_range(url: str, start: int, end: int) -> bytes:
    """Reads bytes start until end of the file at url."""
    for attempt in range(1, ATTEMPTS + 1):
        try:
            request = urllib.request.Request(url, headers={"Range": f"bytes={start}-{end - 1}"})
            with urllib.request.urlopen(request) as response:
                data = response.read()
            if len(data) != end - start:
                raise IOError(f"Expected {end - start} bytes from {url} but received {len(data)}")
            return data
        except Exception:
            if attempt == ATTEMPTS:
                raise
            time.sleep(2**attempt)


def read_header(url: str) -> tuple[int, int]:
    """Reads the number of vectors and their dimensions from the header of an fbin file."""
    return struct.unpack("<ii", read_range(url, 0, 8))


def read_vectors(url: str, dimensions: int, start: int, end: int):
    """Reads vectors start until end of an fbin file."""
    row_size = dimensions * 4
    data = read_range(url, 8 + start * row_size, 8 + end * row_size)
    vectors = np.frombuffer(data, dtype="<f4").reshape(-1, dimensions)
    for offset, vector in enumerate(vectors):
        yield start + offset, vector.tolist()


def download(spark: SparkSession, url: str, num_vectors: int, output: str) -> None:
    available, dimensions = read_header(url)
    count = min(num_vectors, available)
    chunks = [(start, min(start + VECTORS_PER_TASK, count)) for start in range(0, count, VECTORS_PER_TASK)]

    vectors = spark.sparkContext.parallelize(chunks, len(chunks)).flatMap(
        lambda chunk: read_vectors(url, dimensions, chunk[0], chunk[1])
    )

    spark.createDataFrame(vectors, SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(output)


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Download the first vectors and the queries of the Deep1B dataset")
    parser.add_argument("--url", type=str)
    parser.add_argument("--num_vectors", type=int)
    parser.add_argument("--output", type=str)
    parser.add_argument("--queries_url", type=str)
    parser.add_argument("--queries_output", type=str)
    args = parser.parse_args()

    download(spark, args.url, args.num_vectors, args.output)
    download(spark, args.queries_url, 10_000, args.queries_output)


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
