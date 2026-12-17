import argparse
import os
import shutil
import tempfile
import urllib.request
import zipfile

from pyspark.sql import SparkSession


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Download the input dataset")
    parser.add_argument("--url", type=str)
    parser.add_argument("--file", type=str)
    parser.add_argument("--output", type=str)
    args = parser.parse_args()

    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
    output = hadoop_path(args.output)
    fs = output.getFileSystem(spark._jsc.hadoopConfiguration())

    if fs.exists(output):
        return

    with tempfile.TemporaryDirectory() as tmp_dir:
        zip_path = os.path.join(tmp_dir, "dataset.zip")
        file_path = os.path.join(tmp_dir, args.file)

        with urllib.request.urlopen(args.url) as response, open(zip_path, "wb") as out:
            shutil.copyfileobj(response, out)

        with zipfile.ZipFile(zip_path) as zip_file, zip_file.open(args.file) as src, open(file_path, "wb") as dst:
            shutil.copyfileobj(src, dst)

        fs.copyFromLocalFile(True, True, hadoop_path(file_path), output)


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
