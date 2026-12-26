import argparse
import gzip
import os
import time
import urllib.request

import numpy as np

from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.linalg import Vectors
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_hnsw.knn import BruteForceClassifier, HnswClassifier

DATA_URL = "https://github.com/zalandoresearch/fashion-mnist/raw/master/data/fashion/"

CLASSES = ["T-shirt/top", "Trouser", "Pullover", "Dress", "Coat", "Sandal", "Shirt", "Sneaker", "Bag", "Ankle boot"]


def download(data_dir: str, name: str) -> str:
    path = os.path.join(data_dir, name)
    if not os.path.exists(path):
        os.makedirs(data_dir, exist_ok=True)
        print(f"Downloading {name} to {path}")
        urllib.request.urlretrieve(DATA_URL + name, path)
    return path


def read_images(spark: SparkSession, data_dir: str, prefix: str, first_id: int) -> DataFrame:
    with gzip.open(download(data_dir, f"{prefix}-images-idx3-ubyte.gz")) as f:
        images = np.frombuffer(f.read(), dtype=np.uint8, offset=16).reshape(-1, 28 * 28) / 255.0
    with gzip.open(download(data_dir, f"{prefix}-labels-idx1-ubyte.gz")) as f:
        labels = np.frombuffer(f.read(), dtype=np.uint8, offset=8)

    rows = [(first_id + i, Vectors.dense(image), float(label)) for i, (image, label) in enumerate(zip(images, labels))]
    return spark.createDataFrame(rows, ["id", "features", "label"]).repartition(8)


def classify(name: str, classifier, train: DataFrame, test: DataFrame) -> DataFrame:
    start = time.time()
    with classifier.fit(train) as model:
        fitted = time.time()
        predictions = model.transform(test).drop("features").cache()
        predictions.count()
        print(f"{name}: fitted in {fitted - start:.0f} s, classified {test.count()} images in {time.time() - fitted:.0f} s")
    return predictions


def accuracy(predictions: DataFrame) -> float:
    return MulticlassClassificationEvaluator(metricName="accuracy").evaluate(predictions)


def main() -> None:
    parser = argparse.ArgumentParser(description="Classify Fashion-MNIST images by their nearest neighbors")
    parser.add_argument("--jar", required=True, help="hnswlib-spark assembly jar for Spark 3.5")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--threads", type=int, default=max(1, (os.cpu_count() or 2) // 2 - 1))
    parser.add_argument("--k", type=int, default=10)
    args = parser.parse_args()

    os.environ.pop("SPARK_HOME", None)

    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.jars", args.jar)
        .config("spark.driver.memory", "8g")
        .config("spark.driver.extraJavaOptions", "--add-modules jdk.incubator.vector")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    train = read_images(spark, args.data_dir, "train", 0).cache()
    test = read_images(spark, args.data_dir, "t10k", train.count()).cache()
    print(f"Read {train.count()} training images and {test.count()} test images")

    params = dict(
        identifierCol="id",
        featuresCol="features",
        labelCol="label",
        distanceFunction="euclidean",
        k=args.k,
        weighting="distance",
        numPartitions=args.partitions,
        numThreads=args.threads,
    )

    approximate = classify("HnswClassifier", HnswClassifier(**params), train, test)
    exact = classify("BruteForceClassifier", BruteForceClassifier(**params), train, test)

    print(f"Accuracy of {args.k} nearest neighbors: {accuracy(approximate):.3f} hnsw, {accuracy(exact):.3f} exact")

    print("Accuracy per class")
    per_class = (
        approximate.groupBy("label")
        .agg(F.avg((F.col("prediction") == F.col("label")).cast("double")).alias("accuracy"))
        .orderBy("accuracy")
        .collect()
    )
    for row in per_class:
        print(f"  {CLASSES[int(row['label'])]:<12} {row['accuracy']:.3f}")

    print("Most frequent mistakes")
    mistakes = (
        approximate.where(F.col("prediction") != F.col("label"))
        .groupBy("label", "prediction")
        .count()
        .orderBy(F.desc("count"))
        .limit(3)
        .collect()
    )
    for row in mistakes:
        print(f"  {row['count']:>4} {CLASSES[int(row['label'])]} taken for {CLASSES[int(row['prediction'])]}")

    spark.stop()


if __name__ == "__main__":
    main()
