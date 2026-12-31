import argparse
import os
import time
import urllib.request
import zipfile

from pyspark.ml.linalg import SparseVector, VectorUDT
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_hnsw.evaluation import KnnSimilarityEvaluator
from pyspark_hnsw.knn import BruteForceSimilarity, HnswSimilarity

DATASET_URL = "https://files.grouplens.org/datasets/movielens/{}.zip"

PACKAGES = [
    "com.github.jelmerk:hnswlib-spark_3_5_2.12:2.2.0",
    "com.github.jelmerk:hnswlib-examples-jaccard-distance_2.12:0.1.0",
]

JACCARD_DISTANCE = "com.github.jelmerk.examples.jaccard.JaccardDistance"

QUERY_TITLES = ["Toy Story (1995)", "Matrix, The (1999)", "Notting Hill (1999)", "Shining, The (1980)"]


def download(data_dir: str, dataset: str) -> str:
    path = os.path.join(data_dir, dataset)
    if not os.path.exists(path):
        os.makedirs(data_dir, exist_ok=True)
        archive = path + ".zip"
        print(f"Downloading {dataset} to {archive}")
        urllib.request.urlretrieve(DATASET_URL.format(dataset), archive)
        with zipfile.ZipFile(archive) as zip_file:
            zip_file.extractall(data_dir)
        os.remove(archive)
    return path


def read_movies(spark: SparkSession, path: str, min_likes: int) -> DataFrame:
    ratings = spark.read.csv(
        os.path.join(path, "ratings.csv"),
        header=True,
        schema="userId INT, movieId INT, rating DOUBLE, timestamp LONG",
    )
    titles = spark.read.csv(
        os.path.join(path, "movies.csv"),
        header=True,
        schema="movieId INT, title STRING, genres STRING",
    )

    num_users = ratings.agg(F.max("userId")).first()[0] + 1

    @F.udf(returnType=VectorUDT())
    def liked_by(users):
        return SparseVector(num_users, users, [1.0] * len(users))

    return (
        ratings.where(F.col("rating") >= 4.0)
        .groupBy("movieId")
        .agg(F.array_sort(F.collect_list("userId")).alias("users"))
        .where(F.size("users") >= min_likes)
        .join(titles, "movieId")
        .select("movieId", "title", liked_by("users").alias("features"))
    )


def show_neighbors(model, movies: DataFrame) -> None:
    titles = dict(movies.select("movieId", "title").collect())
    queries = movies.where(F.col("title").isin(QUERY_TITLES))
    predictions = {row["title"]: row for row in model.transform(queries).collect()}
    for title in QUERY_TITLES:
        row = predictions[title]
        neighbors = [titles[n["neighbor"]] for n in row["prediction"] if n["neighbor"] != row["movieId"]]
        print(f"  {title:<20} {', '.join(neighbors[:5])}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Find similar movies in MovieLens by the Jaccard distance")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--dataset", default="ml-32m")
    parser.add_argument("--min-likes", type=int, default=20)
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--threads", type=int, default=max(1, (os.cpu_count() or 2) // 2 - 1))
    parser.add_argument("--queries", type=int, default=1000)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.jars.packages", ",".join(PACKAGES))
        .config("spark.driver.memory", "8g")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    movies = read_movies(spark, download(args.data_dir, args.dataset), args.min_likes).cache()
    print(f"Read {movies.count()} movies liked by at least {args.min_likes} users")

    hnsw = HnswSimilarity(
        identifierCol="movieId",
        featuresCol="features",
        distanceFunction=JACCARD_DISTANCE,
        k=10,
        numPartitions=args.partitions,
        numThreads=args.threads,
    )

    start = time.time()
    with hnsw.fit(movies) as model:
        print(f"Built the index in {time.time() - start:.0f} s")

        print("Most similar movies")
        show_neighbors(model, movies)

        brute_force = BruteForceSimilarity(
            identifierCol="movieId",
            featuresCol="features",
            distanceFunction=JACCARD_DISTANCE,
            predictionCol="exact",
            k=10,
            numPartitions=args.partitions,
            numThreads=args.threads,
        )
        queries = movies.sample(fraction=min(1.0, args.queries / movies.count()), seed=42)

        with brute_force.fit(movies) as exact_model:
            results = exact_model.transform(model.transform(queries)).cache()
            evaluator = KnnSimilarityEvaluator(approximateNeighborsCol="prediction", exactNeighborsCol="exact")
            print(f"Recall@10 against exact search, {results.count()} queries: {evaluator.evaluate(results):.3f}")

    spark.stop()


if __name__ == "__main__":
    main()
