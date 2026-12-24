import argparse
import os
import time
import urllib.request

from pyspark.ml import Pipeline, PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_hnsw.evaluation import KnnSimilarityEvaluator
from pyspark_hnsw.knn import BruteForceSimilarity, HnswSimilarity
from pyspark_hnsw.linalg import Normalizer
from pyspark_hnsw.quantization import ScalarQuantizer
from pyspark_hnsw.util import closing_stages

VECTORS_URL = (
    "https://github.com/RaRe-Technologies/gensim-data/releases/download/"
    "glove-wiki-gigaword-100/glove-wiki-gigaword-100.gz"
)

QUERY_WORDS = ["king", "computer", "piano", "coffee"]


def download(data_dir: str) -> str:
    path = os.path.join(data_dir, "glove-wiki-gigaword-100.gz")
    if not os.path.exists(path):
        os.makedirs(data_dir, exist_ok=True)
        print(f"Downloading GloVe word vectors to {path}")
        urllib.request.urlretrieve(VECTORS_URL, path)
    return path


def read_vectors(spark: SparkSession, path: str) -> DataFrame:
    tokens = F.split(F.col("value"), " ")
    return (
        spark.read.text(path)
        .where(F.size(tokens) > 2)
        .select(
            tokens[0].alias("word"),
            F.slice(tokens, 2, F.size(tokens) - 1).cast("array<float>").alias("features"),
        )
    )


def hnsw(features_col: str, distance_function: str, prediction_col: str, args) -> HnswSimilarity:
    return HnswSimilarity(
        identifierCol="word",
        featuresCol=features_col,
        distanceFunction=distance_function,
        predictionCol=prediction_col,
        k=10,
        numPartitions=args.partitions,
        numThreads=args.threads,
    )


def fit(name: str, pipeline: Pipeline, words: DataFrame) -> PipelineModel:
    start = time.time()
    model = pipeline.fit(words)
    print(f"Built the {name} index in {time.time() - start:.0f} s")
    return model


def bytes_per_word(model: PipelineModel) -> float:
    summaries = model.stages[-1].partitionSummaries().agg(F.sum("ramBytesUsed"), F.sum("size")).first()
    return summaries[0] / summaries[1]


def show_neighbors(model: PipelineModel, words: DataFrame) -> None:
    queries = words.where(F.col("word").isin(QUERY_WORDS))
    for row in model.transform(queries).select("word", "sq8.neighbor").collect():
        print(f"  {row['word']:<10} {', '.join(row['neighbor'][1:])}")


def recall(model: PipelineModel, prediction_col: str, exact: DataFrame, queries: DataFrame) -> float:
    approximate = model.transform(queries).select("word", prediction_col)
    evaluator = KnnSimilarityEvaluator(approximateNeighborsCol=prediction_col, exactNeighborsCol="exact")
    return evaluator.evaluate(approximate.join(exact, "word"))


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare a quantized and an unquantized index of GloVe word vectors")
    parser.add_argument("--jar", required=True, help="hnswlib-spark assembly jar for Spark 3.5")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--threads", type=int, default=max(1, (os.cpu_count() or 2) // 2 - 1))
    parser.add_argument("--queries", type=int, default=1000)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.jars", args.jar)
        .config("spark.driver.memory", "8g")
        .config("spark.driver.extraJavaOptions", "--add-modules jdk.incubator.vector")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    words = read_vectors(spark, download(args.data_dir)).cache()
    print(f"Read {words.count()} words")

    normalizer = Normalizer(inputCol="features", outputCol="normalized")

    float_pipeline = Pipeline(stages=[normalizer, hnsw("normalized", "inner-product", "float", args)])

    sq8_pipeline = Pipeline(
        stages=[
            normalizer,
            ScalarQuantizer(inputCol="normalized", outputCol="quantized"),
            hnsw("quantized", "inner-product", "sq8", args),
        ]
    )

    float_model = fit("float", float_pipeline, words)
    sq8_model = fit("quantized", sq8_pipeline, words)

    with closing_stages(float_model), closing_stages(sq8_model):
        print("Nearest words in the quantized index")
        show_neighbors(sq8_model, words)

        float_bytes = bytes_per_word(float_model)
        sq8_bytes = bytes_per_word(sq8_model)
        print(f"Memory per word: {float_bytes:.0f} B float, {sq8_bytes:.0f} B quantized, "
              f"{float_bytes / sq8_bytes:.1f} times smaller")

        brute_force = BruteForceSimilarity(
            identifierCol="word",
            featuresCol="features",
            distanceFunction="cosine",
            predictionCol="exact",
            k=10,
            numPartitions=args.partitions,
            numThreads=args.threads,
        )
        queries = words.sample(fraction=args.queries / words.count(), seed=42).cache()

        with brute_force.fit(words) as exact_model:
            exact = exact_model.transform(queries).select("word", "exact").cache()
            exact.count()

        print(f"Recall@10 against exact cosine search, {queries.count()} queries: "
              f"{recall(float_model, 'float', exact, queries):.3f} float, "
              f"{recall(sq8_model, 'sq8', exact, queries):.3f} quantized")

    spark.stop()


if __name__ == "__main__":
    main()
