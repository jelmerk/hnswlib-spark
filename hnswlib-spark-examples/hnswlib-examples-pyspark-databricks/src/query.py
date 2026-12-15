import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark_hnsw.knn import HnswSimilarityModel


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Query index")
    parser.add_argument("--input", type=str)
    parser.add_argument("--model", type=str)
    parser.add_argument("--output", type=str)
    parser.add_argument("--k", type=int)
    args = parser.parse_args()

    model = HnswSimilarityModel.read().load(args.model)
    try:
        model.setK(args.k)

        query_items = spark.read.table(args.input)

        results = (
            model.transform(query_items)
            .select("id", F.posexplode("prediction").alias("position", "result"))
            .select(
                "id",
                (F.col("position") + 1).alias("rank"),
                F.col("result.neighbor").alias("neighbor"),
                F.col("result.distance").alias("distance"),
            )
        )

        results.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(args.output)
    finally:
        model.dispose()


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
