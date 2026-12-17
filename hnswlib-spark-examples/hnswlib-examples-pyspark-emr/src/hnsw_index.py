import argparse

from pyspark.sql import SparkSession
from pyspark_hnsw.knn import HnswSimilarity


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Construct hnsw index")
    parser.add_argument("--input", type=str)
    parser.add_argument("--output", type=str)
    parser.add_argument("--m", type=int)
    parser.add_argument("--ef", type=int)
    parser.add_argument("--ef_construction", type=int)
    parser.add_argument("--num_partitions", type=int)
    parser.add_argument("--num_threads", type=int)
    args = parser.parse_args()

    hnsw = HnswSimilarity(
        identifierCol="id",
        featuresCol="normalized_features",
        distanceFunction="inner-product",
        m=args.m,
        ef=args.ef,
        efConstruction=args.ef_construction,
        numPartitions=args.num_partitions,
        numThreads=args.num_threads,
    )

    index_items = spark.read.table(args.input)

    model = hnsw.fit(index_items)
    try:
        model.write().overwrite().save(args.output)
    finally:
        model.dispose()


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
