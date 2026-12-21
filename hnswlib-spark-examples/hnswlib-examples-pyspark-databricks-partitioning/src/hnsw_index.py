import argparse
import time

from pyspark.sql import SparkSession
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.partitioning import BalancedPartitionerModel


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Build an hnsw index, partitioned by a partitioner when one is given")
    parser.add_argument("--input", type=str)
    parser.add_argument("--partitioner", type=str)
    parser.add_argument("--output", type=str)
    parser.add_argument("--name", type=str)
    parser.add_argument("--m", type=int)
    parser.add_argument("--ef", type=int)
    parser.add_argument("--ef_construction", type=int)
    parser.add_argument("--num_partitions", type=int)
    parser.add_argument("--num_threads", type=int)
    parser.add_argument("--build_times_output", type=str)
    args = parser.parse_args()

    hnsw = HnswSimilarity(
        identifierCol="id",
        featuresCol="features",
        distanceFunction="euclidean",
        m=args.m,
        ef=args.ef,
        efConstruction=args.ef_construction,
        numPartitions=args.num_partitions,
        numThreads=args.num_threads,
    )

    items = spark.read.table(args.input)

    if args.partitioner:
        hnsw.setPartitionCol("partition")
        items = BalancedPartitionerModel.load(args.partitioner).assignItems(items)

    start = time.monotonic()
    with hnsw.fit(items) as model:
        seconds = time.monotonic() - start
        model.write().overwrite().save(args.output)

    spark.createDataFrame([[args.name, seconds]], "step string, seconds double").write.mode("append").saveAsTable(
        args.build_times_output
    )


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
