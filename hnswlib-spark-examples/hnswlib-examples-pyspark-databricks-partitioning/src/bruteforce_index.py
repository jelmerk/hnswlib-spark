import argparse
import time

from pyspark.sql import SparkSession
from pyspark_hnsw.knn import BruteForceSimilarity
from pyspark_hnsw.partitioning import BalancedPartitionerModel


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Build a brute force index on the partitioned vectors")
    parser.add_argument("--input", type=str)
    parser.add_argument("--partitioner", type=str)
    parser.add_argument("--output", type=str)
    parser.add_argument("--num_partitions", type=int)
    parser.add_argument("--num_threads", type=int)
    parser.add_argument("--build_times_output", type=str)
    args = parser.parse_args()

    bruteforce = BruteForceSimilarity(
        identifierCol="id",
        featuresCol="features",
        distanceFunction="euclidean",
        partitionCol="partition",
        numPartitions=args.num_partitions,
        numThreads=args.num_threads,
    )

    partitioner = BalancedPartitionerModel.load(args.partitioner)
    items = partitioner.assignItems(spark.read.table(args.input))

    start = time.monotonic()
    with bruteforce.fit(items) as model:
        seconds = time.monotonic() - start
        model.write().overwrite().save(args.output)

    spark.createDataFrame([["bruteforce", seconds]], "step string, seconds double").write.mode("append").saveAsTable(
        args.build_times_output
    )


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
