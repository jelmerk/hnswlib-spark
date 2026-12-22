import argparse
import time

from pyspark.sql import SparkSession
from pyspark_hnsw.partitioning import BalancedPartitioner


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description="Fit a balanced partitioner on the vectors")
    parser.add_argument("--input", type=str)
    parser.add_argument("--output", type=str)
    parser.add_argument("--num_partitions", type=int)
    parser.add_argument("--copy_factor", type=float)
    parser.add_argument("--sizes_output", type=str)
    parser.add_argument("--build_times_output", type=str)
    args = parser.parse_args()

    partitioner = BalancedPartitioner(
        featuresCol="features",
        distanceFunction="euclidean",
        numPartitions=args.num_partitions,
        copyFactor=args.copy_factor,
        seed=1,
    )

    items = spark.read.table(args.input)

    start = time.monotonic()
    model = partitioner.fit(items)
    seconds = time.monotonic() - start

    model.write().overwrite().save(args.output)
    model.partitionSizes().write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(args.sizes_output)

    spark.createDataFrame([["partitioner", seconds]], "step string, seconds double").write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(args.build_times_output)


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
