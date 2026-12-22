import argparse
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.partitioning import BalancedPartitionerModel

METRICS_SCHEMA = (
    "name string, ef int, strategy string, num_probe int, probe_epsilon double, "
    "partitions_probed double, recall double, seconds double, num_queries int"
)


def parse_probe_settings(value: str) -> list[tuple[str, str]]:
    """Parses settings such as fixed:4,adaptive:0.1 into (strategy, value) pairs."""
    return [tuple(setting.split(":", 1)) for setting in value.split(",")]


def configure(partitioner: BalancedPartitionerModel, strategy: str, value: str) -> tuple[int | None, float | None]:
    """Sets the probe strategy of the partitioner and returns the number of partitions and epsilon it uses."""
    if strategy == "fixed":
        partitioner.setProbeStrategy("fixed").setNumProbe(int(value))
        return int(value), None
    partitioner.setProbeStrategy("adaptive").setProbeEpsilon(float(value))
    return None, float(value)


def search(model, queries: DataFrame) -> tuple[list, float]:
    """Returns the neighbors and the number of partitions searched for each query, and the time the search took."""
    has_partitions = "partitions" in queries.columns
    start = time.monotonic()
    rows = (
        model.transform(queries)
        .select(
            "id",
            F.col("prediction.neighbor").alias("neighbors"),
            (F.size("partitions") if has_partitions else F.lit(None)).alias("probed"),
        )
        .collect()
    )
    return rows, time.monotonic() - start


def recall(rows: list, ground_truth: dict, k: int) -> float:
    """Fraction of the exact neighbors found, over all queries."""
    found = sum(len(set(row.neighbors) & set(ground_truth[row.id])) for row in rows)
    return found / (k * len(rows))


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(
        description="Measure the recall and query time of an hnsw index for several values of ef"
    )
    parser.add_argument("--model", type=str)
    parser.add_argument("--vectors", type=str)
    parser.add_argument("--num_partitions", type=int)
    parser.add_argument("--num_threads", type=int)
    parser.add_argument("--ef_values", type=str)
    parser.add_argument("--name", type=str)
    parser.add_argument("--partitioner", type=str)
    parser.add_argument("--probe_settings", type=str)
    parser.add_argument("--queries", type=str)
    parser.add_argument("--num_queries", type=int)
    parser.add_argument("--ground_truth", type=str)
    parser.add_argument("--k", type=int)
    parser.add_argument("--metrics_output", type=str)
    args = parser.parse_args()

    queries = spark.read.table(args.queries).where(F.col("id") < args.num_queries)
    ground_truth = {row.id: row.neighbors for row in spark.read.table(args.ground_truth).collect()}

    partitioner = BalancedPartitionerModel.load(args.partitioner) if args.partitioner else None

    metrics = []
    for ef in [int(value) for value in args.ef_values.split(",")]:
        hnsw = HnswSimilarity(
            identifierCol="id",
            featuresCol="features",
            distanceFunction="euclidean",
            numPartitions=args.num_partitions,
            numThreads=args.num_threads,
            initialModelPath=args.model,
            ef=ef,
            k=args.k,
        )

        no_new_items = spark.read.table(args.vectors).limit(0)
        if partitioner:
            hnsw.setPartitionCol("partition")
            no_new_items = partitioner.assignItems(no_new_items)

        with hnsw.fit(no_new_items) as model:
            search(model, queries.limit(10))

            if partitioner:
                model.setQueryPartitionsCol("partitions")
                for strategy, value in parse_probe_settings(args.probe_settings):
                    num_probe, epsilon = configure(partitioner, strategy, value)
                    rows, seconds = search(model, partitioner.transform(queries))
                    probed = sum(row.probed for row in rows) / len(rows)
                    metrics.append(
                        (
                            args.name,
                            ef,
                            strategy,
                            num_probe,
                            epsilon,
                            probed,
                            recall(rows, ground_truth, args.k),
                            seconds,
                            len(rows),
                        )
                    )
            else:
                rows, seconds = search(model, queries)
                metrics.append(
                    (
                        args.name,
                        ef,
                        "all",
                        None,
                        None,
                        float(args.num_partitions),
                        recall(rows, ground_truth, args.k),
                        seconds,
                        len(rows),
                    )
                )

    spark.createDataFrame(metrics, METRICS_SCHEMA).write.mode("append").saveAsTable(args.metrics_output)


if __name__ == "__main__":
    main(SparkSession.builder.getOrCreate())
