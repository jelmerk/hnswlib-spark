import random
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.linalg import Vectors
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.partitioning import BalancedPartitioner, BalancedPartitionerModel
from pyspark_hnsw.quantization import ScalarQuantizer
from pyspark_hnsw.util import closing_stages


def items(spark: SparkSession) -> DataFrame:
    rng = random.Random(42)
    centers = [[rng.gauss(0, 10) for _ in range(8)] for _ in range(4)]
    rows = [
        [i, Vectors.dense([c + rng.gauss(0, 1) for c in centers[i % 4]])]
        for i in range(400)
    ]
    return spark.createDataFrame(rows, ["id", "features"])


def partitioner() -> BalancedPartitioner:
    return BalancedPartitioner(
        numPartitions=2,
        numFineClusters=16,
        distanceFunction="euclidean",
        seed=1,
    )


def test_partition_items_and_route_queries(spark: SparkSession) -> None:
    df = items(spark)
    model = partitioner().fit(df)

    counts = {
        row["partition"]: row["count"]
        for row in model.transform(df).groupBy("partition").count().collect()
    }
    assert set(counts) == {0, 1}
    assert max(counts.values()) <= 210

    routed = model.setProbeStrategy("fixed").setNumProbe(1).transform(df)
    assert routed.where(F.size("partitions") != 1).count() == 0

    sizes = {row["partition"]: row["numItems"] for row in model.partitionSizes().collect()}
    assert sizes == counts
    assert model.numPartitions == 2


def test_transform_uses_params_set_on_the_model(spark: SparkSession) -> None:
    df = items(spark)
    model = partitioner().fit(df)

    assigned = model.setFeaturesCol("vector").setPartitionCol("shard").transform(
        df.withColumnRenamed("features", "vector")
    )
    assert "shard" in assigned.columns


def test_model_can_be_closed(spark: SparkSession) -> None:
    df = items(spark)
    with partitioner().fit(df) as model:
        assert model.transform(df).count() == 400


def test_default_seed_is_fixed() -> None:
    assert BalancedPartitioner().getSeed() == 42


def test_partitions_can_be_used_by_hnsw(spark: SparkSession) -> None:
    df = items(spark)
    model = partitioner().fit(df)

    hnsw = HnswSimilarity(
        identifierCol="id",
        featuresCol="features",
        distanceFunction="euclidean",
        numPartitions=2,
        numThreads=1,
        k=5,
        partitionCol="partition",
        queryPartitionsCol="partitions",
    )

    with hnsw.fit(model.transform(df)) as index:
        result = index.transform(model.transform(df.limit(5)))
        assert result.where(F.size("prediction") != 5).count() == 0


def test_two_level_clustering_and_centroid_index(spark: SparkSession) -> None:
    df = items(spark)
    model = (
        partitioner().setTwoLevelThreshold(4).setCentroidIndexThreshold(8).fit(df)
    )

    counts = model.transform(df).groupBy("partition").count().collect()
    assert max(row["count"] for row in counts) <= 210
    assert model.transform(df).where(F.size("partitions") == 0).count() == 0


def test_save_and_load(spark: SparkSession, tmp_path: Path) -> None:
    df = items(spark)
    model = partitioner().fit(df).setNumProbe(2)

    model.write().overwrite().save(tmp_path.as_posix())
    loaded = BalancedPartitionerModel.load(tmp_path.as_posix())

    assert isinstance(loaded, BalancedPartitionerModel)
    assert loaded.getNumProbe() == 2
    assert loaded.getDistanceFunction() == "euclidean"
    assert (
        loaded.transform(df).select("partition").collect()
        == model.transform(df).select("partition").collect()
    )


def test_pipeline_with_quantizer_and_index(spark: SparkSession, tmp_path: Path) -> None:
    df = items(spark)
    pipeline = Pipeline(
        stages=[
            partitioner(),
            ScalarQuantizer(inputCol="features", outputCol="quantized"),
            HnswSimilarity(
                identifierCol="id",
                featuresCol="quantized",
                distanceFunction="euclidean",
                partitionCol="partition",
                queryPartitionsCol="partitions",
                numPartitions=2,
                numThreads=1,
                k=3,
            ),
        ]
    )
    queries = df.where(F.col("id") < 20)

    model = pipeline.fit(df)
    with closing_stages(model):
        rows = model.transform(queries).select("id", "prediction.neighbor").collect()
        model.write().overwrite().save(tmp_path.as_posix())

    assert len(rows) == 20
    assert all(row["neighbor"][0] == row["id"] for row in rows)

    loaded = PipelineModel.load(tmp_path.as_posix())
    with closing_stages(loaded):
        assert isinstance(loaded.stages[0], BalancedPartitionerModel)
        assert loaded.transform(queries).count() == 20
