import random
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.sql import DataFrame, SparkSession

from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.quantization import ScalarQuantizer, ScalarQuantizerModel
from pyspark_hnsw.util import closing_stages


def items(spark: SparkSession) -> DataFrame:
    rng = random.Random(42)
    rows = [[i, [rng.gauss(0, 1) for _ in range(8)]] for i in range(100)]
    return spark.createDataFrame(rows, "id int, features array<float>")


def pipeline() -> Pipeline:
    quantizer = ScalarQuantizer(inputCol="features", outputCol="quantized", seed=1)
    hnsw = HnswSimilarity(
        identifierCol="id",
        featuresCol="quantized",
        distanceFunction="sq8-euclidean",
        k=3,
        numPartitions=2,
        numThreads=1,
    )
    return Pipeline(stages=[quantizer, hnsw])


def test_quantize_vectors(spark: SparkSession) -> None:
    df = items(spark)
    model = ScalarQuantizer(inputCol="features", outputCol="quantized").fit(df)

    row = model.transform(df).select("quantized.code").first()

    assert model.dimensions == 8
    assert model.minimum < model.maximum
    assert len(row["code"]) == 8


def test_fit_on_a_sample(spark: SparkSession) -> None:
    df = items(spark)
    quantizer = ScalarQuantizer(inputCol="features", outputCol="quantized", sampleSize=50, seed=1)

    first = quantizer.fit(df)
    second = quantizer.fit(df)

    assert quantizer.getSampleSize() == 50
    assert first.minimum == second.minimum
    assert first.maximum == second.maximum


def test_search_quantized_vectors_in_a_pipeline(spark: SparkSession) -> None:
    df = items(spark)
    model = pipeline().fit(df)

    with closing_stages(model):
        rows = model.transform(df).select("id", "prediction.neighbor").collect()

    assert all(row["neighbor"][0] == row["id"] for row in rows)


def test_save_and_load_pipeline(spark: SparkSession, tmp_path: Path) -> None:
    df = items(spark)
    model = pipeline().fit(df)

    with closing_stages(model):
        model.write().overwrite().save(tmp_path.as_posix())

    loaded = PipelineModel.load(tmp_path.as_posix())

    with closing_stages(loaded):
        assert isinstance(loaded.stages[0], ScalarQuantizerModel)
        assert loaded.transform(df).count() == 100
