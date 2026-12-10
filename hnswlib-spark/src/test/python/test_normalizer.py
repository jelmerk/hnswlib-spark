from pathlib import Path
from pyspark_hnsw.linalg import Normalizer
from pyspark.ml.linalg import Vectors
from pyspark.sql import SparkSession


def test_normalizer(spark: SparkSession) -> None:

    df = spark.createDataFrame([[Vectors.dense([0.01, 0.02, 0.03])]], ['vector'])

    normalizer = Normalizer(inputCol="vector", outputCol="normalized_vector")

    result = normalizer.transform(df)

    assert result.count() == 1


def test_normalizer_save_and_load(tmp_path: Path) -> None:
    normalizer = Normalizer(inputCol="vector", outputCol="normalized_vector")

    normalizer.write().overwrite().save(tmp_path.as_posix())
    loaded = Normalizer.load(tmp_path.as_posix())

    assert isinstance(loaded, Normalizer)
    assert loaded.getInputCol() == "vector"
    assert loaded.getOutputCol() == "normalized_vector"
