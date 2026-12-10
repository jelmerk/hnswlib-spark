from pathlib import Path
from pyspark_hnsw.conversion import VectorConverter
from pyspark.ml.linalg import Vectors
from pyspark.sql import SparkSession


def test_vector_converter(spark: SparkSession) -> None:

    df = spark.createDataFrame([[Vectors.dense([0.01, 0.02, 0.03])]], ['vector'])

    converter = VectorConverter(inputCol="vector", outputCol="array", outputType="array<double>")

    result = converter.transform(df)

    assert result.count() == 1


def test_vector_converter_output_type() -> None:
    converter = VectorConverter()

    assert converter.getOutputType() == "array<float>"
    assert converter.setOutputType("vector").getOutputType() == "vector"


def test_vector_converter_save_and_load(tmp_path: Path) -> None:
    converter = VectorConverter(inputCol="vector", outputCol="array", outputType="array<double>")

    converter.write().overwrite().save(tmp_path.as_posix())
    loaded = VectorConverter.load(tmp_path.as_posix())

    assert isinstance(loaded, VectorConverter)
    assert loaded.getOutputType() == "array<double>"
