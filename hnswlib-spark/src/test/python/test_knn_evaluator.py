from pathlib import Path
from pyspark_hnsw.evaluation import KnnSimilarityEvaluator
from pyspark.sql.types import *
from pyspark.sql import SparkSession


def test_evaluator(spark: SparkSession) -> None:

    neighbors_list_schema = ArrayType(StructType([StructField("neighbor", IntegerType()), StructField("distance", FloatType())]))

    schema = StructType([StructField("approximate", neighbors_list_schema), StructField("exact", neighbors_list_schema)])

    df = spark.createDataFrame([
        [[{'neighbor': 1, 'distance': 0.1}], [{'neighbor': 1, 'distance': 0.1}]],
        [[{'neighbor': 2, 'distance': 0.1}], [{'neighbor': 2, 'distance': 0.1}, {'neighbor': 3, 'distance': 0.9}]]
    ], schema=schema)

    evaluator = KnnSimilarityEvaluator(approximateNeighborsCol='approximate', exactNeighborsCol='exact')

    assert evaluator.evaluate(df) == 0.6666666666666666



def test_evaluator_defaults() -> None:
    evaluator = KnnSimilarityEvaluator()

    assert evaluator.getApproximateNeighborsCol() == 'approximateNeighbors'
    assert evaluator.getExactNeighborsCol() == 'exactNeighbors'


def test_evaluator_save_and_load(tmp_path: Path) -> None:
    evaluator = KnnSimilarityEvaluator(approximateNeighborsCol='approximate', exactNeighborsCol='exact')

    evaluator.write().overwrite().save(tmp_path.as_posix())
    loaded = KnnSimilarityEvaluator.load(tmp_path.as_posix())

    assert isinstance(loaded, KnnSimilarityEvaluator)
    assert loaded.getApproximateNeighborsCol() == 'approximate'
