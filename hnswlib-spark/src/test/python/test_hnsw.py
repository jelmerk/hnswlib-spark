import pytest

from pathlib import Path
from pyspark_hnsw.knn import HnswSimilarityModel, HnswSimilarity
from pyspark.ml.linalg import Vectors
from pyspark.sql import functions as F
from pyspark.sql import DataFrame, SparkSession

@pytest.fixture
def hnsw() -> HnswSimilarity:
    return HnswSimilarity(
        identifierCol='row_id',
        featuresCol='features',
        distanceFunction='cosine',
        m=32,
        ef=5,
        k=5,
        efConstruction=200,
        numPartitions=1,
        numThreads=1
    )

def test_hnsw_index_and_query(spark: SparkSession, hnsw: HnswSimilarity) -> None:

    items = spark.createDataFrame([
        [1, Vectors.dense([0.2, 0.9])],
        [2, Vectors.dense([0.2, 1.0])],
        [3, Vectors.dense([0.2, 0.1])],
    ], ['row_id', 'features'])

    model = hnsw.fit(items)

    try:
        result = model.transform(items)

        assert result.count() == 3
    finally:
        model.close()

def test_hnsw_partition_summaries(spark: SparkSession, hnsw: HnswSimilarity) -> None:
    items = spark.createDataFrame([
        [1, Vectors.dense([0.2, 0.9])],
        [2, Vectors.dense([0.2, 1.0])],
        [3, Vectors.dense([0.2, 0.1])],
    ], ['row_id', 'features'])

    model = hnsw.fit(items)

    try:
        df = model.partitionSummaries()

        assert isinstance(df, DataFrame)
        assert [row.size for row in df.collect()] == [3]
        assert all(row.ramBytesUsed > 0 for row in df.collect())

        model.transform(items).collect()
        assert [row.numSearches for row in model.partitionSummaries().collect()] == [3]
    finally:
        model.close()

def test_hnsw_save_and_load(hnsw: HnswSimilarity, tmp_path: Path) -> None:

    hnsw.write().overwrite().save(tmp_path.as_posix())
    HnswSimilarity.read().load(tmp_path.as_posix())

def test_hnsw_save_and_load_model(spark: SparkSession, hnsw: HnswSimilarity, tmp_path: Path) -> None:

    items = spark.createDataFrame([
        [1, Vectors.dense([0.2, 0.9])],
        [2, Vectors.dense([0.2, 1.0])],
        [3, Vectors.dense([0.2, 0.1])],
    ], ['row_id', 'features'])

    model = hnsw.fit(items)

    try:
        model.write().overwrite().save(tmp_path.as_posix())
    finally:
        model.close()

    HnswSimilarityModel.read().load(tmp_path.as_posix()).close()

def test_hnsw_append_to_existing_model(spark: SparkSession, hnsw: HnswSimilarity, tmp_path: Path) -> None:
    items = spark.createDataFrame([
        [1, Vectors.dense([0.2, 0.9])],
        [2, Vectors.dense([0.2, 1.0])],
    ], ['row_id', 'features'])

    model = hnsw.fit(items)

    try:
        model.write().overwrite().save(tmp_path.as_posix())
    finally:
        model.close()

    new_items = spark.createDataFrame([
        [100, Vectors.dense([0.2, 0.1])],
    ], ['row_id', 'features'])

    new_bruteforce = hnsw.copy().setInitialModelPath(tmp_path.as_posix())

    new_model = new_bruteforce.fit(new_items)
    try:
        query = spark.createDataFrame([
            [100, Vectors.dense([0.2, 0.1])],
        ], ['row_id', 'features'])

        result = new_model.transform(query).select(F.explode(F.col("prediction").alias("result")))
        assert result.count() == 3
    finally:
        new_model.close()

def test_hnsw_defaults() -> None:
    hnsw = HnswSimilarity()

    assert hnsw.getK() == 5
    assert hnsw.getIdentifierCol() == 'id'
    assert hnsw.getDistanceFunction() == 'cosine'
    assert hnsw.getNumReplicas() == 0
    assert hnsw.getM() == 16
    assert hnsw.getEf() == 200
    assert hnsw.getEfConstruction() == 200
    assert not hnsw.isDefined(hnsw.numPartitions)

def test_hnsw_ignores_params_passed_as_none(spark: SparkSession) -> None:
    items = spark.createDataFrame([
        [1, Vectors.dense([0.2, 0.9])],
        [2, Vectors.dense([0.2, 1.0])],
    ], ['row_id', 'features'])

    hnsw = HnswSimilarity(
        identifierCol='row_id',
        numPartitions=1,
        numThreads=1,
        partitionCol=None,
        initialModelPath=None,
    )

    assert not hnsw.isSet(hnsw.partitionCol)

    model = hnsw.fit(items)
    try:
        assert model.getK() == 5
        assert model.transform(items).count() == 2
    finally:
        model.close()

def test_hnsw_load(spark: SparkSession, hnsw: HnswSimilarity, tmp_path: Path) -> None:
    hnsw.write().overwrite().save((tmp_path / 'estimator').as_posix())
    assert HnswSimilarity.load((tmp_path / 'estimator').as_posix()).getM() == 32

    items = spark.createDataFrame([[1, Vectors.dense([0.2, 0.9])]], ['row_id', 'features'])

    model = hnsw.fit(items)
    try:
        model.write().overwrite().save((tmp_path / 'model').as_posix())
    finally:
        model.close()

    HnswSimilarityModel.load((tmp_path / 'model').as_posix()).close()


def test_hnsw_model_closes_at_the_end_of_a_with_block(spark: SparkSession, hnsw: HnswSimilarity) -> None:
    items = spark.createDataFrame([[1, Vectors.dense([0.2, 0.9])]], ['row_id', 'features'])

    with hnsw.fit(items) as model:
        assert model.transform(items).count() == 1
        assert not model.isClosed()

    assert model.isClosed()
