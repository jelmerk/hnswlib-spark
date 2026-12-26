from pathlib import Path

import pytest

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.linalg import Vectors
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame, SparkSession
from pyspark_hnsw.knn import HnswClassificationModel, HnswClassifier
from pyspark_hnsw.tuning import ClosingCrossValidator, ClosingTrainValidationSplit
from pyspark_hnsw.util import closing_stages


@pytest.fixture
def items(spark: SparkSession) -> DataFrame:
    rows = []
    for i in range(40):
        offset = 0.0 if i % 2 == 0 else 10.0
        rows.append([i, Vectors.dense([offset + (i % 5) * 0.1, offset + (i % 7) * 0.1]), float(i % 2)])
    return spark.createDataFrame(rows, ["id", "features", "label"])


def classifier() -> HnswClassifier:
    return HnswClassifier(distanceFunction="euclidean", numPartitions=1, numThreads=1)


def active_jobs(spark: SparkSession) -> int:
    return len(spark.sparkContext.statusTracker().getActiveJobsIds())


def wait_for_active_jobs(spark: SparkSession, expected: int) -> None:
    import time

    deadline = time.time() + 30
    while active_jobs(spark) != expected and time.time() < deadline:
        time.sleep(0.1)
    assert active_jobs(spark) == expected


def test_cross_validator_leaves_only_the_best_model_serving(spark: SparkSession, items: DataFrame) -> None:
    estimator = classifier()
    grid = ParamGridBuilder().addGrid(estimator.k, [1, 3, 5]).build()
    evaluator = MulticlassClassificationEvaluator(metricName="accuracy")
    validator = ClosingCrossValidator(estimator=estimator, estimatorParamMaps=grid, evaluator=evaluator, numFolds=2)

    before = active_jobs(spark)
    model = validator.fit(items)

    with model.bestModel as best:
        wait_for_active_jobs(spark, before + 1)
        assert isinstance(best, HnswClassificationModel)
        assert model.getEstimator() is estimator
        assert len(model.avgMetrics) == 3

    wait_for_active_jobs(spark, before)


def test_train_validation_split_closes_the_models_of_pipelines(spark: SparkSession, items: DataFrame) -> None:
    estimator = classifier()
    grid = ParamGridBuilder().addGrid(estimator.k, [1, 3]).build()
    validator = ClosingTrainValidationSplit(
        estimator=Pipeline(stages=[estimator]),
        estimatorParamMaps=grid,
        evaluator=MulticlassClassificationEvaluator(metricName="accuracy"),
    )

    before = active_jobs(spark)

    with closing_stages(validator.fit(items).bestModel):
        wait_for_active_jobs(spark, before + 1)

    wait_for_active_jobs(spark, before)


def test_reject_a_parallelism_other_than_1(items: DataFrame) -> None:
    validator = ClosingCrossValidator(
        estimator=classifier(),
        estimatorParamMaps=ParamGridBuilder().build(),
        evaluator=MulticlassClassificationEvaluator(),
        parallelism=2,
    )

    with pytest.raises(ValueError, match="Parallelism must be 1"):
        validator.fit(items)


def test_save_and_load(spark: SparkSession, tmp_path: Path) -> None:
    estimator = classifier()
    path = str(tmp_path / "validator")

    ClosingCrossValidator(
        estimator=estimator,
        estimatorParamMaps=ParamGridBuilder().addGrid(estimator.k, [1, 3]).build(),
        evaluator=MulticlassClassificationEvaluator(),
        numFolds=4,
    ).save(path)

    loaded = ClosingCrossValidator.load(path)

    assert isinstance(loaded, ClosingCrossValidator)
    assert loaded.getNumFolds() == 4
    assert CrossValidator.load(path).getNumFolds() == 4
