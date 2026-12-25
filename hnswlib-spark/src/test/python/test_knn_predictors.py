from pathlib import Path

import pytest

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import StringIndexer
from pyspark.ml.linalg import Vectors
from pyspark.sql import DataFrame, SparkSession
from pyspark_hnsw.knn import (
    BruteForceClassificationModel,
    BruteForceClassifier,
    BruteForceRegressionModel,
    BruteForceRegressor,
    HnswClassificationModel,
    HnswClassifier,
    HnswRegressionModel,
    HnswRegressor,
    HnswSimilarity,
)
from pyspark_hnsw.util import closing_stages

COMMON = dict(featuresCol="features", distanceFunction="euclidean", numPartitions=2, numThreads=1, k=3)


@pytest.fixture
def clusters(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            [1, Vectors.dense([0.0, 0.0]), 0.0],
            [2, Vectors.dense([0.0, 1.0]), 0.0],
            [3, Vectors.dense([1.0, 0.0]), 0.0],
            [4, Vectors.dense([10.0, 10.0]), 1.0],
            [5, Vectors.dense([10.0, 11.0]), 1.0],
            [6, Vectors.dense([11.0, 10.0]), 1.0],
        ],
        ["id", "features", "label"],
    )


@pytest.fixture
def queries(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [[7, Vectors.dense([0.5, 0.5]), 0.0], [8, Vectors.dense([10.5, 10.5]), 1.0]],
        ["id", "features", "label"],
    )


@pytest.mark.parametrize(
    "classifier_class,model_class",
    [(HnswClassifier, HnswClassificationModel), (BruteForceClassifier, BruteForceClassificationModel)],
)
def test_classify(
    tmp_path: Path, clusters: DataFrame, queries: DataFrame, classifier_class, model_class
) -> None:
    classifier = classifier_class(weighting="distance", **COMMON)

    with classifier.fit(clusters) as model:
        assert model.numClasses == 2
        assert model.getWeighting() == "distance"

        rows = model.transform(queries).orderBy("id").collect()

        assert [row.prediction for row in rows] == [0.0, 1.0]
        assert rows[0].probability == Vectors.dense([1.0, 0.0])
        assert MulticlassClassificationEvaluator(metricName="accuracy").evaluate(model.transform(queries)) == 1.0

        path = str(tmp_path / "model")
        model.write().save(path)

    with model_class.load(path) as loaded:
        assert loaded.numClasses == 2
        assert loaded.getWeighting() == "distance"
        assert [row.prediction for row in loaded.transform(queries).orderBy("id").collect()] == [0.0, 1.0]


@pytest.mark.parametrize(
    "regressor_class,model_class",
    [(HnswRegressor, HnswRegressionModel), (BruteForceRegressor, BruteForceRegressionModel)],
)
def test_regress(tmp_path: Path, clusters: DataFrame, queries: DataFrame, regressor_class, model_class) -> None:
    regressor = regressor_class(neighborsCol="neighbors", **COMMON)

    with regressor.fit(clusters) as model:
        result = model.transform(queries)

        assert result.columns == ["id", "features", "label", "neighbors", "prediction"]
        assert RegressionEvaluator(metricName="rmse").evaluate(result) == 0.0

        path = str(tmp_path / "model")
        model.write().save(path)

    with model_class.load(path) as loaded:
        assert loaded.getNeighborsCol() == "neighbors"
        assert [row.prediction for row in loaded.transform(queries).orderBy("id").collect()] == [0.0, 1.0]


def test_classify_string_labels_in_a_pipeline(spark: SparkSession) -> None:
    items = spark.createDataFrame(
        [
            [1, Vectors.dense([0.0, 0.0]), "small"],
            [2, Vectors.dense([0.0, 1.0]), "small"],
            [3, Vectors.dense([10.0, 10.0]), "large"],
            [4, Vectors.dense([10.0, 11.0]), "large"],
        ],
        ["id", "features", "category"],
    )

    pipeline = Pipeline(
        stages=[
            StringIndexer(inputCol="category", outputCol="label"),
            HnswClassifier(queryIdentifierCol="id", **{**COMMON, "k": 1}),
        ]
    )

    with closing_stages(pipeline.fit(items)) as model:
        accuracy = MulticlassClassificationEvaluator(metricName="accuracy").evaluate(model.transform(items))
        assert accuracy == 1.0


def test_setters_return_the_instance() -> None:
    classifier = HnswClassifier().setLabelCol("label").setWeighting("distance").setM(8).setK(2)

    assert classifier.getWeighting() == "distance"
    assert classifier.getM() == 8
    assert classifier.getLabelCol() == "label"


def test_similarity_leaves_the_query_out(clusters: DataFrame) -> None:
    similarity = HnswSimilarity(queryIdentifierCol="id", **{**COMMON, "k": 2})

    with similarity.fit(clusters) as model:
        neighbors = model.transform(clusters.filter("id = 1")).select("prediction.neighbor").head()[0]

        assert sorted(neighbors) == [2, 3]
