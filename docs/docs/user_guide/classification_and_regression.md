---
title: Classification and regression
parent: User guide
nav_order: 3
---

# Classification and regression

`HnswClassifier` and `HnswRegressor` predict the label of a query from the labels of its k nearest neighbors.
`BruteForceClassifier` and `BruteForceRegressor` do the same with exact neighbors. They take the same params as
`HnswSimilarity` and `BruteForceSimilarity`, and the index servers keep the label of every item next to the index, so
predicting a label costs no more than finding the neighbors.

{% tabs example_classification %}

{% tab example_classification python %}
```python
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer
from pyspark_hnsw.knn import HnswClassifier
from pyspark_hnsw.util import closing_stages

indexer = StringIndexer(inputCol="category", outputCol="label")

classifier = HnswClassifier(
    identifierCol="id",
    featuresCol="features",
    labelCol="label",
    k=10,
    weighting="distance",
    numPartitions=8,
)

with closing_stages(Pipeline(stages=[indexer, classifier]).fit(items)) as model:
    predictions = model.transform(queries)
    accuracy = MulticlassClassificationEvaluator(metricName="accuracy").evaluate(predictions)
```
{% endtab %}

{% tab example_classification scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswClassifier
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.feature.StringIndexer

val indexer = new StringIndexer()
  .setInputCol("category")
  .setOutputCol("label")

val classifier = new HnswClassifier()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setLabelCol("label")
  .setK(10)
  .setWeighting("distance")
  .setNumPartitions(8)

val model = new Pipeline().setStages(Array(indexer, classifier)).fit(items)

try {
  val predictions = model.transform(queries)
  val accuracy    = new MulticlassClassificationEvaluator().setMetricName("accuracy").evaluate(predictions)
} finally {
  PipelineModels.closeable(model).close()
}
```
{% endtab %}

{% endtabs %}

The labels of a classifier must be class indices: integers from 0 to the number of classes - 1. `StringIndexer`
creates them from any column. The number of classes comes from the metadata of the label column when it has any, and
from the largest label otherwise. The model adds three columns:

- `rawPrediction` - a vector with the votes for every class
- `probability` - the votes divided by their sum
- `prediction` - the class with the most votes. When classes tie, the class of the nearest neighbor among them wins

Set `rawPredictionCol` or `probabilityCol` to an empty string to leave that column out.

A regressor takes any numeric label and adds a `prediction` column with the mean label of the neighbors, weighted by
their votes.

The vote of a neighbor depends on `weighting`:

- `uniform`, the default - every neighbor has one vote
- `distance` - a neighbor votes with 1 divided by its distance to the query. When neighbors are at distance 0, only
  they vote. The `inner-product` distance can be negative, so it cannot be used with this weighting.

Set `weightCol` to a column of non-negative instance weights to multiply the vote of each item by its weight. The
prediction columns are null for a query whose neighbors cast no votes, for example because `queryPartitionsCol` sends
it only to empty partitions.

Set `neighborsCol` to also output the neighbors the prediction is based on, in the same format as the `prediction`
column of `HnswSimilarity`. To evaluate a model on the items it was fitted on, set `queryIdentifierCol` so that items do
not vote for themselves.

## Choosing parameters with cross validation

The index servers of a model hold executor cores until the model is closed. Spark's `CrossValidator` and
`TrainValidationSplit` fit a model for every param map, but never close them, so they keep piling up cores, and once a
fit cannot get cores for its index servers it waits forever. Use `ClosingCrossValidator` and
`ClosingTrainValidationSplit` instead. They close every model as soon as the next one is fitted, so only the best model
is left open. They fit one model at a time, so `parallelism` must be 1, and they cannot collect sub models.

{% tabs example_tuning %}

{% tab example_tuning python %}
```python
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder
from pyspark_hnsw.knn import HnswClassifier
from pyspark_hnsw.tuning import ClosingCrossValidator

classifier = HnswClassifier(identifierCol="id", featuresCol="features", numPartitions=8)

grid = ParamGridBuilder() \
    .addGrid(classifier.k, [5, 10, 20]) \
    .addGrid(classifier.weighting, ["uniform", "distance"]) \
    .build()

validator = ClosingCrossValidator(
    estimator=classifier,
    estimatorParamMaps=grid,
    evaluator=MulticlassClassificationEvaluator(metricName="accuracy"),
    numFolds=3,
)

with validator.fit(items).bestModel as model:
    predictions = model.transform(queries)
```
{% endtab %}

{% tab example_tuning scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.{HnswClassificationModel, HnswClassifier}
import com.github.jelmerk.spark.tuning.ClosingCrossValidator
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.tuning.ParamGridBuilder

val classifier = new HnswClassifier()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(8)

val grid = new ParamGridBuilder()
  .addGrid(classifier.k, Array(5, 10, 20))
  .addGrid(classifier.weighting, Array("uniform", "distance"))
  .build()

val validator = new ClosingCrossValidator()
  .setEstimator(classifier)
  .setEstimatorParamMaps(grid)
  .setEvaluator(new MulticlassClassificationEvaluator().setMetricName("accuracy"))
  .setNumFolds(3)

val model = validator.fit(items).bestModel.asInstanceOf[HnswClassificationModel]

try {
  val predictions = model.transform(queries)
} finally {
  model.close()
}
```
{% endtab %}

{% endtabs %}

The best model of a pipeline is a pipeline model, close it with `closing_stages` in Python and
`PipelineModels.closeable` in Scala. The validators are saved as a `CrossValidator` or `TrainValidationSplit`, and the
closing validators load those too.
