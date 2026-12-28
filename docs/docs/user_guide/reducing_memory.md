---
title: Reducing memory
parent: Tuning
grand_parent: User guide
nav_order: 2
---

# Reducing memory

## Where the memory goes

Every partition holds its items in the memory of an executor. For each item the index stores its identifier, its
vector and its links to other items: up to `2 × m` in the bottom layer, and up to `m` in each layer above. The
vectors usually take most of the memory, and grow with the number of dimensions. The links take the same memory
whatever the vectors.

Measure the memory per item before and after a change with `partitionSummaries()`, see
[Measuring memory and load]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}#measuring-memory-and-load),
and measure what the change costs in recall, see
[Measuring recall]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}#measuring-recall).

## Storing floats

Hnswlib Spark supports MLlib vectors, double arrays and float arrays as features. MLlib vectors use the most memory,
double arrays less, and float arrays half of what double arrays use. The lower precision of floats rarely changes which
items are nearest. Float arrays are also compared faster, because of the three types only they can use the
[JDK Vector API]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#using-the-jdk-vector-api).
`VectorConverter` converts between these types.

{% tabs example_8 %}

{% tab example_8 python %}
```python
from pyspark_hnsw.conversion import VectorConverter

converter = VectorConverter(inputCol="featuresAsMlLibVector", outputCol="features", outputType="array<float>")

converter.transform(items)

```
{% endtab %}

{% tab example_8 scala %}
```scala
import com.github.jelmerk.spark.conversion.VectorConverter

val converter = new VectorConverter()
  .setInputCol("featuresAsMlLibVector")
  .setOutputCol("features")
  .setOutputType("array<float>")

converter.transform(items)
```
{% endtab %}

{% endtabs %}

`outputType` must be one of `array<float>`, `array<double>` or `vector`.

## Reducing dimensions

Spark ML's `PCA` projects the vectors onto the directions in which they vary the most, and keeps only the first `k`.
The vectors become smaller and are compared faster, but distances along the dropped directions are lost, so the
nearest items can change. The less of the variance the kept directions explain, the fewer of the true nearest
neighbors the index finds, and recall can drop well below the share of variance kept. `explainedVariance` on the
fitted `PCAModel` shows that share.

Measured with `m` 16, `efConstruction` 200 and `ef` 320, on 1,000 queries against the exact neighbors of the original
vectors:

| dataset                                      | dimensions          | variance kept | memory per item | recall@10 |
|----------------------------------------------|---------------------|---------------|-----------------|-----------|
| DBpedia OpenAI embeddings, 114k × 1536, cosine | 1536, no PCA        |               | 6,439 bytes     | 0.999     |
|                                              | 1152                | 99%           | 4,903 bytes     | 0.991     |
|                                              | 768                 | 97%           | 3,367 bytes     | 0.964     |
|                                              | 384                 | 88%           | 1,831 bytes     | 0.873     |
|                                              | 768, then quantized | 97%           | 1,087 bytes     | 0.957     |
| SIFT, 1M × 128, euclidean                    | 128, no PCA         |               | 805 bytes       | 0.999     |
|                                              | 96                  | 98%           | 677 bytes       | 0.894     |
|                                              | 64                  | 94%           | 549 bytes       | 0.742     |
| GloVe, 1.2M × 100, cosine                    | 100, no PCA         |               | 705 bytes       | 0.931     |
|                                              | 75                  | 82%           | 609 bytes       | 0.526     |
|                                              | 50                  | 60%           | 505 bytes       | 0.303     |
| NYTimes, 290k × 256, cosine                  | 256, no PCA         |               | 1,329 bytes     | 0.929     |
|                                              | 192                 | 81%           | 1,073 bytes     | 0.739     |
|                                              | 128                 | 59%           | 817 bytes       | 0.593     |

PCA pays off for vectors with many dimensions of which a few carry nearly all the variance, such as text embeddings:
half the dimensions of the DBpedia embeddings kept 97% of the variance, halved the memory, and lost 3.5 points of
recall. On the other datasets even a small cut lost far more recall than quantization does, for a smaller saving,
because the links take the same memory whatever the vectors. Try [quantization](#quantizing-vectors) first. PCA and
quantization can also be combined: PCA to 768 dimensions and then quantization made the DBpedia index 5.9 times
smaller at a recall of 0.957.

`PCA` works on vector columns, so convert float or double arrays to vectors with `VectorConverter` first, and the
result back to float arrays afterwards. For `cosine`, normalize the vectors before `PCA`. `PCA` does not subtract the
mean of the vectors when it projects them, and subtracting it first with `StandardScaler` made no difference for
`euclidean` and lowered recall for `cosine`, so leave it out.

{% tabs example_pca %}

{% tab example_pca python %}
```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import PCA
from pyspark_hnsw.conversion import VectorConverter
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.linalg import Normalizer
from pyspark_hnsw.util import closing_stages

pipeline = Pipeline(
    stages=[
        Normalizer(inputCol='features', outputCol='normalized'),
        VectorConverter(inputCol='normalized', outputCol='vector', outputType='vector'),
        PCA(inputCol='vector', outputCol='reduced', k=768),
        VectorConverter(inputCol='reduced', outputCol='reducedFeatures', outputType='array<float>'),
        HnswSimilarity(identifierCol='id', featuresCol='reducedFeatures', distanceFunction='cosine', k=10),
    ]
)

model = pipeline.fit(items)

print(sum(model.stages[2].explainedVariance))

with closing_stages(model):
    model.transform(queries).show()
```
{% endtab %}

{% tab example_pca scala %}
```scala
import scala.util.Using

import com.github.jelmerk.spark.conversion.VectorConverter
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import com.github.jelmerk.spark.linalg.Normalizer
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{PCA, PCAModel}

val pipeline = new Pipeline().setStages(
  Array(
    new Normalizer().setInputCol("features").setOutputCol("normalized"),
    new VectorConverter().setInputCol("normalized").setOutputCol("vector").setOutputType("vector"),
    new PCA().setInputCol("vector").setOutputCol("reduced").setK(768),
    new VectorConverter().setInputCol("reduced").setOutputCol("reducedFeatures").setOutputType("array<float>"),
    new HnswSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("reducedFeatures")
      .setDistanceFunction("cosine")
      .setK(10)
  )
)

val model = pipeline.fit(items)

println(model.stages(2).asInstanceOf[PCAModel].explainedVariance.toArray.sum)

Using.resource(PipelineModels.closeable(model)) { _ =>
  model.transform(queries).show()
}
```
{% endtab %}

{% endtabs %}

## Quantizing vectors

Vectors take most of the memory of an index. `ScalarQuantizer` stores them in one byte per dimension instead of four or
eight, which makes indices smaller and searches faster at the cost of a little accuracy. It fits a single range on a
sample of the values of all dimensions and maps each value to one of 256 steps within that range.

Quantize the items and the queries with the same fitted quantizer model. In a pipeline that happens automatically,
because the fitted pipeline model sends the queries through the same stages as the items.

{% tabs example_10 %}

{% tab example_10 python %}
```python
from pyspark.ml import Pipeline
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.linalg import Normalizer
from pyspark_hnsw.quantization import ScalarQuantizer
from pyspark_hnsw.util import closing_stages

pipeline = Pipeline(
    stages=[
        Normalizer(inputCol="features", outputCol="normalized"),
        ScalarQuantizer(inputCol="normalized", outputCol="quantized"),
        HnswSimilarity(identifierCol="id", featuresCol="quantized", distanceFunction="inner-product", k=10),
    ]
)

model = pipeline.fit(items)

with closing_stages(model):
    model.transform(queries).show()
```
{% endtab %}

{% tab example_10 scala %}
```scala
import scala.util.Using

import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import com.github.jelmerk.spark.linalg.Normalizer
import com.github.jelmerk.spark.quantization.ScalarQuantizer
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.Pipeline

val pipeline = new Pipeline().setStages(
  Array(
    new Normalizer().setInputCol("features").setOutputCol("normalized"),
    new ScalarQuantizer().setInputCol("normalized").setOutputCol("quantized"),
    new HnswSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("quantized")
      .setDistanceFunction("inner-product")
      .setK(10)
  )
)

val model = pipeline.fit(items)

Using.resource(PipelineModels.closeable(model)) { _ =>
  model.transform(queries).show()
}
```
{% endtab %}

{% endtabs %}

`ScalarQuantizer` takes the following parameters

- `inputCol` - a vector, float array or double array column. Sparse vectors are not supported

- `outputCol` - the column the quantized vectors are written to

- `confidenceInterval` - the share of the values that falls within the range, centered on the median. The values outside
  it are clamped to the ends of the range. Defaults to 0.9999

- `sampleSize` - the number of vectors the range is computed from. Fitting on more vectors than this computes the range
  from a random sample. Defaults to 25000

- `seed` - the seed of the random sample

`HnswSimilarity` and `BruteForceSimilarity` search quantized vectors with the `euclidean` and `inner-product` distance
functions. Cosine distance cannot be used with quantized vectors, but normalizing the vectors with `Normalizer` before
quantizing them and searching by `inner-product` gives the same ranking. It is also more accurate than quantizing
vectors of different lengths, because all normalized vectors fit the range equally well.

The quantizer model marks its output column, and the index model rejects queries that were quantized by a quantizer
model that encodes differently from the one that quantized the items. Spark drops this mark in some operations, for
example in SQL expressions, UDFs and some table formats. The index model then logs a warning and searches the queries
without the check.

A pipeline model saves and loads the quantizer model together with the index. `closing_stages` in Python and
`PipelineModels.closeable` in Scala close every stage of a pipeline model that holds resources, such as the index model.

Measured on a laptop with indices that use `m` 16 and `efConstruction` 200, quantization made indices 1.6 to 3.1 times
smaller and searches about twice as fast, and lowered recall@10 at the same `ef` by 0.7 to 1.3 points. The saving grows
with the number of dimensions, because the links between items in the graph take the same memory either way.

| Dataset                      | Memory per item, float → quantized | Recall@10 at `ef` 320, float → quantized |
|------------------------------|------------------------------------|------------------------------------------|
| SIFT, 128 dimensions         | 805 → 445 bytes                    | 0.998 → 0.985                            |
| GloVe, 100 dimensions        | 705 → 433 bytes                    | 0.900 → 0.890                            |
| NYTimes, 256 dimensions      | 1,329 → 585 bytes                  | 0.916 → 0.905                            |
| arXiv titles, 768 dimensions | 3,365 → 1,085 bytes                | 0.993 → 0.985                            |

To measure the accuracy quantization costs on your own data, compare a `BruteForceSimilarity` on the quantized vectors
with one on the original vectors, as described in
[Measuring recall and speed]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}). The
`hnswlib-examples-pyspark-quantization` example compares a quantized and an unquantized index of word vectors on a
laptop.

## Using fewer links

A lower `m` gives every item fewer links, which saves memory regardless of the vectors, but finds fewer of the true
nearest neighbors. It matters most when the vectors are small, for example after quantization. Measure the recall
at the lower `m`, and raise `ef` if needed.

## Spreading the index over more executors

More partitions make each partition smaller, so each executor needs less memory, but every query then searches more
partitions, see
[Use few large partitions]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#use-few-large-partitions).
When the items need dozens of partitions,
[partitioning by similarity]({{ site.baseurl }}{% link docs/user_guide/partitioning.md %}) lets each query search only a
few of them.