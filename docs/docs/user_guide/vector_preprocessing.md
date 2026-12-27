---
title: Vector preprocessing
parent: User guide
nav_order: 5
---

# Vector preprocessing

## Converting vectors

Hnswlib Spark supports MLlib vectors, float arrays, and double arrays as features. MLlib vectors use the most memory, 
double arrays use less, and float arrays use the least but with lower precision, affecting accuracy.
`VectorConverter` allows conversion between these types.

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

`outputType` must be one of `array<float>`, `array<double>` or `vector`

## Normalizing vectors

By normalizing vectors to unit length, inner product search can be used to achieve the same results as cosine distance
since the cosine similarity between two normalized vectors is directly proportional to their inner product. 
This approach avoids the computational overhead of explicitly computing cosine distances, making queries faster and 
more efficient.

{% tabs example_9 %}

{% tab example_9 python %}
```python
from pyspark_hnsw.linalg import Normalizer

normalizer = Normalizer(inputCol="vector", outputCol="normalized_vector")

normalizer.transform(items)

```
{% endtab %}

{% tab example_9 scala %}
```scala
import com.github.jelmerk.spark.linalg.Normalizer

val normalizer = new Normalizer()
  .setInputCol("features")
  .setOutputCol("normalizedFeatures")

normalizer.transform(items)
```
{% endtab %}

{% endtabs %}

## Quantizing vectors

Vectors take most of the memory of an index. `ScalarQuantizer` stores them in one byte per dimension instead of four or
eight, which makes indices smaller and searches faster at the cost of a little accuracy. It fits a single range on a
sample of the values of all dimensions and maps each value to one of 256 steps within that range.

Quantize the items and the queries with the same fitted quantizer model. In a pipeline that happens automatically, because
the fitted pipeline model sends the queries through the same stages as the items.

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
quantizing them and searching by `inner-product` gives the same ranking. It is also more accurate than quantizing vectors
of different lengths, because all normalized vectors fit the range equally well.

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
with one on the original vectors, as described in [Evaluating index accuracy]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}). The
`hnswlib-examples-pyspark-quantization` example compares a quantized and an unquantized index of word vectors on a
laptop.
