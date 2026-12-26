hnswlib-examples-pyspark-classification-regression
==================================================

## Description

Demonstrates the nearest neighbor classifier and regressor with Spark ML pipelines that run on a laptop.

`classification.py` classifies the 10,000 test images of [Fashion-MNIST](https://github.com/zalandoresearch/fashion-mnist)
by a vote of their 10 nearest neighbors among the 60,000 training images. Every image is a vector of 784 pixels.

```python
HnswClassifier(
    identifierCol="id",
    featuresCol="features",
    labelCol="label",
    distanceFunction="euclidean",
    k=10,
    weighting="distance",
)
```

The script

1. downloads Fashion-MNIST into the `data` folder
2. classifies the test images with `HnswClassifier` and with the exact `BruteForceClassifier`, and prints how long that
   takes and the accuracy of both
3. prints the accuracy per class and the most frequent mistakes

`regression.py` predicts the median house value of the districts of the
[California housing](https://www.dcc.fc.up.pt/~ltorgo/Regression/cal_data.html) dataset from the 8 numbers that
describe them, such as their location, the age of the houses and the income of the inhabitants. The numbers have
different scales, so a `StandardScaler` puts them on the same scale before the regressor compares them:

```python
pipeline = Pipeline(
    stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="raw_features"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
        HnswRegressor(identifierCol="id", featuresCol="features", distanceFunction="euclidean"),
    ]
)
```

The script

1. downloads the dataset into the `data` folder
2. tunes `k` and `weighting` with a 3-fold `ClosingCrossValidator`, which closes every model it fits except the best
   one, and prints the mean RMSE of every param map
3. prints the RMSE of the best model on the test districts and a few of its predictions
4. prints the RMSE of a linear regression for comparison

## Setting up the project

Make sure you have the following

- Java 17
- [uv](https://docs.astral.sh/uv/)

Until the classifier and regressor are released, build the hnswlib-spark jar for Spark 3.5 from the root of this
repository

    sbt uberJar/assembly

## Running the examples

The scripts ignore `SPARK_HOME` and run the Spark that comes with the `pyspark` package.

    uv run classification.py --jar ../../hnswlib-spark/target/scala-2.12/hnswlib-spark-uberjar_3_5-assembly-*.jar
    uv run regression.py --jar ../../hnswlib-spark/target/scala-2.12/hnswlib-spark-uberjar_3_5-assembly-*.jar

| option         | default                | description                                                 |
|----------------|------------------------|-------------------------------------------------------------|
| `--jar`        |                        | hnswlib-spark assembly jar for Spark 3.5                    |
| `--data-dir`   | `data`                 | folder the dataset is downloaded to                         |
| `--partitions` | `2`                    | number of index partitions                                  |
| `--threads`    | half the cores minus 1 | threads per index partition                                 |
| `--k`          | `10`                   | number of neighbors that vote, `classification.py` only     |

On an Apple M3 Pro the output of `classification.py` is

```
Read 60000 training images and 10000 test images
HnswClassifier: fitted in 18 s, classified 10000 images in 8 s
BruteForceClassifier: fitted in 1 s, classified 10000 images in 77 s
Accuracy of 10 nearest neighbors: 0.854 hnsw, 0.854 exact
Accuracy per class
  Shirt        0.606
  Coat         0.765
  Sandal       0.796
  Pullover     0.807
  T-shirt/top  0.847
  Dress        0.867
  Bag          0.954
  Sneaker      0.962
  Trouser      0.965
  Ankle boot   0.969
Most frequent mistakes
   169 Shirt taken for T-shirt/top
   128 Shirt taken for Pullover
   112 Coat taken for Pullover
```

The approximate index classifies as accurately as an exact search, about 10 times faster. Shirts are hard to tell
apart from T-shirts, pullovers and coats by their pixels.

The output of `regression.py` is

```
Read 16560 training and 4080 test districts
Cross validated 8 param maps in 58 s
Mean RMSE in 100,000 $ per param map
  k 10, distance weighting  0.619
  k 20, distance weighting  0.625
  k 10, uniform  weighting  0.626
  k  5, distance weighting  0.628
  k 20, uniform  weighting  0.633
  k  5, uniform  weighting  0.633
  k 40, distance weighting  0.639
  k 40, uniform  weighting  0.648
Test RMSE of the best nearest neighbors model: 0.612
A few predictions
  district at 41.84, -124.30: predicted   101,296 $, actual   103,600 $
  district at 40.54, -124.23: predicted    92,916 $, actual   106,700 $
  district at 41.75, -124.23: predicted    97,683 $, actual    73,200 $
  district at 40.73, -124.19: predicted   141,958 $, actual    90,100 $
  district at 40.78, -124.18: predicted    76,386 $, actual    67,000 $
Test RMSE of linear regression for comparison: 0.716
```

Districts that lie close together and have similar incomes have similar house values, which a linear model cannot
express, so the nearest neighbors predict them better.
