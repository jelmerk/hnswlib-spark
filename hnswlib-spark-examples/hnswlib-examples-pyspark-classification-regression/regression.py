import argparse
import os
import tarfile
import time
import urllib.request

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_hnsw.knn import HnswRegressor
from pyspark_hnsw.tuning import ClosingCrossValidator
from pyspark_hnsw.util import closing_stages

DATA_URL = "https://ndownloader.figshare.com/files/5976036"

COLUMNS = [
    "longitude",
    "latitude",
    "housing_median_age",
    "total_rooms",
    "total_bedrooms",
    "population",
    "households",
    "median_income",
    "median_house_value",
]

FEATURES = COLUMNS[:-1]


def download(data_dir: str) -> str:
    path = os.path.join(data_dir, "cal_housing.data")
    if not os.path.exists(path):
        os.makedirs(data_dir, exist_ok=True)
        archive = os.path.join(data_dir, "cal_housing.tgz")
        if not os.path.exists(archive):
            print(f"Downloading California housing to {archive}")
            urllib.request.urlretrieve(DATA_URL, archive)
        with tarfile.open(archive) as tar:
            member = tar.getmember("CaliforniaHousing/cal_housing.data")
            with tar.extractfile(member) as source, open(path, "wb") as target:
                target.write(source.read())
    return path


def read_houses(spark: SparkSession, path: str) -> DataFrame:
    schema = ", ".join(f"{column} double" for column in COLUMNS)
    return (
        spark.read.csv(path, schema=schema)
        .withColumn("id", F.monotonically_increasing_id())
        .withColumn("label", F.col("median_house_value") / 100000)
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Predict California house values from their nearest neighbors")
    parser.add_argument("--jar", required=True, help="hnswlib-spark assembly jar for Spark 3.5")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--threads", type=int, default=max(1, (os.cpu_count() or 2) // 2 - 1))
    args = parser.parse_args()

    os.environ.pop("SPARK_HOME", None)

    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.jars", args.jar)
        .config("spark.driver.extraJavaOptions", "--add-modules jdk.incubator.vector")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    houses = read_houses(spark, download(args.data_dir))
    train, test = houses.randomSplit([0.8, 0.2], seed=42)
    train, test = train.cache(), test.cache()
    print(f"Read {train.count()} training and {test.count()} test districts")

    assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)

    regressor = HnswRegressor(
        identifierCol="id",
        featuresCol="features",
        distanceFunction="euclidean",
        numPartitions=args.partitions,
        numThreads=args.threads,
    )

    grid = (
        ParamGridBuilder()
        .addGrid(regressor.k, [5, 10, 20, 40])
        .addGrid(regressor.weighting, ["uniform", "distance"])
        .build()
    )

    evaluator = RegressionEvaluator(metricName="rmse")

    validator = ClosingCrossValidator(
        estimator=Pipeline(stages=[assembler, scaler, regressor]),
        estimatorParamMaps=grid,
        evaluator=evaluator,
        numFolds=3,
        seed=42,
    )

    start = time.time()
    tuned = validator.fit(train)
    print(f"Cross validated {len(grid)} param maps in {time.time() - start:.0f} s")

    print("Mean RMSE in 100,000 $ per param map")
    for params, rmse in sorted(zip(grid, tuned.avgMetrics), key=lambda pair: pair[1]):
        print(f"  k {params[regressor.k]:>2}, {params[regressor.weighting]:<8} weighting  {rmse:.3f}")

    with closing_stages(tuned.bestModel) as model:
        predictions = model.transform(test).cache()
        print(f"Test RMSE of the best nearest neighbors model: {evaluator.evaluate(predictions):.3f}")

        print("A few predictions")
        for row in predictions.select("latitude", "longitude", "label", "prediction").limit(5).collect():
            print(
                f"  district at {row['latitude']:.2f}, {row['longitude']:.2f}: "
                f"predicted {row['prediction'] * 100000:>9,.0f} $, actual {row['label'] * 100000:>9,.0f} $"
            )

    linear = Pipeline(stages=[assembler, LinearRegression(featuresCol="raw_features")]).fit(train)
    print(f"Test RMSE of linear regression for comparison: {evaluator.evaluate(linear.transform(test)):.3f}")

    spark.stop()


if __name__ == "__main__":
    main()
