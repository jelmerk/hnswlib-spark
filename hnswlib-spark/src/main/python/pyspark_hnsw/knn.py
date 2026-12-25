from typing import Any, Dict, TypeVar

from pyspark.ml.wrapper import JavaEstimator, JavaModel
from pyspark.ml.param.shared import (
    Params,
    Param,
    HasFeaturesCol,
    HasLabelCol,
    HasPredictionCol,
    HasProbabilityCol,
    HasRawPredictionCol,
    HasWeightCol,
    TypeConverters,
)
from pyspark.mllib.common import inherit_doc
from pyspark.sql import DataFrame

# noinspection PyProtectedMember
from pyspark import keyword_only

from pyspark.ml.util import JavaMLWritable
from pyspark_hnsw.util import HnswLibMLReader, HnswLibMLReadable, _without_none


__all__ = [
    "HnswSimilarity",
    "HnswSimilarityModel",
    "HnswClassifier",
    "HnswClassificationModel",
    "HnswRegressor",
    "HnswRegressionModel",
    "BruteForceSimilarity",
    "BruteForceSimilarityModel",
    "BruteForceClassifier",
    "BruteForceClassificationModel",
    "BruteForceRegressor",
    "BruteForceRegressionModel",
    "HnswLibMLReader",
]

P = TypeVar("P", bound=Params)


class KnnModel(JavaModel):
    def partitionSummaries(self) -> DataFrame:
        assert self._java_obj is not None
        return self._call_java("partitionSummaries")

    def close(self) -> None:
        """
        Releases the spark resources associated with this model and its copies. Afterward none of them can be used.
        """
        assert self._java_obj is not None
        self._java_obj.close()

    def isClosed(self) -> bool:
        assert self._java_obj is not None
        return self._java_obj.isClosed()

    def __enter__(self) -> "KnnModel":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


# noinspection PyPep8Naming
@inherit_doc
class _KnnModelParams(HasFeaturesCol, HasPredictionCol):
    """
    Params for knn models.
    """

    queryPartitionsCol: Param[str] = Param(
        Params._dummy(),
        "queryPartitionsCol",
        "the column name for the query partitions",
        typeConverter=TypeConverters.toString,
    )

    queryIdentifierCol: Param[str] = Param(
        Params._dummy(),
        "queryIdentifierCol",
        "the column name for the query identifier, a neighbor with the same identifier as the query is left out",
        typeConverter=TypeConverters.toString,
    )

    k: Param[int] = Param(
        Params._dummy(),
        "k",
        "number of neighbors to find",
        typeConverter=TypeConverters.toInt,
    )

    def __init__(self, *args: Any) -> None:
        super(_KnnModelParams, self).__init__(*args)
        self._setDefault(k=5)

    def getQueryPartitionsCol(self) -> str:
        """
        Gets the value of queryPartitionsCol or its default value.
        """
        return self.getOrDefault(self.queryPartitionsCol)

    def getQueryIdentifierCol(self) -> str:
        """
        Gets the value of queryIdentifierCol or its default value.
        """
        return self.getOrDefault(self.queryIdentifierCol)

    def getK(self) -> int:
        """
        Gets the value of k or its default value.
        """
        return self.getOrDefault(self.k)


# noinspection PyPep8Naming
@inherit_doc
class _KnnParams(_KnnModelParams):
    """
    Params for knn algorithms.
    """

    numThreads: Param[int] = Param(
        Params._dummy(),
        "numThreads",
        "number of threads to use",
        typeConverter=TypeConverters.toInt,
    )

    numReplicas: Param[int] = Param(
        Params._dummy(),
        "numReplicas",
        "number of index replicas to create when querying",
        typeConverter=TypeConverters.toInt,
    )

    identifierCol: Param[str] = Param(
        Params._dummy(),
        "identifierCol",
        "the column name for the row identifier",
        typeConverter=TypeConverters.toString,
    )

    partitionCol: Param[str] = Param(
        Params._dummy(),
        "partitionCol",
        "the column name for the partition",
        typeConverter=TypeConverters.toString,
    )

    initialModelPath: Param[str] = Param(
        Params._dummy(),
        "initialModelPath",
        "path to the initial model",
        typeConverter=TypeConverters.toString,
    )

    numPartitions: Param[int] = Param(
        Params._dummy(),
        "numPartitions",
        "number of partitions",
        typeConverter=TypeConverters.toInt,
    )

    distanceFunction: Param[str] = Param(
        Params._dummy(),
        "distanceFunction",
        "distance function, one of bray-curtis, canberra, cosine, correlation, "
        + "euclidean, inner-product, manhattan or the fully qualified classname "
        + "of a distance function",
        typeConverter=TypeConverters.toString,
    )

    def __init__(self, *args: Any) -> None:
        super(_KnnParams, self).__init__(*args)
        self._setDefault(identifierCol="id", distanceFunction="cosine", numReplicas=0)

    def getNumThreads(self) -> int:
        """
        Gets the value of numThreads.
        """
        return self.getOrDefault(self.numThreads)

    def getNumReplicas(self) -> int:
        """
        Gets the value of numReplicas or its default value.
        """
        return self.getOrDefault(self.numReplicas)

    def getIdentifierCol(self) -> str:
        """
        Gets the value of identifierCol or its default value.
        """
        return self.getOrDefault(self.identifierCol)

    def getPartitionCol(self) -> str:
        """
        Gets the value of partitionCol or its default value.
        """
        return self.getOrDefault(self.partitionCol)

    def getInitialModelPath(self) -> str:
        """
        Gets the value of initialModelPath or its default value.
        """
        return self.getOrDefault(self.initialModelPath)

    def getNumPartitions(self) -> int:
        """
        Gets the value of numPartitions or its default value.
        """
        return self.getOrDefault(self.numPartitions)

    def getDistanceFunction(self) -> str:
        """
        Gets the value of distanceFunction or its default value.
        """
        return self.getOrDefault(self.distanceFunction)


# noinspection PyPep8Naming
@inherit_doc
class _HnswModelParams(_KnnModelParams):
    """
    Params for :py:class:`Hnsw` and :py:class:`HnswModel`.
    """


# noinspection PyPep8Naming
@inherit_doc
class _HnswParams(_HnswModelParams, _KnnParams):
    """
    Params for :py:class:`Hnsw`.
    """

    ef: Param[int] = Param(
        Params._dummy(),
        "ef",
        "size of the dynamic list for the nearest neighbors (used during the search)",
        typeConverter=TypeConverters.toInt,
    )

    m: Param[int] = Param(
        Params._dummy(),
        "m",
        "number of bi-directional links created for every new element during construction",
        typeConverter=TypeConverters.toInt,
    )

    efConstruction: Param[int] = Param(
        Params._dummy(),
        "efConstruction",
        "has the same meaning as ef, but controls the index time / index precision",
        typeConverter=TypeConverters.toInt,
    )

    def __init__(self, *args: Any) -> None:
        super(_HnswParams, self).__init__(*args)
        self._setDefault(m=16, ef=200, efConstruction=200)

    def getEf(self) -> int:
        """
        Gets the value of ef or its default value.
        """
        return self.getOrDefault(self.ef)

    def getM(self) -> int:
        """
        Gets the value of m or its default value.
        """
        return self.getOrDefault(self.m)

    def getEfConstruction(self) -> int:
        """
        Gets the value of efConstruction or its default value.
        """
        return self.getOrDefault(self.efConstruction)


# noinspection PyPep8Naming
class BruteForceSimilarityModel(
    KnnModel,
    _KnnModelParams,
    JavaMLWritable,
    HnswLibMLReadable["BruteForceSimilarityModel"],
):
    """
    Model fitted by BruteForce.
    """

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarityModel"

    def setQueryPartitionsCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setQueryIdentifierCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`queryIdentifierCol`.
        """
        return self._set(queryIdentifierCol=value)

    def setK(self, value: int) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`k`.
        """
        return self._set(k=value)

    def setPredictionCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`predictionCol`.
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`featuresCol`.
        """
        return self._set(featuresCol=value)


# noinspection PyPep8Naming
@inherit_doc
class BruteForceSimilarity(
    JavaEstimator[BruteForceSimilarityModel],
    _KnnParams,
    JavaMLWritable,
    HnswLibMLReadable["BruteForceSimilarity"],
):
    """
    Exact nearest neighbour search.
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarity"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ):
        super(BruteForceSimilarity, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setIdentifierCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`identifierCol`.
        """
        return self._set(identifierCol=value)

    def setPartitionCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`partitionCol`.
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setQueryIdentifierCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`queryIdentifierCol`.
        """
        return self._set(queryIdentifierCol=value)

    def setNumThreads(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`numThreads`.
        """
        return self._set(numThreads=value)

    def setNumPartitions(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`numPartitions`.
        """
        return self._set(numPartitions=value)

    def setNumReplicas(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`numReplicas`.
        """
        return self._set(numReplicas=value)

    def setK(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`k`.
        """
        return self._set(k=value)

    def setDistanceFunction(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`distanceFunction`.
        """
        return self._set(distanceFunction=value)

    def setInitialModelPath(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`initialModelPath`.
        """
        return self._set(initialModelPath=value)

    def setPredictionCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`predictionCol`.
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`featuresCol`.
        """
        return self._set(featuresCol=value)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol="id",
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        partitionCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ) -> "BruteForceSimilarity":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> BruteForceSimilarityModel:
        return BruteForceSimilarityModel(java_model)


# noinspection PyPep8Naming
class HnswSimilarityModel(
    KnnModel,
    _HnswModelParams,
    JavaMLWritable,
    HnswLibMLReadable["HnswSimilarityModel"],
):
    """
    Model fitted by Hnsw.
    """

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswSimilarityModel"

    def setQueryPartitionsCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setQueryIdentifierCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`queryIdentifierCol`.
        """
        return self._set(queryIdentifierCol=value)

    def setK(self, value: int) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`k`.
        """
        return self._set(k=value)

    def setPredictionCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`predictionCol`.
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`featuresCol`.
        """
        return self._set(featuresCol=value)


# noinspection PyPep8Naming
@inherit_doc
class HnswSimilarity(
    JavaEstimator[HnswSimilarityModel],
    _HnswParams,
    JavaMLWritable,
    HnswLibMLReadable["HnswSimilarity"],
):
    """
    Approximate nearest neighbour search.
    """

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswSimilarity"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        m=16,
        ef=200,
        efConstruction=200,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ):
        super(HnswSimilarity, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setIdentifierCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`identifierCol`.
        """
        return self._set(identifierCol=value)

    def setPartitionCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`partitionCol`.
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setQueryIdentifierCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`queryIdentifierCol`.
        """
        return self._set(queryIdentifierCol=value)

    def setNumThreads(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`numThreads`.
        """
        return self._set(numThreads=value)

    def setNumPartitions(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`numPartitions`.
        """
        return self._set(numPartitions=value)

    def setNumReplicas(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`numReplicas`.
        """
        return self._set(numReplicas=value)

    def setK(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`k`.
        """
        return self._set(k=value)

    def setDistanceFunction(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`distanceFunction`.
        """
        return self._set(distanceFunction=value)

    def setM(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`m`.
        """
        return self._set(m=value)

    def setEf(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`ef`.
        """
        return self._set(ef=value)

    def setEfConstruction(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`efConstruction`.
        """
        return self._set(efConstruction=value)

    def setInitialModelPath(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`initialModelPath`.
        """
        return self._set(initialModelPath=value)

    def setPredictionCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`predictionCol`.
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`featuresCol`.
        """
        return self._set(featuresCol=value)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        m=16,
        ef=200,
        efConstruction=200,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ) -> "HnswSimilarity":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> HnswSimilarityModel:
        return HnswSimilarityModel(java_model)


# noinspection PyPep8Naming
@inherit_doc
class _KnnPredictionModelParams(_KnnModelParams):
    """
    Params for knn classifiers, knn regressors and their models.
    """

    weighting: Param[str] = Param(
        Params._dummy(),
        "weighting",
        "how the votes of the neighbors are weighted, uniform or distance",
        typeConverter=TypeConverters.toString,
    )

    neighborsCol: Param[str] = Param(
        Params._dummy(),
        "neighborsCol",
        "the column name for the neighbors of the query",
        typeConverter=TypeConverters.toString,
    )

    def __init__(self, *args: Any) -> None:
        super(_KnnPredictionModelParams, self).__init__(*args)
        self._setDefault(weighting="uniform")

    def getWeighting(self) -> str:
        """
        Gets the value of weighting or its default value.
        """
        return self.getOrDefault(self.weighting)

    def getNeighborsCol(self) -> str:
        """
        Gets the value of neighborsCol or its default value.
        """
        return self.getOrDefault(self.neighborsCol)


# noinspection PyPep8Naming
@inherit_doc
class _KnnClassificationModelParams(
    _KnnPredictionModelParams, HasRawPredictionCol, HasProbabilityCol
):
    """
    Params for knn classifiers and their models.
    """


# noinspection PyPep8Naming
@inherit_doc
class _KnnRegressionModelParams(_KnnPredictionModelParams):
    """
    Params for knn regressors and their models.
    """


# noinspection PyPep8Naming
class _KnnModelSetters:
    """
    Setters for the params of knn models.
    """

    def setQueryPartitionsCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setQueryIdentifierCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`queryIdentifierCol`.
        """
        return self._set(queryIdentifierCol=value)

    def setK(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`k`.
        """
        return self._set(k=value)

    def setPredictionCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`predictionCol`.
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`featuresCol`.
        """
        return self._set(featuresCol=value)


# noinspection PyPep8Naming
class _KnnPredictionModelSetters(_KnnModelSetters):
    """
    Setters for the params of knn classification and regression models.
    """

    def setWeighting(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`weighting`.
        """
        return self._set(weighting=value)

    def setNeighborsCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`neighborsCol`.
        """
        return self._set(neighborsCol=value)


# noinspection PyPep8Naming
class _KnnClassificationModelSetters(_KnnPredictionModelSetters):
    """
    Setters for the params of knn classification models.
    """

    def setRawPredictionCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`rawPredictionCol`.
        """
        return self._set(rawPredictionCol=value)

    def setProbabilityCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`probabilityCol`.
        """
        return self._set(probabilityCol=value)


# noinspection PyPep8Naming
class _KnnPredictorSetters(_KnnPredictionModelSetters):
    """
    Setters for the params of knn classifiers and regressors.
    """

    def setIdentifierCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`identifierCol`.
        """
        return self._set(identifierCol=value)

    def setPartitionCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`partitionCol`.
        """
        return self._set(partitionCol=value)

    def setNumThreads(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`numThreads`.
        """
        return self._set(numThreads=value)

    def setNumPartitions(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`numPartitions`.
        """
        return self._set(numPartitions=value)

    def setNumReplicas(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`numReplicas`.
        """
        return self._set(numReplicas=value)

    def setDistanceFunction(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`distanceFunction`.
        """
        return self._set(distanceFunction=value)

    def setInitialModelPath(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`initialModelPath`.
        """
        return self._set(initialModelPath=value)

    def setLabelCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`labelCol`.
        """
        return self._set(labelCol=value)

    def setWeightCol(self: P, value: str) -> P:
        """
        Sets the value of :py:attr:`weightCol`.
        """
        return self._set(weightCol=value)


# noinspection PyPep8Naming
class _KnnClassifierSetters(_KnnPredictorSetters, _KnnClassificationModelSetters):
    """
    Setters for the params of knn classifiers.
    """


# noinspection PyPep8Naming
class _HnswSetters:
    """
    Setters for the params of hnsw estimators.
    """

    def setM(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`m`.
        """
        return self._set(m=value)

    def setEf(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`ef`.
        """
        return self._set(ef=value)

    def setEfConstruction(self: P, value: int) -> P:
        """
        Sets the value of :py:attr:`efConstruction`.
        """
        return self._set(efConstruction=value)


class KnnClassificationModel(KnnModel):
    @property
    def numClasses(self) -> int:
        """
        Number of classes the model predicts.
        """
        assert self._java_obj is not None
        return self._call_java("numClasses")


# noinspection PyPep8Naming
class HnswClassificationModel(
    KnnClassificationModel,
    _KnnClassificationModelParams,
    _KnnClassificationModelSetters,
    JavaMLWritable,
    HnswLibMLReadable["HnswClassificationModel"],
):
    """
    Model fitted by HnswClassifier.
    """

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswClassificationModel"


# noinspection PyPep8Naming
@inherit_doc
class HnswClassifier(
    JavaEstimator[HnswClassificationModel],
    _HnswParams,
    _KnnClassificationModelParams,
    HasLabelCol,
    HasWeightCol,
    _HnswSetters,
    _KnnClassifierSetters,
    JavaMLWritable,
    HnswLibMLReadable["HnswClassifier"],
):
    """
    Classifies items by a vote of their approximate nearest neighbours.
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswClassifier"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        rawPredictionCol="rawPrediction",
        probabilityCol="probability",
        m=16,
        ef=200,
        efConstruction=200,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ):
        super(HnswClassifier, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        rawPredictionCol="rawPrediction",
        probabilityCol="probability",
        m=16,
        ef=200,
        efConstruction=200,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ) -> "HnswClassifier":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> HnswClassificationModel:
        return HnswClassificationModel(java_model)


# noinspection PyPep8Naming
class HnswRegressionModel(
    KnnModel,
    _KnnRegressionModelParams,
    _KnnPredictionModelSetters,
    JavaMLWritable,
    HnswLibMLReadable["HnswRegressionModel"],
):
    """
    Model fitted by HnswRegressor.
    """

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswRegressionModel"


# noinspection PyPep8Naming
@inherit_doc
class HnswRegressor(
    JavaEstimator[HnswRegressionModel],
    _HnswParams,
    _KnnRegressionModelParams,
    HasLabelCol,
    HasWeightCol,
    _HnswSetters,
    _KnnPredictorSetters,
    JavaMLWritable,
    HnswLibMLReadable["HnswRegressor"],
):
    """
    Predicts a value for items from the labels of their approximate nearest neighbours.
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswRegressor"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        m=16,
        ef=200,
        efConstruction=200,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ):
        super(HnswRegressor, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        m=16,
        ef=200,
        efConstruction=200,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ) -> "HnswRegressor":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> HnswRegressionModel:
        return HnswRegressionModel(java_model)


# noinspection PyPep8Naming
class BruteForceClassificationModel(
    KnnClassificationModel,
    _KnnClassificationModelParams,
    _KnnClassificationModelSetters,
    JavaMLWritable,
    HnswLibMLReadable["BruteForceClassificationModel"],
):
    """
    Model fitted by BruteForceClassifier.
    """

    _java_class = (
        "com.github.jelmerk.spark.knn.bruteforce.BruteForceClassificationModel"
    )


# noinspection PyPep8Naming
@inherit_doc
class BruteForceClassifier(
    JavaEstimator[BruteForceClassificationModel],
    _KnnParams,
    _KnnClassificationModelParams,
    HasLabelCol,
    HasWeightCol,
    _KnnClassifierSetters,
    JavaMLWritable,
    HnswLibMLReadable["BruteForceClassifier"],
):
    """
    Classifies items by a vote of their exact nearest neighbours.
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceClassifier"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        rawPredictionCol="rawPrediction",
        probabilityCol="probability",
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ):
        super(BruteForceClassifier, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        rawPredictionCol="rawPrediction",
        probabilityCol="probability",
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ) -> "BruteForceClassifier":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> BruteForceClassificationModel:
        return BruteForceClassificationModel(java_model)


# noinspection PyPep8Naming
class BruteForceRegressionModel(
    KnnModel,
    _KnnRegressionModelParams,
    _KnnPredictionModelSetters,
    JavaMLWritable,
    HnswLibMLReadable["BruteForceRegressionModel"],
):
    """
    Model fitted by BruteForceRegressor.
    """

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceRegressionModel"


# noinspection PyPep8Naming
@inherit_doc
class BruteForceRegressor(
    JavaEstimator[BruteForceRegressionModel],
    _KnnParams,
    _KnnRegressionModelParams,
    HasLabelCol,
    HasWeightCol,
    _KnnPredictorSetters,
    JavaMLWritable,
    HnswLibMLReadable["BruteForceRegressor"],
):
    """
    Predicts a value for items from the labels of their exact nearest neighbours.
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceRegressor"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ):
        super(BruteForceRegressor, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol="id",
        partitionCol=None,
        queryPartitionsCol=None,
        queryIdentifierCol=None,
        numThreads=None,
        featuresCol="features",
        predictionCol="prediction",
        labelCol="label",
        weightCol=None,
        weighting="uniform",
        neighborsCol=None,
        numPartitions=None,
        numReplicas=0,
        k=5,
        distanceFunction="cosine",
        initialModelPath=None,
    ) -> "BruteForceRegressor":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> BruteForceRegressionModel:
        return BruteForceRegressionModel(java_model)


HnswSimilarityModelImpl = HnswSimilarityModel
HnswClassificationModelImpl = HnswClassificationModel
HnswRegressionModelImpl = HnswRegressionModel
BruteForceSimilarityModelImpl = BruteForceSimilarityModel
BruteForceClassificationModelImpl = BruteForceClassificationModel
BruteForceRegressionModelImpl = BruteForceRegressionModel
