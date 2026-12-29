from typing import TYPE_CHECKING, Any, Dict, Optional

from pyspark.ml.wrapper import JavaEstimator, JavaModel
from pyspark.ml.param.shared import (
    Params,
    Param,
    HasFeaturesCol,
    HasPredictionCol,
    TypeConverters,
)
from pyspark.mllib.common import inherit_doc
from pyspark.sql import DataFrame

# noinspection PyProtectedMember
from pyspark import keyword_only

from pyspark.ml.util import JavaMLWritable
from pyspark_hnsw.util import HnswLibMLReader, HnswLibMLReadable, _without_none

if TYPE_CHECKING:
    from py4j.java_gateway import JavaObject


__all__ = [
    "HnswSimilarity",
    "HnswSimilarityModel",
    "BruteForceSimilarity",
    "BruteForceSimilarityModel",
    "HnswLibMLReader",
]


class KnnModel(JavaModel):
    """
    Base class for nearest neighbor search models.

    .. versionadded:: 2.0.0
    """

    def partitionSummaries(self) -> DataFrame:
        """
        Returns a DataFrame with a row for each partition: the number of items in it (``size``), the approximate heap
        memory its index uses in bytes (``ramBytesUsed``), the number of searches its replicas answered since the model
        was created (``numSearches``), the time they spent on them in milliseconds (``searchMillis``), and the hosts
        serving its replicas.

        .. versionadded:: 2.0.0
        """
        assert self._java_obj is not None
        return self._call_java("partitionSummaries")

    def close(self) -> None:
        """
        Releases the spark resources associated with this model and its copies. Afterward none of them can be used.

        .. versionadded:: 2.0.0
        """
        assert self._java_obj is not None
        self._java_obj.close()

    def isClosed(self) -> bool:
        """
        Whether :py:meth:`close` was called on this model or one of its copies.

        .. versionadded:: 2.0.0
        """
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
        "column name for the partitions to search for each query, an array of integers. When unset, every query "
        + "searches every partition",
        typeConverter=TypeConverters.toString,
    )

    k: Param[int] = Param(
        Params._dummy(),
        "k",
        "number of nearest neighbors to return (> 0)",
        typeConverter=TypeConverters.toInt,
    )

    def __init__(self, *args: Any) -> None:
        super(_KnnModelParams, self).__init__(*args)
        self._setDefault(k=5)

    def getQueryPartitionsCol(self) -> str:
        """
        Gets the value of queryPartitionsCol or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.queryPartitionsCol)

    def getK(self) -> int:
        """
        Gets the value of k or its default value.

        .. versionadded:: 2.0.0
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
        "number of cores each partition is built and searched with (> 0). Cannot exceed the number of cores of an "
        + "executor, and is best set to it",
        typeConverter=TypeConverters.toInt,
    )

    numReplicas: Param[int] = Param(
        Params._dummy(),
        "numReplicas",
        "number of additional copies of each partition (>= 0). More replicas search more queries at the same time, "
        + "but every replica takes the memory and the numThreads cores of its partition",
        typeConverter=TypeConverters.toInt,
    )

    identifierCol: Param[str] = Param(
        Params._dummy(),
        "identifierCol",
        "column name for the identifier of an item, a long, int or string",
        typeConverter=TypeConverters.toString,
    )

    partitionCol: Param[str] = Param(
        Params._dummy(),
        "partitionCol",
        "column name for the partition of each item, an integer between 0 and numPartitions - 1. When unset, items "
        + "are spread over the partitions by their identifier",
        typeConverter=TypeConverters.toString,
    )

    initialModelPath: Param[str] = Param(
        Params._dummy(),
        "initialModelPath",
        "path of a saved model to add the items to. All the items of the saved model are included in the fitted "
        + "model",
        typeConverter=TypeConverters.toString,
    )

    numPartitions: Param[int] = Param(
        Params._dummy(),
        "numPartitions",
        "number of partitions the index is split into (> 0)",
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

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.numThreads)

    def getNumReplicas(self) -> int:
        """
        Gets the value of numReplicas or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.numReplicas)

    def getIdentifierCol(self) -> str:
        """
        Gets the value of identifierCol or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.identifierCol)

    def getPartitionCol(self) -> str:
        """
        Gets the value of partitionCol or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.partitionCol)

    def getInitialModelPath(self) -> str:
        """
        Gets the value of initialModelPath or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.initialModelPath)

    def getNumPartitions(self) -> int:
        """
        Gets the value of numPartitions or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.numPartitions)

    def getDistanceFunction(self) -> str:
        """
        Gets the value of distanceFunction or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.distanceFunction)


# noinspection PyPep8Naming
@inherit_doc
class _HnswModelParams(_KnnModelParams):
    """
    Params for :py:class:`HnswSimilarity` and :py:class:`HnswSimilarityModel`.
    """


# noinspection PyPep8Naming
@inherit_doc
class _HnswParams(_HnswModelParams, _KnnParams):
    """
    Params for :py:class:`HnswSimilarity`.
    """

    ef: Param[int] = Param(
        Params._dummy(),
        "ef",
        "length of the list of nearest items while searching (> 0). Higher values find more of the true nearest "
        + "neighbors, but search slower",
        typeConverter=TypeConverters.toInt,
    )

    m: Param[int] = Param(
        Params._dummy(),
        "m",
        "maximum number of links of an item, 2 * m in the bottom layer (> 0). Higher values find more of the true "
        + "nearest neighbors, but use more memory and take longer to build. Cannot be changed when adding items to an "
        + "initial model",
        typeConverter=TypeConverters.toInt,
    )

    efConstruction: Param[int] = Param(
        Params._dummy(),
        "efConstruction",
        "length of the list of nearest items while building (> 0). Higher values build a better graph, but take "
        + "longer to build. Cannot be changed when adding items to an initial model",
        typeConverter=TypeConverters.toInt,
    )

    def __init__(self, *args: Any) -> None:
        super(_HnswParams, self).__init__(*args)
        self._setDefault(m=16, ef=200, efConstruction=200)

    def getEf(self) -> int:
        """
        Gets the value of ef or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.ef)

    def getM(self) -> int:
        """
        Gets the value of m or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.m)

    def getEfConstruction(self) -> int:
        """
        Gets the value of efConstruction or its default value.

        .. versionadded:: 2.0.0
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
    Model fitted by :py:class:`BruteForceSimilarity`. Its ``transform`` adds a column, set with
    :py:attr:`predictionCol`, holding the :py:attr:`k` nearest items of each query as an array of structs with a
    ``neighbor`` and a ``distance`` field, nearest first.

    The partitions of the index are served by long running Spark tasks that each occupy :py:attr:`numThreads` cores
    until the model is closed. Call :py:meth:`close`, or use the model as a context manager, when it is no longer
    needed.

    .. versionadded:: 2.0.0
    """

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarityModel"

    def setQueryPartitionsCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(queryPartitionsCol=value)

    def setK(self, value: int) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`k`.

        .. versionadded:: 2.0.0
        """
        return self._set(k=value)

    def setPredictionCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`predictionCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "BruteForceSimilarityModel":
        """
        Sets the value of :py:attr:`featuresCol`.

        .. versionadded:: 2.0.0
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
    Exact nearest neighbor search, which compares each query with every item. Searching is slow, so it is rarely
    suitable for production use, but it finds the true nearest neighbors, which makes it useful for measuring the
    accuracy of an approximate index such as :py:class:`HnswSimilarity`.

    Fitting splits the items over :py:attr:`numPartitions` partitions and builds an index for each of them. The items
    need an identifier column, set with :py:attr:`identifierCol`, and a vector column, set with :py:attr:`featuresCol`.
    The vectors can be Spark ML vectors, float arrays, double arrays or quantized vectors.

    See `Evaluating accuracy <https://www.hnswlib-spark.org/docs/user_guide/evaluating_accuracy.html>`_.

    Examples
    --------
    >>> similarity = BruteForceSimilarity(
    ...     identifierCol="id",
    ...     featuresCol="features",
    ...     numPartitions=2,
    ...     numThreads=2,
    ...     k=10,
    ... )
    >>> with similarity.fit(items) as model:
    ...     model.transform(queries).show()

    .. versionadded:: 2.0.0
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarity"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol: str = "id",
        partitionCol: Optional[str] = None,
        queryPartitionsCol: Optional[str] = None,
        numThreads: Optional[int] = None,
        featuresCol: str = "features",
        predictionCol: str = "prediction",
        numPartitions: Optional[int] = None,
        numReplicas: int = 0,
        k: int = 5,
        distanceFunction: str = "cosine",
        initialModelPath: Optional[str] = None,
    ) -> None:
        super(BruteForceSimilarity, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setIdentifierCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`identifierCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(identifierCol=value)

    def setPartitionCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`partitionCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(queryPartitionsCol=value)

    def setNumThreads(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`numThreads`.

        .. versionadded:: 2.0.0
        """
        return self._set(numThreads=value)

    def setNumPartitions(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`numPartitions`.

        .. versionadded:: 2.0.0
        """
        return self._set(numPartitions=value)

    def setNumReplicas(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`numReplicas`.

        .. versionadded:: 2.0.0
        """
        return self._set(numReplicas=value)

    def setK(self, value: int) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`k`.

        .. versionadded:: 2.0.0
        """
        return self._set(k=value)

    def setDistanceFunction(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`distanceFunction`.

        .. versionadded:: 2.0.0
        """
        return self._set(distanceFunction=value)

    def setInitialModelPath(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`initialModelPath`.

        .. versionadded:: 2.0.0
        """
        return self._set(initialModelPath=value)

    def setPredictionCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`predictionCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "BruteForceSimilarity":
        """
        Sets the value of :py:attr:`featuresCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(featuresCol=value)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol: str = "id",
        queryPartitionsCol: Optional[str] = None,
        partitionCol: Optional[str] = None,
        numThreads: Optional[int] = None,
        featuresCol: str = "features",
        predictionCol: str = "prediction",
        numPartitions: Optional[int] = None,
        numReplicas: int = 0,
        k: int = 5,
        distanceFunction: str = "cosine",
        initialModelPath: Optional[str] = None,
    ) -> "BruteForceSimilarity":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model: "JavaObject") -> BruteForceSimilarityModel:
        return BruteForceSimilarityModel(java_model)


# noinspection PyPep8Naming
class HnswSimilarityModel(
    KnnModel,
    _HnswModelParams,
    JavaMLWritable,
    HnswLibMLReadable["HnswSimilarityModel"],
):
    """
    Model fitted by :py:class:`HnswSimilarity`. Its ``transform`` adds a column, set with :py:attr:`predictionCol`,
    holding the :py:attr:`k` nearest items of each query as an array of structs with a ``neighbor`` and a ``distance``
    field, nearest first.

    The partitions of the index are served by long running Spark tasks that each occupy :py:attr:`numThreads` cores
    until the model is closed. Call :py:meth:`close`, or use the model as a context manager, when it is no longer
    needed.

    .. versionadded:: 2.0.0
    """

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswSimilarityModel"

    def setQueryPartitionsCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(queryPartitionsCol=value)

    def setK(self, value: int) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`k`.

        .. versionadded:: 2.0.0
        """
        return self._set(k=value)

    def setPredictionCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`predictionCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "HnswSimilarityModel":
        """
        Sets the value of :py:attr:`featuresCol`.

        .. versionadded:: 2.0.0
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
    Approximate nearest neighbor search with the Hierarchical Navigable Small World (HNSW) algorithm, proposed by Malkov
    and Yashunin in `Efficient and robust approximate nearest neighbor search using Hierarchical Navigable Small World
    graphs <https://arxiv.org/abs/1603.09320>`_.

    Fitting splits the items over :py:attr:`numPartitions` partitions and builds an hnsw index for each of them. The
    items need an identifier column, set with :py:attr:`identifierCol`, and a vector column, set with
    :py:attr:`featuresCol`. The vectors can be Spark ML vectors, float arrays, double arrays or quantized vectors.
    :py:attr:`m`, :py:attr:`efConstruction` and :py:attr:`ef` trade the accuracy of the search for memory, build time
    and query time.

    See `Indexing and querying <https://www.hnswlib-spark.org/docs/user_guide/indexing_and_querying.html>`_ and
    `Tuning <https://www.hnswlib-spark.org/docs/user_guide/tuning.html>`_.

    Examples
    --------
    >>> similarity = HnswSimilarity(
    ...     identifierCol="id",
    ...     featuresCol="features",
    ...     numPartitions=2,
    ...     numThreads=2,
    ...     k=10,
    ... )
    >>> with similarity.fit(items) as model:
    ...     model.transform(queries).show()

    .. versionadded:: 2.0.0
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.hnsw.HnswSimilarity"

    # noinspection PyUnusedLocal
    @keyword_only
    def __init__(
        self,
        identifierCol: str = "id",
        partitionCol: Optional[str] = None,
        queryPartitionsCol: Optional[str] = None,
        numThreads: Optional[int] = None,
        featuresCol: str = "features",
        predictionCol: str = "prediction",
        m: int = 16,
        ef: int = 200,
        efConstruction: int = 200,
        numPartitions: Optional[int] = None,
        numReplicas: int = 0,
        k: int = 5,
        distanceFunction: str = "cosine",
        initialModelPath: Optional[str] = None,
    ) -> None:
        super(HnswSimilarity, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setIdentifierCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`identifierCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(identifierCol=value)

    def setPartitionCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`partitionCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(queryPartitionsCol=value)

    def setNumThreads(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`numThreads`.

        .. versionadded:: 2.0.0
        """
        return self._set(numThreads=value)

    def setNumPartitions(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`numPartitions`.

        .. versionadded:: 2.0.0
        """
        return self._set(numPartitions=value)

    def setNumReplicas(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`numReplicas`.

        .. versionadded:: 2.0.0
        """
        return self._set(numReplicas=value)

    def setK(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`k`.

        .. versionadded:: 2.0.0
        """
        return self._set(k=value)

    def setDistanceFunction(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`distanceFunction`.

        .. versionadded:: 2.0.0
        """
        return self._set(distanceFunction=value)

    def setM(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`m`.

        .. versionadded:: 2.0.0
        """
        return self._set(m=value)

    def setEf(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`ef`.

        .. versionadded:: 2.0.0
        """
        return self._set(ef=value)

    def setEfConstruction(self, value: int) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`efConstruction`.

        .. versionadded:: 2.0.0
        """
        return self._set(efConstruction=value)

    def setInitialModelPath(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`initialModelPath`.

        .. versionadded:: 2.0.0
        """
        return self._set(initialModelPath=value)

    def setPredictionCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`predictionCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(predictionCol=value)

    def setFeaturesCol(self, value: str) -> "HnswSimilarity":
        """
        Sets the value of :py:attr:`featuresCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(featuresCol=value)

    # noinspection PyUnusedLocal
    @keyword_only
    def setParams(
        self,
        identifierCol: str = "id",
        partitionCol: Optional[str] = None,
        queryPartitionsCol: Optional[str] = None,
        numThreads: Optional[int] = None,
        featuresCol: str = "features",
        predictionCol: str = "prediction",
        m: int = 16,
        ef: int = 200,
        efConstruction: int = 200,
        numPartitions: Optional[int] = None,
        numReplicas: int = 0,
        k: int = 5,
        distanceFunction: str = "cosine",
        initialModelPath: Optional[str] = None,
    ) -> "HnswSimilarity":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model: "JavaObject") -> HnswSimilarityModel:
        return HnswSimilarityModel(java_model)


HnswSimilarityModelImpl = HnswSimilarityModel
BruteForceSimilarityModelImpl = BruteForceSimilarityModel
