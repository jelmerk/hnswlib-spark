from typing import TYPE_CHECKING, Any, Dict, Optional

from pyspark.ml.param.shared import (
    HasFeaturesCol,
    HasMaxIter,
    HasSeed,
    HasTol,
    Param,
    Params,
    TypeConverters,
)
from pyspark.ml.util import JavaMLWritable
from pyspark.ml.wrapper import JavaEstimator, JavaModel
from pyspark.mllib.common import inherit_doc
from pyspark.sql import DataFrame

# noinspection PyProtectedMember
from pyspark import keyword_only

from pyspark_hnsw.util import HnswLibMLReadable, _without_none

if TYPE_CHECKING:
    from py4j.java_gateway import JavaObject

__all__ = ["BalancedPartitioner", "BalancedPartitionerModel"]


# noinspection PyPep8Naming
@inherit_doc
class _BalancedPartitionerModelParams(HasFeaturesCol):
    """
    Params for :py:class:`BalancedPartitioner` and :py:class:`BalancedPartitionerModel`.
    """

    distanceFunction: Param[str] = Param(
        Params._dummy(),
        "distanceFunction",
        "distance function the index uses, one of euclidean, cosine or inner-product. inner-product assumes vectors "
        + "of unit length",
        typeConverter=TypeConverters.toString,
    )

    partitionCol: Param[str] = Param(
        Params._dummy(),
        "partitionCol",
        "column name the partition of an item is written to",
        typeConverter=TypeConverters.toString,
    )

    queryPartitionsCol: Param[str] = Param(
        Params._dummy(),
        "queryPartitionsCol",
        "column name the partitions to search for a query are written to",
        typeConverter=TypeConverters.toString,
    )

    probeStrategy: Param[str] = Param(
        Params._dummy(),
        "probeStrategy",
        "how the partitions to search are selected, one of fixed or adaptive. fixed selects the numProbe nearest "
        + "partitions. adaptive selects every partition whose nearest cluster is within (1 + probeEpsilon) times the "
        + "distance to the nearest cluster, at least minProbe and at most maxProbe",
        typeConverter=TypeConverters.toString,
    )

    numProbe: Param[int] = Param(
        Params._dummy(),
        "numProbe",
        "number of partitions to search with the fixed strategy (> 0)",
        typeConverter=TypeConverters.toInt,
    )

    minProbe: Param[int] = Param(
        Params._dummy(),
        "minProbe",
        "minimum number of partitions to search with the adaptive strategy",
        typeConverter=TypeConverters.toInt,
    )

    maxProbe: Param[int] = Param(
        Params._dummy(),
        "maxProbe",
        "maximum number of partitions to search with the adaptive strategy",
        typeConverter=TypeConverters.toInt,
    )

    probeEpsilon: Param[float] = Param(
        Params._dummy(),
        "probeEpsilon",
        "relative distance within which the adaptive strategy searches additional partitions. A query that lies "
        + "exactly on a cluster centroid searches only minProbe partitions",
        typeConverter=TypeConverters.toFloat,
    )

    def __init__(self, *args: Any) -> None:
        super(_BalancedPartitionerModelParams, self).__init__(*args)
        self._setDefault(
            distanceFunction="cosine",
            partitionCol="partition",
            queryPartitionsCol="partitions",
            probeStrategy="adaptive",
            numProbe=4,
            minProbe=1,
            maxProbe=8,
            probeEpsilon=0.1,
        )

    def getDistanceFunction(self) -> str:
        """
        Gets the value of distanceFunction or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.distanceFunction)

    def getPartitionCol(self) -> str:
        """
        Gets the value of partitionCol or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.partitionCol)

    def getQueryPartitionsCol(self) -> str:
        """
        Gets the value of queryPartitionsCol or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.queryPartitionsCol)

    def getProbeStrategy(self) -> str:
        """
        Gets the value of probeStrategy or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.probeStrategy)

    def getNumProbe(self) -> int:
        """
        Gets the value of numProbe or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.numProbe)

    def getMinProbe(self) -> int:
        """
        Gets the value of minProbe or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.minProbe)

    def getMaxProbe(self) -> int:
        """
        Gets the value of maxProbe or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.maxProbe)

    def getProbeEpsilon(self) -> float:
        """
        Gets the value of probeEpsilon or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.probeEpsilon)


# noinspection PyPep8Naming
@inherit_doc
class _BalancedPartitionerParams(
    _BalancedPartitionerModelParams, HasSeed, HasMaxIter, HasTol
):
    """
    Params for :py:class:`BalancedPartitioner`.
    """

    numPartitions: Param[int] = Param(
        Params._dummy(),
        "numPartitions",
        "number of partitions (> 0). Must match the number of partitions of the index",
        typeConverter=TypeConverters.toInt,
    )

    numFineClusters: Param[int] = Param(
        Params._dummy(),
        "numFineClusters",
        "number of fine clusters the partitions are built from. Defaults to 64 times numPartitions",
        typeConverter=TypeConverters.toInt,
    )

    sampleFraction: Param[float] = Param(
        Params._dummy(),
        "sampleFraction",
        "fraction of items sampled to compute the fine clusters. Defaults to enough items for about 100 per "
        + "cluster, and at least 100000",
        typeConverter=TypeConverters.toFloat,
    )

    balanceTolerance: Param[float] = Param(
        Params._dummy(),
        "balanceTolerance",
        "how much larger or smaller than the average a partition can be",
        typeConverter=TypeConverters.toFloat,
    )

    splitFactor: Param[int] = Param(
        Params._dummy(),
        "splitFactor",
        "split factor. Fine clusters larger than the number of items divided by splitFactor times numPartitions "
        + "are split",
        typeConverter=TypeConverters.toInt,
    )

    maxRefinementPasses: Param[int] = Param(
        Params._dummy(),
        "maxRefinementPasses",
        "maximum number of passes that refine the partitions after packing, 0 disables refinement",
        typeConverter=TypeConverters.toInt,
    )

    twoLevelThreshold: Param[int] = Param(
        Params._dummy(),
        "twoLevelThreshold",
        "number of fine clusters above which they are computed in two levels: a coarse clustering into about the "
        + "square root of the number of fine clusters, then a clustering within each coarse cluster",
        typeConverter=TypeConverters.toInt,
    )

    centroidIndexThreshold: Param[int] = Param(
        Params._dummy(),
        "centroidIndexThreshold",
        "number of fine clusters above which nearest clusters are found with an HNSW index over the cluster "
        + "centroids. Above it, fitting with the same seed can assign items to different partitions on each run",
        typeConverter=TypeConverters.toInt,
    )

    def __init__(self, *args: Any) -> None:
        super(_BalancedPartitionerParams, self).__init__(*args)
        self._setDefault(
            balanceTolerance=0.05,
            splitFactor=8,
            maxRefinementPasses=10,
            twoLevelThreshold=1024,
            centroidIndexThreshold=4096,
            maxIter=20,
            tol=1e-4,
            seed=42,
        )

    def getNumPartitions(self) -> int:
        """
        Gets the value of numPartitions.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.numPartitions)

    def getNumFineClusters(self) -> int:
        """
        Gets the value of numFineClusters.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.numFineClusters)

    def getSampleFraction(self) -> float:
        """
        Gets the value of sampleFraction.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.sampleFraction)

    def getBalanceTolerance(self) -> float:
        """
        Gets the value of balanceTolerance or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.balanceTolerance)

    def getSplitFactor(self) -> int:
        """
        Gets the value of splitFactor or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.splitFactor)

    def getMaxRefinementPasses(self) -> int:
        """
        Gets the value of maxRefinementPasses or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.maxRefinementPasses)

    def getTwoLevelThreshold(self) -> int:
        """
        Gets the value of twoLevelThreshold or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.twoLevelThreshold)

    def getCentroidIndexThreshold(self) -> int:
        """
        Gets the value of centroidIndexThreshold or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.centroidIndexThreshold)


# noinspection PyPep8Naming
class BalancedPartitionerModel(
    JavaModel,
    _BalancedPartitionerModelParams,
    JavaMLWritable,
    HnswLibMLReadable["BalancedPartitionerModel"],
):
    """
    Model fitted by :py:class:`BalancedPartitioner`. Its ``transform`` adds a column, set with
    :py:attr:`queryPartitionsCol`, with the partitions to search for each row, nearest first, and a column, set with
    :py:attr:`partitionCol`, with the nearest of them, which is the partition of the row when it is an item.

    The model broadcasts an index of the centroids of its clusters. Call :py:meth:`close`, use the model as a context
    manager, or close the pipeline model with :py:func:`~pyspark_hnsw.util.closing_stages`, when it is no longer
    needed.

    .. versionadded:: 2.1.0
    """

    _java_class = "com.github.jelmerk.spark.partitioning.BalancedPartitionerModel"

    @property
    def numPartitions(self) -> int:
        """
        Number of partitions.

        .. versionadded:: 2.1.0
        """
        assert self._java_obj is not None
        return self._call_java("numPartitions")

    def partitionSizes(self) -> DataFrame:
        """
        Returns the number of items and fine clusters in each partition, as counted when the partitioner was fitted.

        .. versionadded:: 2.1.0
        """
        assert self._java_obj is not None
        self._transfer_params_to_java()
        return self._call_java("partitionSizes")

    def close(self) -> None:
        """
        Releases the broadcast of the centroid index shared by this model and its copies. Using any of them afterwards
        broadcasts the index again.

        .. versionadded:: 2.1.0
        """
        assert self._java_obj is not None
        self._java_obj.close()

    def __enter__(self) -> "BalancedPartitionerModel":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def setFeaturesCol(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`featuresCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(featuresCol=value)

    def setPartitionCol(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`partitionCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(queryPartitionsCol=value)

    def setProbeStrategy(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`probeStrategy`.

        .. versionadded:: 2.1.0
        """
        return self._set(probeStrategy=value)

    def setNumProbe(self, value: int) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`numProbe`.

        .. versionadded:: 2.1.0
        """
        return self._set(numProbe=value)

    def setMinProbe(self, value: int) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`minProbe`.

        .. versionadded:: 2.1.0
        """
        return self._set(minProbe=value)

    def setMaxProbe(self, value: int) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`maxProbe`.

        .. versionadded:: 2.1.0
        """
        return self._set(maxProbe=value)

    def setProbeEpsilon(self, value: float) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`probeEpsilon`.

        .. versionadded:: 2.1.0
        """
        return self._set(probeEpsilon=value)


# noinspection PyPep8Naming
@inherit_doc
class BalancedPartitioner(
    JavaEstimator[BalancedPartitionerModel],
    _BalancedPartitionerParams,
    JavaMLWritable,
    HnswLibMLReadable["BalancedPartitioner"],
):
    """
    Assigns items to balanced partitions so that items close to each other end up in the same partition, and selects
    the partitions to search for a query.

    Items are clustered into many fine clusters with k-means on a sample. Clusters that are too large are split. The
    clusters are then packed into partitions of ``(1 - balanceTolerance)`` to ``(1 + balanceTolerance)`` times the
    average size, keeping clusters whose items lie on the boundary between them in the same partition.

    Put the partitioner before the index in a pipeline, and set ``partitionCol`` and ``queryPartitionsCol`` on the
    index.

    See `Partitioning by similarity <https://www.hnswlib-spark.org/docs/user_guide/partitioning.html>`_.

    Examples
    --------
    >>> pipeline = Pipeline(
    ...     stages=[
    ...         BalancedPartitioner(
    ...             featuresCol="features",
    ...             distanceFunction="cosine",
    ...             numPartitions=2,
    ...         ),
    ...         HnswSimilarity(
    ...             identifierCol="id",
    ...             featuresCol="features",
    ...             distanceFunction="cosine",
    ...             partitionCol="partition",
    ...             queryPartitionsCol="partitions",
    ...             numPartitions=2,
    ...             numThreads=2,
    ...         ),
    ...     ]
    ... )
    >>> with closing_stages(pipeline.fit(items)) as model:
    ...     model.transform(queries).show()

    .. versionadded:: 2.1.0
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.partitioning.BalancedPartitioner"

    @keyword_only
    def __init__(
        self,
        featuresCol: str = "features",
        distanceFunction: str = "cosine",
        numPartitions: Optional[int] = None,
        numFineClusters: Optional[int] = None,
        sampleFraction: Optional[float] = None,
        balanceTolerance: float = 0.05,
        splitFactor: int = 8,
        maxRefinementPasses: int = 10,
        twoLevelThreshold: int = 1024,
        centroidIndexThreshold: int = 4096,
        partitionCol: str = "partition",
        queryPartitionsCol: str = "partitions",
        probeStrategy: str = "adaptive",
        numProbe: int = 4,
        minProbe: int = 1,
        maxProbe: int = 8,
        probeEpsilon: float = 0.1,
        seed: Optional[int] = None,
        maxIter: int = 20,
        tol: float = 1e-4,
    ):
        super(BalancedPartitioner, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)
        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setFeaturesCol(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`featuresCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(featuresCol=value)

    def setDistanceFunction(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`distanceFunction`.

        .. versionadded:: 2.1.0
        """
        return self._set(distanceFunction=value)

    def setNumPartitions(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`numPartitions`.

        .. versionadded:: 2.1.0
        """
        return self._set(numPartitions=value)

    def setNumFineClusters(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`numFineClusters`.

        .. versionadded:: 2.1.0
        """
        return self._set(numFineClusters=value)

    def setSampleFraction(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`sampleFraction`.

        .. versionadded:: 2.1.0
        """
        return self._set(sampleFraction=value)

    def setBalanceTolerance(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`balanceTolerance`.

        .. versionadded:: 2.1.0
        """
        return self._set(balanceTolerance=value)

    def setSplitFactor(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`splitFactor`.

        .. versionadded:: 2.1.0
        """
        return self._set(splitFactor=value)

    def setMaxRefinementPasses(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`maxRefinementPasses`.

        .. versionadded:: 2.1.0
        """
        return self._set(maxRefinementPasses=value)

    def setTwoLevelThreshold(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`twoLevelThreshold`.

        .. versionadded:: 2.1.0
        """
        return self._set(twoLevelThreshold=value)

    def setCentroidIndexThreshold(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`centroidIndexThreshold`.

        .. versionadded:: 2.1.0
        """
        return self._set(centroidIndexThreshold=value)

    def setPartitionCol(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`partitionCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(queryPartitionsCol=value)

    def setProbeStrategy(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`probeStrategy`.

        .. versionadded:: 2.1.0
        """
        return self._set(probeStrategy=value)

    def setNumProbe(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`numProbe`.

        .. versionadded:: 2.1.0
        """
        return self._set(numProbe=value)

    def setMinProbe(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`minProbe`.

        .. versionadded:: 2.1.0
        """
        return self._set(minProbe=value)

    def setMaxProbe(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`maxProbe`.

        .. versionadded:: 2.1.0
        """
        return self._set(maxProbe=value)

    def setProbeEpsilon(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`probeEpsilon`.

        .. versionadded:: 2.1.0
        """
        return self._set(probeEpsilon=value)

    def setSeed(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`seed`.

        .. versionadded:: 2.1.0
        """
        return self._set(seed=value)

    def setMaxIter(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`maxIter`.

        .. versionadded:: 2.1.0
        """
        return self._set(maxIter=value)

    def setTol(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`tol`.

        .. versionadded:: 2.1.0
        """
        return self._set(tol=value)

    @keyword_only
    def setParams(
        self,
        featuresCol: str = "features",
        distanceFunction: str = "cosine",
        numPartitions: Optional[int] = None,
        numFineClusters: Optional[int] = None,
        sampleFraction: Optional[float] = None,
        balanceTolerance: float = 0.05,
        splitFactor: int = 8,
        maxRefinementPasses: int = 10,
        twoLevelThreshold: int = 1024,
        centroidIndexThreshold: int = 4096,
        partitionCol: str = "partition",
        queryPartitionsCol: str = "partitions",
        probeStrategy: str = "adaptive",
        numProbe: int = 4,
        minProbe: int = 1,
        maxProbe: int = 8,
        probeEpsilon: float = 0.1,
        seed: Optional[int] = None,
        maxIter: int = 20,
        tol: float = 1e-4,
    ) -> "BalancedPartitioner":
        """
        Sets params for this BalancedPartitioner.

        .. versionadded:: 2.1.0
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model: "JavaObject") -> BalancedPartitionerModel:
        return BalancedPartitionerModel(java_model)
