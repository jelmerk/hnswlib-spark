from typing import Any, Optional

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
        "distance function, one of euclidean, cosine or inner-product",
        typeConverter=TypeConverters.toString,
    )

    partitionCol: Param[str] = Param(
        Params._dummy(),
        "partitionCol",
        "column name for the partition of an item",
        typeConverter=TypeConverters.toString,
    )

    queryPartitionsCol: Param[str] = Param(
        Params._dummy(),
        "queryPartitionsCol",
        "column name for the partitions to search for a query",
        typeConverter=TypeConverters.toString,
    )

    probeStrategy: Param[str] = Param(
        Params._dummy(),
        "probeStrategy",
        "how the partitions to search are selected, one of fixed or adaptive",
        typeConverter=TypeConverters.toString,
    )

    numProbe: Param[int] = Param(
        Params._dummy(),
        "numProbe",
        "number of partitions to search",
        typeConverter=TypeConverters.toInt,
    )

    minProbe: Param[int] = Param(
        Params._dummy(),
        "minProbe",
        "minimum number of partitions to search",
        typeConverter=TypeConverters.toInt,
    )

    maxProbe: Param[int] = Param(
        Params._dummy(),
        "maxProbe",
        "maximum number of partitions to search",
        typeConverter=TypeConverters.toInt,
    )

    probeEpsilon: Param[float] = Param(
        Params._dummy(),
        "probeEpsilon",
        "relative distance within which additional partitions are searched",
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
        """
        return self.getOrDefault(self.distanceFunction)

    def getPartitionCol(self) -> str:
        """
        Gets the value of partitionCol or its default value.
        """
        return self.getOrDefault(self.partitionCol)

    def getQueryPartitionsCol(self) -> str:
        """
        Gets the value of queryPartitionsCol or its default value.
        """
        return self.getOrDefault(self.queryPartitionsCol)

    def getProbeStrategy(self) -> str:
        """
        Gets the value of probeStrategy or its default value.
        """
        return self.getOrDefault(self.probeStrategy)

    def getNumProbe(self) -> int:
        """
        Gets the value of numProbe or its default value.
        """
        return self.getOrDefault(self.numProbe)

    def getMinProbe(self) -> int:
        """
        Gets the value of minProbe or its default value.
        """
        return self.getOrDefault(self.minProbe)

    def getMaxProbe(self) -> int:
        """
        Gets the value of maxProbe or its default value.
        """
        return self.getOrDefault(self.maxProbe)

    def getProbeEpsilon(self) -> float:
        """
        Gets the value of probeEpsilon or its default value.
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
        "number of partitions",
        typeConverter=TypeConverters.toInt,
    )

    numFineClusters: Param[int] = Param(
        Params._dummy(),
        "numFineClusters",
        "number of fine clusters",
        typeConverter=TypeConverters.toInt,
    )

    sampleFraction: Param[float] = Param(
        Params._dummy(),
        "sampleFraction",
        "fraction of items sampled to compute the fine clusters",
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
        "split factor",
        typeConverter=TypeConverters.toInt,
    )

    maxRefinementPasses: Param[int] = Param(
        Params._dummy(),
        "maxRefinementPasses",
        "maximum number of refinement passes, 0 disables refinement",
        typeConverter=TypeConverters.toInt,
    )

    copyFactor: Param[float] = Param(
        Params._dummy(),
        "copyFactor",
        "number of items stored, copies included, divided by the number of items",
        typeConverter=TypeConverters.toFloat,
    )

    twoLevelThreshold: Param[int] = Param(
        Params._dummy(),
        "twoLevelThreshold",
        "number of fine clusters above which they are computed in two levels",
        typeConverter=TypeConverters.toInt,
    )

    centroidIndexThreshold: Param[int] = Param(
        Params._dummy(),
        "centroidIndexThreshold",
        "number of fine clusters above which nearest clusters are found with an HNSW index",
        typeConverter=TypeConverters.toInt,
    )

    def __init__(self, *args: Any) -> None:
        super(_BalancedPartitionerParams, self).__init__(*args)
        self._setDefault(
            balanceTolerance=0.05,
            splitFactor=8,
            maxRefinementPasses=10,
            copyFactor=1.0,
            twoLevelThreshold=1024,
            centroidIndexThreshold=4096,
            maxIter=20,
            tol=1e-4,
        )

    def getNumPartitions(self) -> int:
        """
        Gets the value of numPartitions.
        """
        return self.getOrDefault(self.numPartitions)

    def getNumFineClusters(self) -> int:
        """
        Gets the value of numFineClusters.
        """
        return self.getOrDefault(self.numFineClusters)

    def getSampleFraction(self) -> float:
        """
        Gets the value of sampleFraction.
        """
        return self.getOrDefault(self.sampleFraction)

    def getBalanceTolerance(self) -> float:
        """
        Gets the value of balanceTolerance or its default value.
        """
        return self.getOrDefault(self.balanceTolerance)

    def getSplitFactor(self) -> int:
        """
        Gets the value of splitFactor or its default value.
        """
        return self.getOrDefault(self.splitFactor)

    def getMaxRefinementPasses(self) -> int:
        """
        Gets the value of maxRefinementPasses or its default value.
        """
        return self.getOrDefault(self.maxRefinementPasses)

    def getCopyFactor(self) -> float:
        """
        Gets the value of copyFactor or its default value.
        """
        return self.getOrDefault(self.copyFactor)

    def getTwoLevelThreshold(self) -> int:
        """
        Gets the value of twoLevelThreshold or its default value.
        """
        return self.getOrDefault(self.twoLevelThreshold)

    def getCentroidIndexThreshold(self) -> int:
        """
        Gets the value of centroidIndexThreshold or its default value.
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
    Model fitted by :py:class:`BalancedPartitioner`. Its transform method adds the partitions to search to each query.
    """

    _java_class = "com.github.jelmerk.spark.partitioning.BalancedPartitionerModel"

    @property
    def numPartitions(self) -> int:
        """
        Number of partitions.
        """
        assert self._java_obj is not None
        return self._call_java("numPartitions")

    def assignItems(self, dataset: DataFrame) -> DataFrame:
        """
        Adds a column with the partition of each item. An item that is also copied into a neighboring partition appears
        once for each partition it is stored in.
        """
        assert self._java_obj is not None
        return self._call_java("assignItems", dataset)

    def partitionSizes(self) -> DataFrame:
        """
        Returns for each partition the number of items whose nearest cluster is in it, the number of fine clusters
        and the number of copies of items from other partitions it receives, as counted when the partitioner was
        fitted.
        """
        assert self._java_obj is not None
        return self._call_java("partitionSizes")

    def setFeaturesCol(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`featuresCol`.
        """
        return self._set(featuresCol=value)

    def setPartitionCol(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`partitionCol`.
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setProbeStrategy(self, value: str) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`probeStrategy`.
        """
        return self._set(probeStrategy=value)

    def setNumProbe(self, value: int) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`numProbe`.
        """
        return self._set(numProbe=value)

    def setMinProbe(self, value: int) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`minProbe`.
        """
        return self._set(minProbe=value)

    def setMaxProbe(self, value: int) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`maxProbe`.
        """
        return self._set(maxProbe=value)

    def setProbeEpsilon(self, value: float) -> "BalancedPartitionerModel":
        """
        Sets the value of :py:attr:`probeEpsilon`.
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
    """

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
        copyFactor: float = 1.0,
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
        """
        return self._set(featuresCol=value)

    def setDistanceFunction(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`distanceFunction`.
        """
        return self._set(distanceFunction=value)

    def setNumPartitions(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`numPartitions`.
        """
        return self._set(numPartitions=value)

    def setNumFineClusters(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`numFineClusters`.
        """
        return self._set(numFineClusters=value)

    def setSampleFraction(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`sampleFraction`.
        """
        return self._set(sampleFraction=value)

    def setBalanceTolerance(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`balanceTolerance`.
        """
        return self._set(balanceTolerance=value)

    def setSplitFactor(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`splitFactor`.
        """
        return self._set(splitFactor=value)

    def setMaxRefinementPasses(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`maxRefinementPasses`.
        """
        return self._set(maxRefinementPasses=value)

    def setCopyFactor(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`copyFactor`.
        """
        return self._set(copyFactor=value)

    def setTwoLevelThreshold(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`twoLevelThreshold`.
        """
        return self._set(twoLevelThreshold=value)

    def setCentroidIndexThreshold(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`centroidIndexThreshold`.
        """
        return self._set(centroidIndexThreshold=value)

    def setPartitionCol(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`partitionCol`.
        """
        return self._set(partitionCol=value)

    def setQueryPartitionsCol(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`queryPartitionsCol`.
        """
        return self._set(queryPartitionsCol=value)

    def setProbeStrategy(self, value: str) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`probeStrategy`.
        """
        return self._set(probeStrategy=value)

    def setNumProbe(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`numProbe`.
        """
        return self._set(numProbe=value)

    def setMinProbe(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`minProbe`.
        """
        return self._set(minProbe=value)

    def setMaxProbe(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`maxProbe`.
        """
        return self._set(maxProbe=value)

    def setProbeEpsilon(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`probeEpsilon`.
        """
        return self._set(probeEpsilon=value)

    def setSeed(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`seed`.
        """
        return self._set(seed=value)

    def setMaxIter(self, value: int) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`maxIter`.
        """
        return self._set(maxIter=value)

    def setTol(self, value: float) -> "BalancedPartitioner":
        """
        Sets the value of :py:attr:`tol`.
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
        copyFactor: float = 1.0,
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
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> BalancedPartitionerModel:
        return BalancedPartitionerModel(java_model)
