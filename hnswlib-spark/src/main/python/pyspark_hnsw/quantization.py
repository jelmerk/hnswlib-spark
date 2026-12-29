from typing import TYPE_CHECKING, Any, Dict, Optional

from pyspark.ml.param.shared import (
    HasInputCol,
    HasOutputCol,
    HasSeed,
    Param,
    Params,
    TypeConverters,
)
from pyspark.ml.util import JavaMLWritable
from pyspark.ml.wrapper import JavaEstimator, JavaModel
from pyspark.mllib.common import inherit_doc

# noinspection PyProtectedMember
from pyspark import keyword_only

from pyspark_hnsw.util import HnswLibMLReadable, _without_none

if TYPE_CHECKING:
    from py4j.java_gateway import JavaObject

__all__ = ["ScalarQuantizer", "ScalarQuantizerModel"]


# noinspection PyPep8Naming
@inherit_doc
class _ScalarQuantizerParams(HasInputCol, HasOutputCol):
    """
    Params for :py:class:`ScalarQuantizer` and :py:class:`ScalarQuantizerModel`.
    """


# noinspection PyPep8Naming
class ScalarQuantizerModel(
    JavaModel,
    _ScalarQuantizerParams,
    JavaMLWritable,
    HnswLibMLReadable["ScalarQuantizerModel"],
):
    """
    Model fitted by :py:class:`ScalarQuantizer`. Transforms vectors into codes of one byte per dimension.

    .. versionadded:: 2.1.0
    """

    _java_class = "com.github.jelmerk.spark.quantization.ScalarQuantizerModel"

    @property
    def minimum(self) -> float:
        """
        Lower end of the range.

        .. versionadded:: 2.1.0
        """
        assert self._java_obj is not None
        return self._call_java("getMinimum")

    @property
    def maximum(self) -> float:
        """
        Upper end of the range.

        .. versionadded:: 2.1.0
        """
        assert self._java_obj is not None
        return self._call_java("getMaximum")

    @property
    def dimensions(self) -> int:
        """
        Number of dimensions of the vectors.

        .. versionadded:: 2.1.0
        """
        assert self._java_obj is not None
        return self._call_java("getDimensions")

    def setInputCol(self, value: str) -> "ScalarQuantizerModel":
        """
        Sets the value of :py:attr:`inputCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "ScalarQuantizerModel":
        """
        Sets the value of :py:attr:`outputCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(outputCol=value)


# noinspection PyPep8Naming
@inherit_doc
class ScalarQuantizer(
    JavaEstimator[ScalarQuantizerModel],
    _ScalarQuantizerParams,
    HasSeed,
    JavaMLWritable,
    HnswLibMLReadable["ScalarQuantizer"],
):
    """
    Quantizes vectors to one byte per dimension.

    Fitting computes one range for all dimensions from the quantiles of all values. Each value is then mapped to one of
    256 steps within that range. :py:class:`~pyspark_hnsw.knn.HnswSimilarity` and
    :py:class:`~pyspark_hnsw.knn.BruteForceSimilarity` index and search the output column with the ``euclidean`` and
    ``inner-product`` distance functions. Queries must be transformed by the same model as the items, which a pipeline
    does automatically.

    See `Quantizing vectors <https://www.hnswlib-spark.org/docs/user_guide/reducing_memory.html#quantizing-vectors>`_.

    Examples
    --------
    >>> pipeline = Pipeline(
    ...     stages=[
    ...         Normalizer(inputCol="features", outputCol="normalized"),
    ...         ScalarQuantizer(inputCol="normalized", outputCol="quantized"),
    ...         HnswSimilarity(
    ...             identifierCol="id",
    ...             featuresCol="quantized",
    ...             distanceFunction="inner-product",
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

    _java_class = "com.github.jelmerk.spark.quantization.ScalarQuantizer"

    confidenceInterval: Param[float] = Param(
        Params._dummy(),
        "confidenceInterval",
        "share of values that falls within the range, centered on the median, in (0, 1]",
        typeConverter=TypeConverters.toFloat,
    )

    sampleSize: Param[int] = Param(
        Params._dummy(),
        "sampleSize",
        "number of vectors the range is computed from (> 0). Fitting on more vectors computes the range from a "
        + "random sample of about this many vectors",
        typeConverter=TypeConverters.toInt,
    )

    @keyword_only
    def __init__(
        self,
        inputCol: Optional[str] = None,
        outputCol: Optional[str] = None,
        confidenceInterval: float = 0.9999,
        sampleSize: int = 25000,
        seed: Optional[int] = None,
    ):
        super(ScalarQuantizer, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)
        self._setDefault(confidenceInterval=0.9999, sampleSize=25000)
        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def getConfidenceInterval(self) -> float:
        """
        Gets the value of confidenceInterval or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.confidenceInterval)

    def getSampleSize(self) -> int:
        """
        Gets the value of sampleSize or its default value.

        .. versionadded:: 2.1.0
        """
        return self.getOrDefault(self.sampleSize)

    def setInputCol(self, value: str) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`inputCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`outputCol`.

        .. versionadded:: 2.1.0
        """
        return self._set(outputCol=value)

    def setConfidenceInterval(self, value: float) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`confidenceInterval`.

        .. versionadded:: 2.1.0
        """
        return self._set(confidenceInterval=value)

    def setSampleSize(self, value: int) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`sampleSize`.

        .. versionadded:: 2.1.0
        """
        return self._set(sampleSize=value)

    def setSeed(self, value: int) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`seed`.

        .. versionadded:: 2.1.0
        """
        return self._set(seed=value)

    @keyword_only
    def setParams(
        self,
        inputCol: Optional[str] = None,
        outputCol: Optional[str] = None,
        confidenceInterval: float = 0.9999,
        sampleSize: int = 25000,
        seed: Optional[int] = None,
    ) -> "ScalarQuantizer":
        """
        Sets params for this ScalarQuantizer.

        .. versionadded:: 2.1.0
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model: "JavaObject") -> ScalarQuantizerModel:
        return ScalarQuantizerModel(java_model)
