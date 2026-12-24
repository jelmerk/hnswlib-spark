from typing import Any, Optional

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

__all__ = ["ScalarQuantizer", "ScalarQuantizerModel"]


# noinspection PyPep8Naming
@inherit_doc
class _ScalarQuantizerParams(HasInputCol, HasOutputCol, HasSeed):
    """
    Params for :py:class:`ScalarQuantizer` and :py:class:`ScalarQuantizerModel`.
    """

    rotate: Param[bool] = Param(
        Params._dummy(),
        "rotate",
        "whether vectors are randomly rotated before they are quantized",
        typeConverter=TypeConverters.toBoolean,
    )

    def __init__(self, *args: Any) -> None:
        super(_ScalarQuantizerParams, self).__init__(*args)
        self._setDefault(rotate=True)

    def getRotate(self) -> bool:
        """
        Gets the value of rotate or its default value.
        """
        return self.getOrDefault(self.rotate)


# noinspection PyPep8Naming
class ScalarQuantizerModel(
    JavaModel,
    _ScalarQuantizerParams,
    JavaMLWritable,
    HnswLibMLReadable["ScalarQuantizerModel"],
):
    """
    Model fitted by :py:class:`ScalarQuantizer`. Transforms vectors into codes of one byte per dimension.
    """

    _java_class = "com.github.jelmerk.spark.quantization.ScalarQuantizerModel"

    @property
    def minimum(self) -> float:
        """
        Lower end of the range.
        """
        assert self._java_obj is not None
        return self._call_java("getMinimum")

    @property
    def maximum(self) -> float:
        """
        Upper end of the range.
        """
        assert self._java_obj is not None
        return self._call_java("getMaximum")

    @property
    def dimensions(self) -> int:
        """
        Number of dimensions of the vectors.
        """
        assert self._java_obj is not None
        return self._call_java("getDimensions")

    def setInputCol(self, value: str) -> "ScalarQuantizerModel":
        """
        Sets the value of :py:attr:`inputCol`.
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "ScalarQuantizerModel":
        """
        Sets the value of :py:attr:`outputCol`.
        """
        return self._set(outputCol=value)


# noinspection PyPep8Naming
@inherit_doc
class ScalarQuantizer(
    JavaEstimator[ScalarQuantizerModel],
    _ScalarQuantizerParams,
    JavaMLWritable,
    HnswLibMLReadable["ScalarQuantizer"],
):
    """
    Quantizes vectors to one byte per dimension. Index the output column with the sq8-euclidean or sq8-inner-product
    distance function, and transform queries with the same fitted model.
    """

    _java_class = "com.github.jelmerk.spark.quantization.ScalarQuantizer"

    confidenceInterval: Param[float] = Param(
        Params._dummy(),
        "confidenceInterval",
        "share of values that falls within the range, centered on the median",
        typeConverter=TypeConverters.toFloat,
    )

    sampleSize: Param[int] = Param(
        Params._dummy(),
        "sampleSize",
        "number of vectors the range is computed from",
        typeConverter=TypeConverters.toInt,
    )

    @keyword_only
    def __init__(
        self,
        inputCol: Optional[str] = None,
        outputCol: Optional[str] = None,
        rotate: bool = True,
        confidenceInterval: Optional[float] = None,
        sampleSize: int = 25000,
        seed: Optional[int] = None,
    ):
        super(ScalarQuantizer, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)
        self._setDefault(sampleSize=25000)
        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def getConfidenceInterval(self) -> float:
        """
        Gets the value of confidenceInterval.
        """
        return self.getOrDefault(self.confidenceInterval)

    def getSampleSize(self) -> int:
        """
        Gets the value of sampleSize or its default value.
        """
        return self.getOrDefault(self.sampleSize)

    def setInputCol(self, value: str) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`inputCol`.
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`outputCol`.
        """
        return self._set(outputCol=value)

    def setRotate(self, value: bool) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`rotate`.
        """
        return self._set(rotate=value)

    def setConfidenceInterval(self, value: float) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`confidenceInterval`.
        """
        return self._set(confidenceInterval=value)

    def setSampleSize(self, value: int) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`sampleSize`.
        """
        return self._set(sampleSize=value)

    def setSeed(self, value: int) -> "ScalarQuantizer":
        """
        Sets the value of :py:attr:`seed`.
        """
        return self._set(seed=value)

    @keyword_only
    def setParams(
        self,
        inputCol: Optional[str] = None,
        outputCol: Optional[str] = None,
        rotate: bool = True,
        confidenceInterval: Optional[float] = None,
        sampleSize: int = 25000,
        seed: Optional[int] = None,
    ) -> "ScalarQuantizer":
        """
        Sets params for this ScalarQuantizer.
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))

    def _create_model(self, java_model) -> ScalarQuantizerModel:
        return ScalarQuantizerModel(java_model)
