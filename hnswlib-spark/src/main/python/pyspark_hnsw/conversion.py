from typing import Any, Dict, Optional

from pyspark.ml.param.shared import (
    Params,
    Param,
    TypeConverters,
    HasInputCol,
    HasOutputCol,
)
from pyspark.ml.wrapper import JavaTransformer
from pyspark.ml.util import JavaMLWritable
from pyspark.mllib.common import inherit_doc

# noinspection PyProtectedMember
from pyspark import keyword_only
from pyspark_hnsw.util import HnswLibMLReadable, _without_none

__all__ = ["VectorConverter"]


# noinspection PyPep8Naming
@inherit_doc
class VectorConverter(
    JavaTransformer,
    HasInputCol,
    HasOutputCol,
    JavaMLWritable,
    HnswLibMLReadable["VectorConverter"],
):
    """
    Converts vectors between Spark ML vectors, float arrays and double arrays. Float arrays take half the memory of
    double arrays, and are the only type that can be compared with the JDK vector API. Converting a sparse vector to an
    array makes it dense.

    See `Storing floats <https://www.hnswlib-spark.org/docs/user_guide/reducing_memory.html#storing-floats>`_.

    Examples
    --------
    >>> converter = VectorConverter(
    ...     inputCol="featuresAsMlLibVector",
    ...     outputCol="features",
    ...     outputType="array<float>",
    ... )
    >>> converter.transform(items)

    .. versionadded:: 2.0.0
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.conversion.VectorConverter"

    outputType: Param[str] = Param(
        Params._dummy(),
        "outputType",
        "type of vector to produce, one of array<float>, array<double> or vector",
        typeConverter=TypeConverters.toString,
    )

    @keyword_only
    def __init__(
        self,
        inputCol: Optional[str] = None,
        outputCol: Optional[str] = None,
        outputType: str = "array<float>",
    ) -> None:
        """
        __init__(self, inputCol=None, outputCol=None, outputType="array<float>")
        """
        super(VectorConverter, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)
        self._setDefault(outputType="array<float>")
        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setInputCol(self, value: str) -> "VectorConverter":
        """
        Sets the value of :py:attr:`inputCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "VectorConverter":
        """
        Sets the value of :py:attr:`outputCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(outputCol=value)

    def getOutputType(self) -> str:
        """
        Gets the value of outputType or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.outputType)

    def setOutputType(self, value: str) -> "VectorConverter":
        """
        Sets the value of :py:attr:`outputType`.

        .. versionadded:: 2.0.0
        """
        return self._set(outputType=value)

    @keyword_only
    def setParams(
        self,
        inputCol: Optional[str] = None,
        outputCol: Optional[str] = None,
        outputType: str = "array<float>",
    ) -> "VectorConverter":
        """
        setParams(self, inputCol=None, outputCol=None, outputType="array<float>")
        Sets params for this VectorConverter.

        .. versionadded:: 2.0.0
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))
