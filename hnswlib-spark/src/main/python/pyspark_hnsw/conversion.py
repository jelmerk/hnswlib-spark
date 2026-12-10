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
    Converts the input vector to a vector of another type.
    """

    _java_class = "com.github.jelmerk.spark.conversion.VectorConverter"

    outputType: Param[str] = Param(
        Params._dummy(),
        "outputType",
        "type of vector to produce. one of array<float>, array<double>, vector",
        typeConverter=TypeConverters.toString,
    )

    @keyword_only
    def __init__(self, inputCol=None, outputCol=None, outputType="array<float>"):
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
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "VectorConverter":
        """
        Sets the value of :py:attr:`outputCol`.
        """
        return self._set(outputCol=value)

    def getOutputType(self) -> str:
        """
        Gets the value of outputType or its default value.
        """
        return self.getOrDefault(self.outputType)

    def setOutputType(self, value: str) -> "VectorConverter":
        """
        Sets the value of :py:attr:`outputType`.
        """
        return self._set(outputType=value)

    @keyword_only
    def setParams(
        self, inputCol=None, outputCol=None, outputType="array<float>"
    ) -> "VectorConverter":
        """
        setParams(self, inputCol=None, outputCol=None, outputType="array<float>")
        Sets params for this VectorConverter.
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))
