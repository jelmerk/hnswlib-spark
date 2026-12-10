from pyspark.ml.param.shared import HasInputCol, HasOutputCol
from pyspark.ml.wrapper import JavaTransformer
from pyspark.ml.util import JavaMLWritable
from pyspark.mllib.common import inherit_doc

# noinspection PyProtectedMember
from pyspark import keyword_only
from pyspark_hnsw.util import HnswLibMLReadable, _without_none

__all__ = ["Normalizer"]


# noinspection PyPep8Naming
@inherit_doc
class Normalizer(
    JavaTransformer,
    HasInputCol,
    HasOutputCol,
    JavaMLWritable,
    HnswLibMLReadable["Normalizer"],
):
    """
    Normalizes vectors to unit norm
    """

    _java_class = "com.github.jelmerk.spark.linalg.Normalizer"

    @keyword_only
    def __init__(self, inputCol=None, outputCol=None):
        """
        __init__(self, inputCol=None, outputCol=None)
        """
        super(Normalizer, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)
        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def setInputCol(self, value: str) -> "Normalizer":
        """
        Sets the value of :py:attr:`inputCol`.
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "Normalizer":
        """
        Sets the value of :py:attr:`outputCol`.
        """
        return self._set(outputCol=value)

    @keyword_only
    def setParams(self, inputCol=None, outputCol=None) -> "Normalizer":
        """
        setParams(self, inputCol=None, outputCol=None)
        Sets params for this Normalizer.
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))
