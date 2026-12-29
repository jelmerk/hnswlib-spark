from typing import Any, Dict, Optional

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
    Scales vectors to unit length (L2 norm). The output column has the type of the input column, which can be a Spark
    ML vector, a float array or a double array. Zero vectors are left unchanged.

    Searching normalized vectors by ``inner-product`` finds the same nearest items as ``cosine``, and can be faster.
    Normalize the queries with the same transformer as the items.

    See `Cosine distance and inner product
    <https://www.hnswlib-spark.org/docs/user_guide/indexing_and_querying.html#cosine-distance-and-inner-product>`_.

    Examples
    --------
    >>> normalizer = Normalizer(inputCol="features", outputCol="normalizedFeatures")
    >>> normalizer.transform(items)

    .. versionadded:: 2.0.0
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.linalg.Normalizer"

    @keyword_only
    def __init__(
        self, inputCol: Optional[str] = None, outputCol: Optional[str] = None
    ) -> None:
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

        .. versionadded:: 2.0.0
        """
        return self._set(inputCol=value)

    def setOutputCol(self, value: str) -> "Normalizer":
        """
        Sets the value of :py:attr:`outputCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(outputCol=value)

    @keyword_only
    def setParams(
        self, inputCol: Optional[str] = None, outputCol: Optional[str] = None
    ) -> "Normalizer":
        """
        setParams(self, inputCol=None, outputCol=None)
        Sets params for this Normalizer.

        .. versionadded:: 2.0.0
        """
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))
