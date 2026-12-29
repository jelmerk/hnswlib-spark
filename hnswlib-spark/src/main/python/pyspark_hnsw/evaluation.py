from typing import Any, Dict

# noinspection PyProtectedMember
from pyspark.ml.evaluation import JavaEvaluator
from pyspark.ml.param.shared import Params, Param, TypeConverters
from pyspark.mllib.common import inherit_doc

# noinspection PyProtectedMember
from pyspark import keyword_only
from pyspark.ml.util import JavaMLWritable
from pyspark_hnsw.util import HnswLibMLReadable, _without_none

__all__ = ["KnnSimilarityEvaluator"]


# noinspection PyPep8Naming
@inherit_doc
class KnnSimilarityEvaluator(
    JavaEvaluator, JavaMLWritable, HnswLibMLReadable["KnnSimilarityEvaluator"]
):
    """
    Measures the recall of an approximate nearest neighbor search: the fraction of the exact nearest neighbors that the
    approximate search found. Both columns hold the output of a knn model, an array of structs with a ``neighbor`` and
    a ``distance`` field, typically from :py:class:`~pyspark_hnsw.knn.HnswSimilarityModel` and
    :py:class:`~pyspark_hnsw.knn.BruteForceSimilarityModel`. ``evaluate`` returns 1 when there are no exact neighbors.
    Computing the exact neighbors is slow, so evaluate a small sample of queries.

    See `Measuring recall <https://www.hnswlib-spark.org/docs/user_guide/evaluating_accuracy.html#measuring-recall>`_.

    Examples
    --------
    >>> evaluator = KnnSimilarityEvaluator(
    ...     approximateNeighborsCol="approximate",
    ...     exactNeighborsCol="exact",
    ... )
    >>> recall = evaluator.evaluate(model.transform(queries))

    .. versionadded:: 2.0.0
    """

    _input_kwargs: Dict[str, Any]

    _java_class = "com.github.jelmerk.spark.knn.evaluation.KnnSimilarityEvaluator"

    approximateNeighborsCol: Param[str] = Param(
        Params._dummy(),
        "approximateNeighborsCol",
        "column name for the approximate neighbors",
        typeConverter=TypeConverters.toString,
    )

    exactNeighborsCol: Param[str] = Param(
        Params._dummy(),
        "exactNeighborsCol",
        "column name for the exact neighbors",
        typeConverter=TypeConverters.toString,
    )

    @keyword_only
    def __init__(
        self,
        approximateNeighborsCol: str = "approximateNeighbors",
        exactNeighborsCol: str = "exactNeighbors",
    ) -> None:
        super(JavaEvaluator, self).__init__()
        self._java_obj = self._new_java_obj(self._java_class, self.uid)
        self._setDefault(
            approximateNeighborsCol="approximateNeighbors",
            exactNeighborsCol="exactNeighbors",
        )

        kwargs = self._input_kwargs
        self.setParams(**kwargs)

    def getApproximateNeighborsCol(self) -> str:
        """
        Gets the value of approximateNeighborsCol or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.approximateNeighborsCol)

    def setApproximateNeighborsCol(self, value: str) -> "KnnSimilarityEvaluator":
        """
        Sets the value of :py:attr:`approximateNeighborsCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(approximateNeighborsCol=value)

    def getExactNeighborsCol(self) -> str:
        """
        Gets the value of exactNeighborsCol or its default value.

        .. versionadded:: 2.0.0
        """
        return self.getOrDefault(self.exactNeighborsCol)

    def setExactNeighborsCol(self, value: str) -> "KnnSimilarityEvaluator":
        """
        Sets the value of :py:attr:`exactNeighborsCol`.

        .. versionadded:: 2.0.0
        """
        return self._set(exactNeighborsCol=value)

    @keyword_only
    def setParams(
        self,
        approximateNeighborsCol: str = "approximateNeighbors",
        exactNeighborsCol: str = "exactNeighbors",
    ) -> "KnnSimilarityEvaluator":
        kwargs = self._input_kwargs
        return self._set(**_without_none(kwargs))
