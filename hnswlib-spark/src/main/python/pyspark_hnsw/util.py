from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Type, TypeVar

from py4j.java_gateway import JavaObject
from pyspark.ml import PipelineModel, Transformer
from pyspark.mllib.common import inherit_doc
from pyspark.sql import SparkSession

# noinspection PyProtectedMember
from pyspark.ml.util import MLReadable, MLReader, _jvm

__all__ = ["HnswLibMLReader", "HnswLibMLReadable", "closing_stages"]

RL = TypeVar("RL", bound="MLReadable")
JR = TypeVar("JR", bound="HnswLibMLReader")


@inherit_doc
class HnswLibMLReader(MLReader[RL]):
    """
    (Private) Specialization of :py:class:`MLReader` for :py:class:`JavaParams` types
    """

    def __init__(self, clazz: Type["HnswLibMLReadable[RL]"], java_class: str) -> None:
        super(HnswLibMLReader, self).__init__()
        self._clazz = clazz
        self.java_class = java_class
        self._jread = self._load_java_obj(clazz, java_class).read()

    def load(self, path: str) -> RL:
        """Load the ML instance from the input path."""
        if not isinstance(path, str):
            raise TypeError("path should be a string, got type %s" % type(path))
        java_obj = self._jread.load(path)
        return self._clazz._from_java(java_obj)  # type: ignore[attr-defined]

    def session(self: JR, sparkSession: SparkSession) -> JR:
        """Sets the Spark Session to use for loading."""
        self._jread.session(sparkSession._jsparkSession)
        return self

    @classmethod
    def _load_java_obj(
        cls, clazz: Type["HnswLibMLReadable[RL]"], java_class: str
    ) -> "JavaObject":
        """Load the peer Java object of the ML instance."""

        java_obj = _jvm()
        for name in java_class.split("."):
            java_obj = getattr(java_obj, name)
        return java_obj


class HnswLibMLReadable(MLReadable[RL]):
    """
    (Private) Mixin for instances that are read from :py:attr:`_java_class`.
    """

    _java_class: str

    @classmethod
    def read(cls) -> HnswLibMLReader[RL]:
        """Returns an MLReader instance for this class."""
        return HnswLibMLReader(cls, cls._java_class)


def _without_none(kwargs: Dict[str, Any]) -> Dict[str, Any]:
    return {key: value for key, value in kwargs.items() if value is not None}


@contextmanager
def closing_stages(model: PipelineModel) -> Iterator[PipelineModel]:
    """
    Context manager that closes every stage of a pipeline model that has a close method, including the stages of
    nested pipeline models. All stages are closed even when closing one of them fails, in which case the first failure
    is raised.

    .. versionadded:: 2.1.0
    """
    try:
        yield model
    finally:
        failures = []
        for stage in _closeable_stages(model.stages):
            try:
                stage.close()
            except Exception as e:
                failures.append(e)
        if failures:
            raise failures[0]


def _closeable_stages(stages: List[Transformer]) -> List[Any]:
    result: List[Any] = []
    for stage in stages:
        if isinstance(stage, PipelineModel):
            result.extend(_closeable_stages(stage.stages))
        elif callable(getattr(stage, "close", None)):
            result.append(stage)
    return result
