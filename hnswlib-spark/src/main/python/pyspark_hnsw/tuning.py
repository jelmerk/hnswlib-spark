from typing import Any, Generic, List, Optional, Type, TypeVar

from pyspark.ml import Estimator, Model, PipelineModel
from pyspark.ml.param import Params
from pyspark.ml.util import MLReader
from pyspark.ml.tuning import (
    CrossValidator,
    CrossValidatorModel,
    TrainValidationSplit,
    TrainValidationSplitModel,
)
from pyspark.sql import DataFrame

from pyspark_hnsw.util import closing_stages

__all__ = ["ClosingCrossValidator", "ClosingTrainValidationSplit"]

V = TypeVar("V", bound=Params)


class _ClosingEstimator(Estimator):
    """
    Wraps an estimator so that fitting a model closes the model fitted before it. Copies share the last fitted model.
    """

    def __init__(
        self, estimator: Estimator, last_fitted: Optional[List[Optional[Model]]] = None
    ) -> None:
        super(_ClosingEstimator, self).__init__()
        self._estimator = estimator
        self._last_fitted: List[Optional[Model]] = (
            last_fitted if last_fitted is not None else [None]
        )

    def _fit(self, dataset: DataFrame) -> Model:
        self.close_last_fitted()
        model = self._estimator.fit(dataset)
        self._last_fitted[0] = model
        return model

    def close_last_fitted(self) -> None:
        """
        Closes the last fitted model, if it holds resources.
        """
        model, self._last_fitted[0] = self._last_fitted[0], None
        if isinstance(model, PipelineModel):
            with closing_stages(model):
                pass
        elif callable(getattr(model, "close", None)):
            model.close()  # type: ignore[union-attr]

    def copy(self, extra: Optional[Any] = None) -> "_ClosingEstimator":
        return _ClosingEstimator(self._estimator.copy(extra), self._last_fitted)


def _check(validator: Params) -> None:
    parallelism = validator.getOrDefault("parallelism")
    if parallelism != 1:
        raise ValueError(
            "Parallelism must be 1, because every model is closed before the next one is fitted, "
            f"but it is {parallelism}."
        )
    if validator.getOrDefault("collectSubModels"):
        raise ValueError(
            "Sub models cannot be collected, because every model is closed before the next one is fitted."
        )


class _ClosingValidatorReader(MLReader[V], Generic[V]):
    """
    Loads a closing validator from a saved validator of the class it extends.
    """

    def __init__(self, cls: Type[V], base: Any) -> None:
        super(_ClosingValidatorReader, self).__init__()
        self._cls = cls
        self._base = base

    def load(self, path: str) -> V:
        validator = self._base.load(path)
        closing = self._cls()
        closing._resetUid(validator.uid)
        validator._copyValues(closing)
        return closing


class ClosingCrossValidator(CrossValidator):
    """
    A :py:class:`CrossValidator` that closes every model it fits, except the best model, before it fits the next one.
    Use it to tune estimators whose models hold cluster resources until they are closed, such as the knn estimators of
    this library. Models are fitted one at a time, so parallelism must be 1, and sub models cannot be collected.

    It is saved as a :py:class:`CrossValidator`.
    """

    @classmethod
    def read(cls) -> _ClosingValidatorReader["ClosingCrossValidator"]:
        return _ClosingValidatorReader(cls, CrossValidator)

    def _fit(self, dataset: DataFrame) -> CrossValidatorModel:
        _check(self)
        estimator = self.getEstimator()
        closing = _ClosingEstimator(estimator)
        validator = self.copy()
        validator.setEstimator(closing)
        try:
            model = CrossValidator._fit(validator, dataset)
        except BaseException:
            closing.close_last_fitted()
            raise
        model.set(model.estimator, estimator)
        return model


class ClosingTrainValidationSplit(TrainValidationSplit):
    """
    A :py:class:`TrainValidationSplit` that closes every model it fits, except the best model, before it fits the next
    one. Use it to tune estimators whose models hold cluster resources until they are closed, such as the knn estimators
    of this library. Models are fitted one at a time, so parallelism must be 1, and sub models cannot be collected.

    It is saved as a :py:class:`TrainValidationSplit`.
    """

    @classmethod
    def read(cls) -> _ClosingValidatorReader["ClosingTrainValidationSplit"]:
        return _ClosingValidatorReader(cls, TrainValidationSplit)

    def _fit(self, dataset: DataFrame) -> TrainValidationSplitModel:
        _check(self)
        estimator = self.getEstimator()
        closing = _ClosingEstimator(estimator)
        validator = self.copy()
        validator.setEstimator(closing)
        try:
            model = TrainValidationSplit._fit(validator, dataset)
        except BaseException:
            closing.close_last_fitted()
            raise
        model.set(model.estimator, estimator)
        return model
