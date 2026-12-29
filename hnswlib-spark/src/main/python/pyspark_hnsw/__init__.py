from importlib.metadata import version as _distribution_version


def version() -> str:
    """Returns the current Hnswlib version.

    Returns
    -------
    str
        The current Hnswlib version.
    """
    return _distribution_version("hnswlib-spark")
