# Contributing

## Reporting bugs

Open an issue with the versions of hnswlib-spark, Spark and Scala, and a minimal example that reproduces the problem.
Report vulnerabilities as described in [SECURITY.md](SECURITY.md) instead.

## Building

Build with Java 17 and sbt. See [Building from source](https://www.hnswlib-spark.org/docs/build.html).

The Python checks run in a virtual environment that sbt creates with `python3.9` for Spark versions before 4.1,
`python3.10` for Spark 4.1 and 4.2, and `python3.11` for Spark 4.3, so that interpreter must be on the path.

## Checking a change

Run the checks of the CI build for at least one Spark 3.x and one Spark 4.x version:

```shell
ENV=ci SPARK_VERSION=3.5.0 sbt clean scalafmtCheckAll scapegoat blackCheck flake8 mypy +test +mimaReportBinaryIssues pyTest
```

Format the code with `sbt scalafmtAll black`. Add tests for the change, in `hnswlib-spark/src/test/scala` and
`hnswlib-spark/src/test/python`.

## Changing the API

`mimaReportBinaryIssues` fails when a change breaks binary compatibility with the previous release.

Annotate new public Scala classes and members with `@Since` and the version of the next release, and add
`.. versionadded::` with that version to the docstrings of new Python classes and methods. When the Scala API changes,
update the Python wrappers in `hnswlib-spark/src/main/python/pyspark_hnsw` to match.

## Pull requests

Describe what the change does and why, and how you verified it, as the pull request template asks.
