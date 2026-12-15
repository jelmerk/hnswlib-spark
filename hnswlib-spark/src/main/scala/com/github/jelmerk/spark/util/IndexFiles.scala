package com.github.jelmerk.spark.util

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, LocalFileSystem, Path}

private[jelmerk] object IndexFiles {

  /** Path through which executors read and write index files.
    *
    * Executors read and write index files from RDD tasks: the index servers save them and the model reader and initial
    * model loading open them. Unity Catalog does not allow RDD tasks to access volumes through the Hadoop file system
    * API and fails with `UC_VOLUMES_NOT_SUPPORTED`, see
    * [[https://kb.databricks.com/unity-catalog/jvm-based-workloads-unable-to-access-unity-catalog-volumes]]. On
    * Databricks volumes are also mounted on every node under `/Volumes`, and RDD tasks can use that mount from the task
    * thread, so volume paths are mapped to it.
    *
    * Only the index files go through the mount, because access to the mount fails from the driver thread that Spark ML
    * calls run on. The driver writes model metadata through the path as given and reads it back with a DataFrame
    * reader, which Unity Catalog supports.
    */
  def executorPath(path: Path): Path =
    executorPath(path, sys.env.contains("DATABRICKS_RUNTIME_VERSION"))

  private[util] def executorPath(path: Path, onDatabricks: Boolean): Path = {
    val uri = path.toUri
    if (onDatabricks && Option(uri.getScheme).forall(_ == "dbfs") && uri.getPath.startsWith("/Volumes/")) {
      new Path("file", null, uri.getPath)
    } else {
      path
    }
  }

  /** File system for reading and writing index files. For local paths, including volume paths mapped by
    * [[executorPath]], this is the raw local file system, so index files get no `.crc` checksum files next to them and
    * the layout matches that of other file systems.
    */
  def fileSystem(path: Path, hadoopConfiguration: Configuration): FileSystem =
    path.getFileSystem(hadoopConfiguration) match {
      case local: LocalFileSystem => local.getRawFileSystem
      case other                  => other
    }
}
