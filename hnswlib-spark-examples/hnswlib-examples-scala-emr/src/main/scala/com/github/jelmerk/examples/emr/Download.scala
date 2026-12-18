package com.github.jelmerk.examples.emr

import java.net.URI
import java.nio.file.{Files, StandardCopyOption}
import java.util.zip.ZipInputStream

import scala.util.Using

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession

/** Downloads the input dataset. */
object Download {

  def main(args: Array[String]): Unit = {
    val arguments = Args(args)
    val spark     = SparkSession.builder().getOrCreate()

    val output = new Path(arguments("output"))
    val fs     = output.getFileSystem(spark.sparkContext.hadoopConfiguration)

    if (!fs.exists(output)) {
      val file = Files.createTempFile("dataset", ".txt")

      Using.resource(new ZipInputStream(new URI(arguments("url")).toURL.openStream())) { zip =>
        Iterator
          .continually(zip.getNextEntry)
          .takeWhile(_ != null)
          .find(_.getName == arguments("file"))
          .getOrElse(throw new IllegalArgumentException(s"${arguments("file")} not found in ${arguments("url")}"))
        Files.copy(zip, file, StandardCopyOption.REPLACE_EXISTING)
      }

      fs.copyFromLocalFile(true, true, new Path(file.toUri), output)
    }

    spark.stop()
  }
}
