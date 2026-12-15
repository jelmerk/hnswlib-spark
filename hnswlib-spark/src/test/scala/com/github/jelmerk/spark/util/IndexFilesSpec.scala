package com.github.jelmerk.spark.util

import java.nio.file.Files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path, RawLocalFileSystem}
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class IndexFilesSpec extends AnyWordSpec {

  "IndexFiles.executorPath" should {

    "map a volume path to its local mount on Databricks" in {
      IndexFiles.executorPath(new Path("/Volumes/catalog/schema/volume/model/indices"), onDatabricks = true) should be(
        new Path("file:/Volumes/catalog/schema/volume/model/indices")
      )
    }

    "map a dbfs volume path to its local mount on Databricks" in {
      IndexFiles.executorPath(
        new Path("dbfs:/Volumes/catalog/schema/volume/model/indices"),
        onDatabricks = true
      ) should be(
        new Path("file:/Volumes/catalog/schema/volume/model/indices")
      )
    }

    "leave other paths unchanged on Databricks" in {
      Seq("s3://bucket/model/indices", "dbfs:/tmp/model/indices", "/tmp/Volumes/model/indices").foreach { path =>
        IndexFiles.executorPath(new Path(path), onDatabricks = true) should be(new Path(path))
      }
    }

    "leave volume paths unchanged outside Databricks" in {
      IndexFiles.executorPath(new Path("/Volumes/catalog/schema/volume/model/indices"), onDatabricks = false) should be(
        new Path("/Volumes/catalog/schema/volume/model/indices")
      )
    }
  }

  "IndexFiles.fileSystem" should {

    "not write checksum files for local paths" in {
      val dir  = Files.createTempDirectory("index-files")
      val path = new Path(dir.toUri.toString, "0")

      val fs = IndexFiles.fileSystem(path, new Configuration())
      fs shouldBe a[RawLocalFileSystem]

      fs.create(path).close()

      dir.toFile.list().toSeq should be(Seq("0"))
    }
  }
}
