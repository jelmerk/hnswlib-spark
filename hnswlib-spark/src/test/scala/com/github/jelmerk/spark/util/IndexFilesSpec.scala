package com.github.jelmerk.spark.util

import java.io.InputStream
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

  "IndexFiles.savePartition" should {

    "save the labels next to the index" in {
      val dir  = Files.createTempDirectory("index-files")
      val path = new Path(dir.toUri.toString, "3")

      val bytesWritten =
        IndexFiles.savePartition(path, new Configuration())(_.write(Array[Byte](1, 2)), Some(_.write(3)))

      bytesWritten should be(3)
      dir.toFile.list().toSeq.sorted should be(Seq("3", "3.labels"))
    }

    "save only the index of a partition without labels" in {
      val dir  = Files.createTempDirectory("index-files")
      val path = new Path(dir.toUri.toString, "3")

      IndexFiles.savePartition(path, new Configuration())(_.write(1), None)

      dir.toFile.list().toSeq should be(Seq("3"))
    }
  }

  "IndexFiles.loadPartition" should {

    "load the index and labels saved by savePartition" in {
      val dir  = Files.createTempDirectory("index-files")
      val path = new Path(dir.toUri.toString, "3")
      val conf = new Configuration()

      IndexFiles.savePartition(path, conf)(_.write(1), Some(_.write(2)))

      IndexFiles.loadPartition(path, conf)(_.read(), Some((in: InputStream) => in.read())) should be((1, Some(2)))
    }

    "skip the labels when asked not to load them" in {
      val dir  = Files.createTempDirectory("index-files")
      val path = new Path(dir.toUri.toString, "3")
      val conf = new Configuration()

      IndexFiles.savePartition(path, conf)(_.write(1), None)

      IndexFiles.loadPartition[Int, Int](path, conf)(_.read(), None) should be((1, None))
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
