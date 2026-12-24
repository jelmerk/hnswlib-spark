package com.github.jelmerk.spark.knn

import com.github.jelmerk.hnswlib.core.Accountable
import com.github.jelmerk.spark.quantization.Sq8Vector
import org.apache.spark.ml.linalg.Vectors
import org.github.jamm.MemoryMeter
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class IndexItemRamUsageSpec extends AnyWordSpec {

  private val meter = MemoryMeter.builder().build()

  private val floats  = Array.tabulate(96)(_.toFloat)
  private val doubles = Array.tabulate(96)(_.toDouble)
  private val dense   = Vectors.dense(doubles)
  private val sparse  = Vectors.sparse(1000, Array(1, 5, 9), Array(0.1, 0.2, 0.3))
  private val code    = Sq8Vector(Array.fill(96)(7.toByte), 0.5f, 1f)

  private val items: Seq[Accountable] = Seq(
    IntFloatArrayIndexItem(1, floats),
    LongFloatArrayIndexItem(1L, floats),
    StringFloatArrayIndexItem("item-123456", floats),
    IntDoubleArrayIndexItem(1, doubles),
    LongDoubleArrayIndexItem(1L, doubles),
    StringDoubleArrayIndexItem("item-123456", doubles),
    IntVectorIndexItem(1, dense),
    LongVectorIndexItem(1L, sparse),
    StringVectorIndexItem("item-123456", dense),
    IntSq8VectorIndexItem(1, code),
    LongSq8VectorIndexItem(1L, code),
    StringSq8VectorIndexItem("item-123456", code)
  )

  "Index items" should {

    "report the heap memory they use" in {
      items.foreach { item =>
        withClue(item.getClass.getSimpleName) {
          item.ramBytesUsed() should be(meter.measureDeep(item))
        }
      }
    }
  }

  "Sq8Vector" should {

    "report the heap memory it uses" in {
      Seq(0, 1, 7, 768).foreach { length =>
        val vector = Sq8Vector(new Array[Byte](length), 0.5f, 1f)
        vector.ramBytesUsed() should be(meter.measureDeep(vector))
      }
    }
  }
}
