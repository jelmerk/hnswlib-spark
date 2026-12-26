package com.github.jelmerk.index

import java.io.{
  ByteArrayInputStream,
  ByteArrayOutputStream,
  IOException,
  ObjectInput,
  ObjectInputStream,
  ObjectOutput,
  ObjectOutputStream
}

import com.github.jelmerk.hnswlib.scala.ObjectSerializer
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class LabelStoreSpec extends AnyWordSpec {

  private implicit object IntSerializer extends ObjectSerializer[Int] {
    override def write(item: Int, out: ObjectOutput): Unit = out.writeInt(item)
    override def read(in: ObjectInput): Int                = in.readInt()
  }

  private implicit object LongSerializer extends ObjectSerializer[Long] {
    override def write(item: Long, out: ObjectOutput): Unit = out.writeLong(item)
    override def read(in: ObjectInput): Long                = in.readLong()
  }

  private implicit object StringSerializer extends ObjectSerializer[String] {
    override def write(item: String, out: ObjectOutput): Unit = out.writeUTF(item)
    override def read(in: ObjectInput): String                = in.readUTF()
  }

  private def saveAndLoad[TId: scala.reflect.ClassTag: ObjectSerializer](store: LabelStore[TId]): LabelStore[TId] = {
    val out = new ByteArrayOutputStream()
    store.save(out)
    LabelStore.load[TId](new ByteArrayInputStream(out.toByteArray))
  }

  "LabelStore" should {

    "return the label and weight of every item it stores" in {
      val store = LabelStore[Int]()
      (0 until 1000).foreach(id => store.put(id, id % 7, id + 0.5))

      store.size should be(1000)
      (0 until 1000).foreach { id =>
        store.label(id) should be(id % 7)
        store.weight(id) should be(id + 0.5)
      }
    }

    "replace the label and weight of an item that is stored again" in {
      val store = LabelStore[Int]()
      store.put(1, 2.0, 3.0)
      store.put(1, 4.0, 5.0)

      store.size should be(1)
      store.label(1) should be(4.0)
      store.weight(1) should be(5.0)
    }

    "give weight 1 to items stored without a weight" in {
      val store = LabelStore[Int]()
      store.put(1, 2.0)
      store.hasWeights should be(false)

      store.put(2, 3.0, 4.0)

      store.hasWeights should be(true)
      store.weight(1) should be(1.0)
      store.weight(2) should be(4.0)
    }

    "fail for an item it does not store" in {
      val store = LabelStore[Int]()
      store.put(1, 2.0)

      store.contains(1) should be(true)
      store.contains(2) should be(false)
      a[NoSuchElementException] should be thrownBy store.label(2)
      a[NoSuchElementException] should be thrownBy store.weight(2)
    }

    "store items with long and string identifiers" in {
      val longs = LabelStore[Long]()
      longs.put(Long.MaxValue, 1.0)
      longs.put(Long.MinValue, 2.0)

      longs.label(Long.MaxValue) should be(1.0)
      longs.label(Long.MinValue) should be(2.0)

      val strings = LabelStore[String]()
      (0 until 100).foreach(id => strings.put(s"item$id", id))

      strings.size should be(100)
      strings.label("item42") should be(42.0)
    }

    "load what it saved" in {
      val unweighted = LabelStore[String]()
      (0 until 100).foreach(id => unweighted.put(s"item$id", id))

      val loadedUnweighted = saveAndLoad(unweighted)

      loadedUnweighted.size should be(100)
      loadedUnweighted.hasWeights should be(false)
      (0 until 100).foreach(id => loadedUnweighted.label(s"item$id") should be(id.toDouble))

      val weighted = LabelStore[Long]()
      (0 until 100).foreach(id => weighted.put(id.toLong, id, id * 2.0))

      val loadedWeighted = saveAndLoad(weighted)

      loadedWeighted.hasWeights should be(true)
      (0 until 100).foreach { id =>
        loadedWeighted.label(id.toLong) should be(id.toDouble)
        loadedWeighted.weight(id.toLong) should be(id * 2.0)
      }
    }

    "store more items after loading" in {
      val store = LabelStore[Int]()
      store.put(1, 1.0)

      val loaded = saveAndLoad(store)
      (2 until 100).foreach(id => loaded.put(id, id))

      loaded.size should be(99)
      loaded.label(1) should be(1.0)
      loaded.label(99) should be(99.0)
    }

    "reject labels saved in an unknown format" in {
      val out       = new ByteArrayOutputStream()
      val objectOut = new ObjectOutputStream(out)
      objectOut.writeInt(99)
      objectOut.flush()

      an[IOException] should be thrownBy LabelStore.load[Int](new ByteArrayInputStream(out.toByteArray))
    }

    "survive java serialization" in {
      val store = LabelStore[String]()
      store.put("a", 1.0, 2.0)

      val out       = new ByteArrayOutputStream()
      val objectOut = new ObjectOutputStream(out)
      objectOut.writeObject(store)
      objectOut.close()

      val copy = new ObjectInputStream(new ByteArrayInputStream(out.toByteArray))
        .readObject()
        .asInstanceOf[LabelStore[String]]

      copy.label("a") should be(1.0)
      copy.weight("a") should be(2.0)
    }

    "report more memory when it stores more items" in {
      val small = LabelStore[String]()
      small.put("a", 1.0)

      val large = LabelStore[String]()
      (0 until 1000).foreach(id => large.put(s"item$id", id))

      small.ramBytesUsed should be > 0L
      large.ramBytesUsed should be > small.ramBytesUsed
    }
  }
}
