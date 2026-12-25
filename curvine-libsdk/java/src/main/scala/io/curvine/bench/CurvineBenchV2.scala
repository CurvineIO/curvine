/*
 * Copyright 2025 OPPO.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.curvine.bench
import io.curvine.executor.FixedAllocationExecutor
import org.apache.commons.lang3.RandomStringUtils
import org.apache.hadoop.fs.{FSDataInputStream, FileSystem, Path}
import org.apache.hadoop.io.IOUtils

import java.io._
import java.util.Random
import java.util.concurrent.atomic.LongAdder
import scala.collection.mutable.ArrayBuffer

class CurvineBenchV2(params: BenchParams) {
  private val dir = params.dataDir

  require(params.threads > 0 && params.fileNum > 0, "threads and fileNum must be positive")
  require(params.fileSize > 0 && params.bufferSize > 0, "fileSize and bufferSize must be positive")
  require(params.action != "fs.randomRead" || params.requests > 0, "requests must be positive")

  private val checksum = new LongAdder
  private val totalLen = new LongAdder

  private val chunks = Math.toIntExact(1 + (params.fileSize - 1) / params.bufferSize)

  private def chunkLength(offset: Long): Int =
    math.min(params.fileSize - offset, params.bufferSize).toInt

  private lazy val fs: FileSystem = {
    val uri = new Path(if (dir.startsWith("cv://")) dir else s"cv://$dir").toUri
    FileSystem.get(uri, Utils.getCurvineConf)
  }

  private val isFuse = params.action.startsWith("fuse.")
  private val action = params.action match {
    case "fs.read" | "fuse.read" => "read"
    case "fs.write" | "fuse.write" => "write"
    case "fs.pread" => "pread"
    case "fs.randomRead" => "randomRead"
    case other => throw new IllegalArgumentException(s"Unsupported action $other")
  }

  protected def createReader(index: Int): DataInputStream = {
    if (!isFuse) return fs.open(new Path(dir, index.toString))
    val file = new File(dir, index.toString)
    val in = if (params.useNIO) new NIOFileInputStream(file, params.bufferSize) else new FileInputStream(file)
    new DataInputStream(in)
  }

  private def createWriter(index: Int): DataOutputStream = {
    if (!isFuse) return fs.create(new Path(dir, index.toString), true)
    val file = new File(dir, index.toString)
    val out = if (params.useNIO) new NIOFileOutputStream(file, params.bufferSize) else new FileOutputStream(file)
    new DataOutputStream(out)
  }

  def getChecksum: Long = checksum.longValue()

  def getTotalLen: Long = totalLen.longValue()

  def getTotalLenString: String = Utils.bytesToString(getTotalLen)

  def run(): Double = {
    if (action == "write") {
      if (isFuse) new File(dir).mkdirs() else fs.mkdirs(new Path(dir))
      runFiles(createWriter, writeBuffers()) { (writer, buffers, _) =>
        for (i <- 0 until chunks) {
          val bytes = buffers(i % buffers.length)
          val length = chunkLength(i.toLong * params.bufferSize)
          writer.write(bytes, 0, length)
          record(bytes, length)
        }
      }
    } else {
      runFiles(createReader, new Array[Byte](params.bufferSize))(readFile)
    }
  }

  private def writeBuffers(): Array[Array[Byte]] =
    Array.fill(3)((RandomStringUtils.randomAscii(params.bufferSize - 1) + "\n")
      .getBytes(java.nio.charset.StandardCharsets.US_ASCII))

  private def readFile(reader: DataInputStream, bytes: Array[Byte], index: Int): Unit = {
    // Use the same aligned offsets for a given file regardless of task scheduling.
    val random = new Random(785L + index)
    val randomRead = action == "randomRead"
    val requests = if (randomRead) params.requests else chunks
    for (i <- 0 until requests) {
      val chunk = if (randomRead) random.nextInt(chunks) else i
      val offset = chunk.toLong * params.bufferSize
      val length = chunkLength(offset)
      if (action == "read") reader.readFully(bytes, 0, length)
      else reader.asInstanceOf[FSDataInputStream].readFully(offset, bytes, 0, length)
      record(bytes, length)
    }
  }

  private def record(bytes: Array[Byte], length: Int): Unit = {
    totalLen.add(length)
    if (params.checksum) {
      checksum.add(Utils.crc32(if (length == bytes.length) bytes else bytes.take(length)))
    }
  }

  // Prepare outside the timer. Each submitted task owns its stream, including close.
  private def runFiles[S <: Closeable, B](open: Int => S, buffer: => B)(io: (S, B, Int) => Unit): Double = {
    val files = ArrayBuffer.empty[(S, B)]
    var submitted = 0
    try {
      for (index <- 0 until params.fileNum) {
        val data = buffer
        files += ((open(index), data))
      }
      val executor = new FixedAllocationExecutor(params.threads, 100, 0)
      try {
        val start = System.nanoTime()
        val tasks = files.indices.map { index =>
          val (stream, data) = files(index)
          val task: Runnable = () => try io(stream, data, index) finally stream.close()
          val future = executor.submit(index, task)
          submitted += 1
          future
        }
        tasks.foreach(_.get())
        (System.nanoTime() - start) / 1e9
      } finally {
        executor.shutdown()
      }
    } finally {
      files.iterator.drop(submitted).foreach(file => IOUtils.closeStream(file._1))
    }
  }
}

object CurvineBenchV2 {
  def main(args: Array[String]): Unit = {
    val params = BenchParams.buildFromArgs(args)
    val bench = new CurvineBenchV2(params)
    val cost = bench.run()

    val speed = (bench.getTotalLen / cost).toLong
    val bandwidth = Utils.bytesToString(speed * 8).replace("B", "bit")
    println(s"${params.action} bench end\n"
      + s"size: ${bench.getTotalLenString}, bytes: ${bench.getTotalLen}, cost: $cost s, "
      + s"speed: ${Utils.bytesToString(speed)}/s, width: $bandwidth/s\n"
      + s"checksum: ${bench.getChecksum}\nparams: $params")
  }
}
