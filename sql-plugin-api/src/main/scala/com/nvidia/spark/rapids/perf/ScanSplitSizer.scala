/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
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

package com.nvidia.spark.rapids.perf

/** Pure split arithmetic. */
object ScanSplitSizer {

  /** `targetBytes / ratio`, the split that decodes to one batch; 0 if unusable. */
  def rawSplit(ratio: Double, targetBytes: Long): Long = {
    if (ratio <= 0.0d || ratio.isNaN || ratio.isInfinite || targetBytes <= 0L) {
      0L
    } else {
      (targetBytes.toDouble / ratio).toLong
    }
  }

  /**
   * Clamps a raw split to
   * `[floorBytes, min(capBytes, max(listedBytes / minPartitionNum, maxSplitBytes))]`, or returns
   * `maxSplitBytes` when `raw` is unusable or the ceiling is below `floorBytes`.
   *
   * The ceiling keeps about `minPartitionNum` tasks, but is never below the static split: the
   * static split already carries the parallelism its source chose (Spark's bytes per core, or an
   * Iceberg split size set for the read), so only the learned ratio may make a split smaller.
   */
  /**
   * The packing target that gives `splitBytes` of data per group when a packer weighs each piece
   * as `max(piece bytes, open cost)`: `splitBytes` scaled by `weightedBytes / dataBytes`.
   * Returns `splitBytes` when there is no data or the weight is not above it.
   */
  def weightedSplit(splitBytes: Long, dataBytes: Long, weightedBytes: Long): Long = {
    if (splitBytes <= 0L || dataBytes <= 0L || weightedBytes <= dataBytes) {
      splitBytes
    } else {
      val scaled = splitBytes.toDouble * weightedBytes / dataBytes
      if (scaled >= Long.MaxValue.toDouble) Long.MaxValue else scaled.toLong
    }
  }

  def bound(
      raw: Long,
      listedBytes: Long,
      minPartitionNum: Long,
      maxSplitBytes: Long,
      floorBytes: Long,
      capBytes: Long): Long = {
    if (raw <= 0L) {
      maxSplitBytes
    } else {
      val parallelismCeiling =
        if (minPartitionNum > 0L) {
          math.max(math.max(1L, listedBytes / minPartitionNum), maxSplitBytes)
        } else {
          capBytes
        }
      val ceiling = math.min(capBytes, parallelismCeiling)
      if (ceiling < floorBytes) {
        maxSplitBytes
      } else {
        math.max(floorBytes, math.min(ceiling, raw))
      }
    }
  }

}
