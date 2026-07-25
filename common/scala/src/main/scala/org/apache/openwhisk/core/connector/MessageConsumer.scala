/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.openwhisk.core.connector

import scala.collection.immutable
import scala.concurrent.Future
import scala.concurrent.duration._
import org.apache.kafka.clients.consumer.CommitFailedException
import org.apache.pekko.actor.Actor
import org.apache.openwhisk.common.Logging
import org.apache.openwhisk.common.TransactionId
import zio._

trait MessageConsumer {

  /** The maximum number of messages peeked (i.e., max number of messages retrieved during a long poll). */
  val maxPeek: Int

  /**
   * Gets messages via a long poll. May or may not remove messages
   * from the message connector. Use commit() to ensure messages are
   * removed from the connector.
   *
   * @param duration for the long poll
   * @return iterable collection (topic, partition, offset, bytes)
   */
  def peek(duration: FiniteDuration, retry: Int = 3): Iterable[(String, Int, Long, Array[Byte])]

  /**
   * Commits offsets from last peek operation to ensure they are removed
   * from the connector.
   */
  def commit(retry: Int = 3): Unit

  /** Closes consumer. */
  def close(): Unit

}

object MessageFeed {
  // These sealed traits and case objects are preserved for downstream compatibility.
  // Downstream code references MessageFeed.Idle, MessageFeed.FillingPipeline, etc. in tests.
  protected sealed trait FeedState
  protected[connector] case object Idle extends FeedState
  protected[connector] case object FillingPipeline extends FeedState
  protected[connector] case object DrainingPipeline extends FeedState

  protected sealed trait FeedData
  private case object NoData extends FeedData

  /** Indicates the consumer is ready to accept messages from the message bus for processing. */
  object Ready

  /** Steady state message, indicates capacity in downstream process to receive more messages. */
  object Processed

  /** Indicates the fill operation has completed. */
  private[connector] case class FillCompleted(messages: Seq[(String, Int, Long, Array[Byte])])
}

/**
 * This class polls the message bus for new messages and dispatches them to the given
 * handler. It tracks the number of messages dispatched and will not dispatch new
 * messages until some number of them are acknowledged.
 *
 * This is used by the invoker to pull messages from the message bus and apply back pressure
 * when the invoker does not have resources to complete processing messages (i.e., no containers
 * are available to run new actions). It is also used in the load balancer to consume active
 * ack messages.
 * When the invoker releases resources (by reclaiming containers) it will send a message
 * to this actor which will then attempt to fill the pipeline with new messages.
 *
 * The actor tries to fill the pipeline with additional messages while the number
 * of outstanding requests is below the pipeline fill threshold.
 *
 * MIGRATION NOTE: Internals migrated from Pekko FSM to ZIO 2 Ref/Queue/fiber.
 * The class still extends Actor to preserve the ActorRef-based public API that
 * all downstream consumers rely on (feed ! MessageFeed.Ready, feed ! MessageFeed.Processed).
 */
@throws[IllegalArgumentException]
class MessageFeed(description: String,
                  logging: Logging,
                  consumer: MessageConsumer,
                  maximumHandlerCapacity: Int,
                  longPollDuration: FiniteDuration,
                  handler: Array[Byte] => Future[Unit],
                  autoStart: Boolean = true,
                  logHandoff: Boolean = true)
    extends Actor {
  import MessageFeed._

  // double-buffer to make up for message bus read overhead
  val maxPipelineDepth = maximumHandlerCapacity * 2
  private val pipelineFillThreshold = maxPipelineDepth - consumer.maxPeek

  require(
    consumer.maxPeek <= maxPipelineDepth,
    "consumer may not yield more messages per peek than permitted by max depth")

  private implicit val tid = TransactionId.dispatcher

  logging.info(
    this,
    s"handler capacity = $maximumHandlerCapacity, pipeline fill at = $pipelineFillThreshold, pipeline depth = $maxPipelineDepth")

  // ── ZIO 2 internal state ──────────────────────────────────────────────
  // Replace Pekko FSM mutable state with ZIO Refs for safe concurrent access.
  // The ZIO runtime is created once per MessageFeed instance.

  private val zioRuntime: Runtime[Any] = Runtime.default

  // State managed via ZIO Refs
  private val stateRef: Ref[FeedState] =
    Unsafe.unsafe(implicit u => zioRuntime.unsafe.run(Ref.make[FeedState](Idle)).getOrThrowFiberFailure())

  private val outstandingMessagesRef: Ref[immutable.Queue[(String, Int, Long, Array[Byte])]] =
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(Ref.make(immutable.Queue.empty[(String, Int, Long, Array[Byte])])).getOrThrowFiberFailure())

  private val handlerCapacityRef: Ref[Int] =
    Unsafe.unsafe(implicit u => zioRuntime.unsafe.run(Ref.make(maximumHandlerCapacity)).getOrThrowFiberFailure())

  // A ZIO Queue to sequence incoming messages (Ready, Processed, FillCompleted)
  // into the state machine without race conditions.
  private val commandQueue: zio.Queue[Any] =
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(zio.Queue.unbounded[Any]).getOrThrowFiberFailure())

  // The processing fiber runs the state machine loop
  private val processingFiber: Fiber[Nothing, Unit] =
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(processLoop.forkDaemon).getOrThrowFiberFailure())

  // Auto-start: enqueue Ready
  if (autoStart) {
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(commandQueue.offer(Ready)).getOrThrowFiberFailure())
  }

  // ── Actor receive: bridge Pekko messages into ZIO command queue ─────
  override def receive: Receive = {
    case Ready =>
      Unsafe.unsafe(implicit u =>
        zioRuntime.unsafe.run(commandQueue.offer(Ready)).getOrThrowFiberFailure())

    case Processed =>
      Unsafe.unsafe(implicit u =>
        zioRuntime.unsafe.run(commandQueue.offer(Processed)).getOrThrowFiberFailure())

    case fc: FillCompleted =>
      Unsafe.unsafe(implicit u =>
        zioRuntime.unsafe.run(commandQueue.offer(fc)).getOrThrowFiberFailure())

    case _ => // ignore unknown messages (same as Pekko FSM default)
  }

  override def postStop(): Unit = {
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(processingFiber.interrupt).getOrThrowFiberFailure())
    super.postStop()
  }

  // ── ZIO state machine loop ────────────────────────────────────────────
  // This loop replaces the Pekko FSM when/goto/stay logic with an
  // equivalent ZIO-based event loop reading from the command queue.

  private def processLoop: ZIO[Any, Nothing, Unit] = {
    val step: ZIO[Any, Nothing, Unit] = commandQueue.take.flatMap { cmd =>
      stateRef.get.flatMap { currentState =>
        processCommand(currentState, cmd)
      }
    }
    step.forever.unit
  }

  private def processCommand(state: FeedState, cmd: Any): ZIO[Any, Nothing, Unit] = cmd match {
    case Ready if state == Idle =>
      for {
        _ <- fillPipelineZIO()
        _ <- stateRef.set(FillingPipeline)
      } yield ()

    case Processed if state == FillingPipeline =>
      for {
        _ <- updateHandlerCapacityZIO()
        _ <- sendOutstandingMessagesZIO()
      } yield ()

    case fc: FillCompleted if state == FillingPipeline =>
      for {
        _ <- outstandingMessagesRef.update(_ ++ fc.messages)
        _ <- sendOutstandingMessagesZIO()
        shouldFill <- shouldFillQueueZIO()
        _ <- if (shouldFill) {
          fillPipelineZIO()
          // stay in FillingPipeline
        } else {
          stateRef.set(DrainingPipeline)
        }
      } yield ()

    case Processed if state == DrainingPipeline =>
      for {
        _ <- updateHandlerCapacityZIO()
        _ <- sendOutstandingMessagesZIO()
        shouldFill <- shouldFillQueueZIO()
        _ <- if (shouldFill) {
          fillPipelineZIO() *> stateRef.set(FillingPipeline)
        } else {
          ZIO.unit // stay in DrainingPipeline
        }
      } yield ()

    case _ =>
      ZIO.unit // ignore unexpected messages in current state (same as Pekko FSM stay)
  }

  // ── ZIO implementations of the original private methods ───────────────

  private def fillPipelineZIO(): ZIO[Any, Nothing, Unit] = {
    outstandingMessagesRef.get.flatMap { outstanding =>
      if (outstanding.size <= pipelineFillThreshold) {
        // Run the blocking peek/commit on a blocking thread pool, then
        // enqueue the FillCompleted result back into our command queue
        // (equivalent to the original Future(...).pipeTo(self) pattern).
        val fillEffect: ZIO[Any, Nothing, Unit] = ZIO.attemptBlocking {
          val records = consumer.peek(longPollDuration)
          consumer.commit()
          FillCompleted(records.toSeq)
        }.catchAll {
          case e: CommitFailedException =>
            ZIO.succeed {
              logging.error(this, s"failed to commit $description consumer offset: $e")
              FillCompleted(Seq.empty)
            }
          case e: Throwable =>
            ZIO.succeed {
              logging.error(this, s"exception while pulling new $description records: $e")
              FillCompleted(Seq.empty)
            }
        }.flatMap(fc => commandQueue.offer(fc).unit)

        fillEffect.forkDaemon.unit
      } else {
        ZIO.succeed(logging.error(this, s"dropping fill request until $description feed is drained"))
      }
    }
  }

  private def sendOutstandingMessagesZIO(): ZIO[Any, Nothing, Unit] = {
    // Recursive send loop, same logic as the @tailrec original
    def loop(): ZIO[Any, Nothing, Unit] = {
      for {
        outstanding <- outstandingMessagesRef.get
        capacity <- handlerCapacityRef.get
        _ <- if (outstanding.nonEmpty && capacity > 0) {
          val (topic, partition, offset, bytes) = outstanding.head
          for {
            _ <- outstandingMessagesRef.set(outstanding.tail)
            _ <- ZIO.succeed {
              val occupancy = outstanding.size
              if (logHandoff) logging.debug(this, s"processing $topic[$partition][$offset] ($occupancy/$capacity)")
              handler(bytes)
            }
            _ <- handlerCapacityRef.update(_ - 1)
            _ <- loop()
          } yield ()
        } else {
          ZIO.unit
        }
      } yield ()
    }
    loop()
  }

  private def shouldFillQueueZIO(): ZIO[Any, Nothing, Boolean] = {
    for {
      outstanding <- outstandingMessagesRef.get
      capacity <- handlerCapacityRef.get
    } yield {
      val occupancy = outstanding.size
      if (occupancy <= pipelineFillThreshold) {
        logging.debug(
          this,
          s"$description pipeline has capacity: $occupancy <= $pipelineFillThreshold ($capacity)")
        true
      } else {
        logging.debug(this, s"$description pipeline must drain: $occupancy > $pipelineFillThreshold")
        false
      }
    }
  }

  private def updateHandlerCapacityZIO(): ZIO[Any, Nothing, Unit] = {
    handlerCapacityRef.get.flatMap { capacity =>
      ZIO.succeed(logging.debug(self, s"$description received processed msg, current capacity = $capacity")).flatMap {
        _ =>
          if (capacity < maximumHandlerCapacity) {
            handlerCapacityRef.update(_ + 1).unit
          } else {
            ZIO.succeed {
              if (capacity > maximumHandlerCapacity)
                logging.error(self, s"$description capacity already at max")
            }
          }
      }
    }
  }
}
