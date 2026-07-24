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

package org.apache.openwhisk.core.zio

import scala.concurrent.Future

import zio.{CancelableFuture, Runtime, Unsafe, ZIO}

/**
 * Process-wide ZIO 2 runtime used as an implementation detail by
 * `MessageFeed` and `PoolingRestClient`. This is intentionally minimal: the
 * public APIs of those two classes remain Pekko/Future-based, and this object
 * only exists so we can `unsafeRun`/`unsafeRunToFuture` ZIO effects from within
 * a Pekko actor callback or `Future` chain.
 *
 * See `20260724_log.md` for the rationale (ZIO-under-Pekko-facade migration).
 */
private[openwhisk] object ZioRuntime {

  /** Default ZIO runtime; sufficient for our fibers and blocking calls. */
  val runtime: Runtime[Any] = Runtime.default

  /** Fire-and-forget: run an effect to a `Future[A]` from any Scala thread. */
  def unsafeRunToFuture[A](effect: ZIO[Any, Throwable, A]): CancelableFuture[A] =
    Unsafe.unsafe { implicit u =>
      runtime.unsafe.runToFuture(effect)
    }

  /** Same, but eats the result (returns Unit). */
  def unsafeFork[A](effect: ZIO[Any, Throwable, A]): Unit = {
    val _ = unsafeRunToFuture(effect)
  }

  /** Blocking synchronous run — used only for `close`/`shutdown` bridges. */
  def unsafeRun[A](effect: ZIO[Any, Throwable, A]): A =
    Unsafe.unsafe { implicit u =>
      runtime.unsafe.run(effect).getOrThrowFiberFailure()
    }

  /** Convenience: convert a Future to a Future by way of a ZIO effect. */
  def blockingFuture[A](thunk: => A): Future[A] =
    unsafeRunToFuture(ZIO.attemptBlocking(thunk))
}
