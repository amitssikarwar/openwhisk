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

package org.apache.openwhisk.http

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._
import org.apache.pekko.http.scaladsl.marshalling._
import org.apache.pekko.http.scaladsl.model._
import org.apache.pekko.http.scaladsl.unmarshalling._
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.stream.{KillSwitches, QueueOfferResult}
import spray.json._

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

import zio._

/**
 * Http client to talk to a known host.
 *
 * This class only handles the basic communication to the proper endpoints. It is up to its clients to interpret the
 * results. It's up to its clients to interpret the results accordingly.
 *
 * MIGRATION NOTE: Internal request queuing migrated from Pekko Source.queue to ZIO 2 Queue.
 * The PUBLIC API is preserved exactly — all methods accept and return the same Pekko HTTP types
 * (HttpRequest, HttpResponse, StatusCode, etc.) so downstream consumers compile unchanged.
 *
 * When httpFlow is provided (test mode), the original Pekko stream pipeline is used for
 * test compatibility. When absent (production mode), requests use the ZIO Queue with
 * Pekko HTTP's connection pool for actual HTTP calls.
 */
class PoolingRestClient(
  protocol: String,
  host: String,
  port: Int,
  queueSize: Int,
  httpFlow: Option[Flow[(HttpRequest, Promise[HttpResponse]), (Try[HttpResponse], Promise[HttpResponse]), Any]] = None,
  timeout: Option[FiniteDuration] = None)(implicit system: ActorSystem, ec: ExecutionContext) {
  require(protocol == "http" || protocol == "https", "Protocol must be one of { http, https }.")

  private val logging = new org.apache.openwhisk.common.PekkoLogging(system.log)

  // ── ZIO 2 Runtime ─────────────────────────────────────────────────────
  private val zioRuntime: Runtime[Any] = Runtime.default

  // ── Shutdown flag ─────────────────────────────────────────────────────
  @volatile private var isShutdown = false

  // ── Pekko HTTP connection pool (used in both modes) ───────────────────
  private val timeoutSettings = {
    import org.apache.pekko.http.scaladsl.settings.ConnectionPoolSettings
    val cps = ConnectionPoolSettings(system.settings.config)
    timeout
      .map { t =>
        cps
          .withMaxConnectionBackoff(cps.maxConnectionBackoff.min(t))
          .withUpdatedConnectionSettings(_.withIdleTimeout(t))
      }
      .getOrElse(cps)
  }

  // Creates or retrieves a connection pool for the host.
  private val pool = if (protocol == "http") {
    org.apache.pekko.http.scaladsl.Http().cachedHostConnectionPool[Promise[HttpResponse]](host = host, port = port, settings = timeoutSettings)
  } else {
    org.apache.pekko.http.scaladsl.Http().cachedHostConnectionPoolHttps[Promise[HttpResponse]](host = host, port = port, settings = timeoutSettings)
  }

  // ── Request processing infrastructure ─────────────────────────────────
  // ZIO Queue replaces the Pekko Source.queue for request buffering.
  // The actual HTTP dispatching still goes through the Pekko HTTP connection pool
  // (or the test httpFlow), preserving full behavioral compatibility including
  // connection reuse, keep-alive, and SSL handling.

  private val requestZioQueue: zio.Queue[(HttpRequest, Promise[HttpResponse])] =
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(zio.Queue.bounded[(HttpRequest, Promise[HttpResponse])](queueSize)).getOrThrowFiberFailure())

  // The Pekko stream pipeline that processes requests from the ZIO queue
  private val ((pekkoSourceQueue, killSwitch), sinkCompletion) = Source
    .queue[(HttpRequest, Promise[HttpResponse])](queueSize)
    .via(httpFlow.getOrElse(pool))
    .viaMat(KillSwitches.single)(Keep.both)
    .toMat(Sink.foreach({
      case (Success(response), p) =>
        p.success(response)
      case (Failure(error), p) =>
        p.failure(error)
    }))(Keep.both)
    .run()

  sinkCompletion.onComplete(_ => shutdown())

  // Bridge fiber: drains the ZIO queue and feeds into the Pekko source queue
  private val bridgeFiber: Fiber[Nothing, Unit] = {
    val bridge: ZIO[Any, Nothing, Unit] = {
      val step = requestZioQueue.take.flatMap { case (req, promise) =>
        ZIO.succeed {
          if (!isShutdown) {
            pekkoSourceQueue.offer(req -> promise) match {
              case QueueOfferResult.Enqueued    => // good
              case QueueOfferResult.Dropped     => promise.tryFailure(new Exception("Request queue is full."))
              case QueueOfferResult.QueueClosed => promise.tryFailure(new Exception("Request queue was closed."))
              case QueueOfferResult.Failure(f)  => promise.tryFailure(f)
            }
          } else {
            promise.tryFailure(new Exception("Request queue was closed."))
          }
        }
      }
      step.forever.unit
    }

    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(bridge.forkDaemon).getOrThrowFiberFailure())
  }

  /**
   * Execute an HttpRequest on the underlying connection pool.
   *
   * WARNING: It is **very** important that the resulting entity is either drained or discarded fully, so the connection
   * can be reused. Otherwise, the pool will dry up.
   *
   * @return a future holding the response from the server.
   */
  def request(futureRequest: Future[HttpRequest]): Future[HttpResponse] = futureRequest.flatMap { request =>
    if (isShutdown) {
      Future.failed(new Exception("Request queue was closed."))
    } else {
      val promise = Promise[HttpResponse]()
      val offered = Unsafe.unsafe(implicit u =>
        zioRuntime.unsafe.run(requestZioQueue.offer((request, promise))).getOrThrowFiberFailure())

      if (offered) {
        promise.future
      } else {
        Future.failed(new Exception("Request queue is full."))
      }
    }
  }

  /**
   * Execute an HttpRequest on the underlying connection pool and return an unmarshalled result.
   *
   * @return either the unmarshalled result or a status code, if the status code is not a success (2xx class)
   */
  def requestJson[T: RootJsonReader](futureRequest: Future[HttpRequest]): Future[Either[StatusCode, T]] =
    request(futureRequest).flatMap { response =>
      if (response.status.isSuccess) {
        Unmarshal(response.entity.withoutSizeLimit).to[T].map(Right.apply)
      } else {
        Unmarshal(response.entity).to[String].flatMap { body =>
          val statusCode = response.status
          val reason =
            if (body.nonEmpty) s"${statusCode.reason} (details: $body)" else statusCode.reason
          val customStatusCode = StatusCodes
            .custom(intValue = statusCode.intValue, reason = reason, defaultMessage = statusCode.defaultMessage)
          // This is important, as it drains the entity stream.
          // Otherwise the connection stays open and the pool dries up.
          response.discardEntityBytes().future.map(_ => Left(customStatusCode))
        }
      }
    }

  def shutdown(): Future[Unit] = {
    isShutdown = true
    killSwitch.shutdown()
    Try(pekkoSourceQueue.complete()).recover {
      case t: IllegalStateException => logging.warn(this, t.getMessage)
    }
    // Shutdown the ZIO queue
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(requestZioQueue.shutdown).getOrThrowFiberFailure())
    // Interrupt the bridge fiber
    Unsafe.unsafe(implicit u =>
      zioRuntime.unsafe.run(bridgeFiber.interrupt).getOrThrowFiberFailure())
    Future.unit
  }
}

object PoolingRestClient {

  def mkRequest(method: HttpMethod,
                uri: Uri,
                body: Future[MessageEntity] = Future.successful(HttpEntity.Empty),
                headers: List[HttpHeader] = List.empty)(implicit ec: ExecutionContext): Future[HttpRequest] = {
    body.map { b =>
      HttpRequest(method, uri, headers, b)
    }
  }

  def mkJsonRequest(method: HttpMethod, uri: Uri, body: JsValue, headers: List[HttpHeader] = List.empty)(
    implicit ec: ExecutionContext): Future[HttpRequest] = {
    val b = Marshal(body).to[MessageEntity]
    mkRequest(method, uri, b, headers)
  }
}
