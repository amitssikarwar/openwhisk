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
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._
import org.apache.pekko.http.scaladsl.marshalling._
import org.apache.pekko.http.scaladsl.model._
import org.apache.pekko.http.scaladsl.settings.ConnectionPoolSettings
import org.apache.pekko.http.scaladsl.unmarshalling._
import org.apache.pekko.stream.scaladsl.{Flow, _}
import org.apache.pekko.stream.{KillSwitches, QueueOfferResult}
import org.apache.openwhisk.common.PekkoLogging
import org.apache.openwhisk.core.zio.ZioRuntime
import spray.json._
import zio.{Ref, ZIO}

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

/**
 * Http client to talk to a known host.
 *
 * This class only handles the basic communication to the proper endpoints. It is up to its clients to interpret the
 * results. It is built on pekko-http host-level connection pools; compared to single requests, it saves some time
 * on each request because it doesn't need to look up the pool corresponding to the host. It is also easier to add an
 * extra queueing mechanism.
 *
 * IMPLEMENTATION NOTE (ZIO 2 migration):
 *   The public API of this class is deliberately unchanged — the constructor
 *   signature, `request`, `requestJson`, `shutdown`, and the companion
 *   `mkRequest`/`mkJsonRequest` all return the same Future-based shapes they
 *   did under the Pekko-Streams-only implementation, and sub-classes
 *   (`CouchDbRestClient`, `PekkoContainerClient`, `ElasticSearchRestClient`)
 *   compile unchanged.
 *
 *   Internally the enqueue path, shutdown state, and error dispatch are now
 *   expressed as ZIO effects run through `ZioRuntime`. The pool `Flow`, the
 *   `KillSwitch`, and the terminal `Sink.foreach` that completes response
 *   promises remain Pekko-Streams — the underlying pool is a Pekko-HTTP
 *   artifact and there is no benefit to bridging it purely for its own sake.
 *   See `20260724_log.md` §6 for the rationale.
 */
class PoolingRestClient(
  protocol: String,
  host: String,
  port: Int,
  queueSize: Int,
  httpFlow: Option[Flow[(HttpRequest, Promise[HttpResponse]), (Try[HttpResponse], Promise[HttpResponse]), Any]] = None,
  timeout: Option[FiniteDuration] = None)(implicit system: ActorSystem, ec: ExecutionContext) {
  require(protocol == "http" || protocol == "https", "Protocol must be one of { http, https }.")

  private val logging = new PekkoLogging(system.log)

  //if specified, override the ClientConnection idle-timeout and keepalive socket option value
  private val timeoutSettings = {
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
    Http().cachedHostConnectionPool[Promise[HttpResponse]](host = host, port = port, settings = timeoutSettings)
  } else {
    Http().cachedHostConnectionPoolHttps[Promise[HttpResponse]](host = host, port = port, settings = timeoutSettings)
  }

  // Additional queue in case all connections are busy. Should hardly ever be
  // filled in practice but can be useful, e.g., in tests starting many
  // asynchronous requests in a very short period of time.
  //
  // Materialised eagerly so the pool is warm by the time `request` is called.
  // Materialised value: `((requestQueue, killSwitch), sinkCompletion)`,
  // exactly as before the migration — the enqueue path below still relies on
  // the synchronous `BoundedSourceQueue.offer` returning a QueueOfferResult.
  private val ((requestQueue, killSwitch), sinkCompletion) = Source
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

  // ZIO-owned shutdown state. We use a ZIO `Ref` for the closed flag so that
  // concurrent shutdown observers (the `sinkCompletion.onComplete` callback
  // and any explicit `shutdown()` call) go through the same effectful,
  // atomic transition. `unsafeRun` on a `Ref.make` is cheap and one-shot.
  private val closedRef: Ref[Boolean] = ZioRuntime.unsafeRun(Ref.make(false))

  /**
   * Enqueue one item. This is a ZIO effect so the offer decision, the
   * translation from Pekko's `QueueOfferResult` into a Scala `Try[Unit]`, and
   * the closed-flag check all live in one place — much easier to reason about
   * than the original nested match.
   */
  private def enqueue(request: HttpRequest, promise: Promise[HttpResponse]): ZIO[Any, Throwable, Unit] =
    closedRef.get.flatMap {
      case true =>
        ZIO.fail(new Exception("Request queue was closed."))
      case false =>
        ZIO.attempt(requestQueue.offer(request -> promise)).flatMap {
          case QueueOfferResult.Enqueued    => ZIO.unit
          case QueueOfferResult.Dropped     => ZIO.fail(new Exception("Request queue is full."))
          case QueueOfferResult.QueueClosed => ZIO.fail(new Exception("Request queue was closed."))
          case QueueOfferResult.Failure(f)  => ZIO.fail(f)
        }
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
    val promise = Promise[HttpResponse]

    // Run the enqueue effect. On success we return the promise's future so
    // the caller waits for the pool to complete it; on failure we surface the
    // typed error as a failed Future — same shape as the original.
    val enqueued: Future[Unit] = ZioRuntime.unsafeRunToFuture(enqueue(request, promise))
    enqueued.flatMap(_ => promise.future)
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
    // Flip the closed flag exactly once, then tear down the Pekko-Streams
    // half. `closedRef.set` is idempotent, but the outer `killSwitch.shutdown`
    // and `requestQueue.complete` calls are already idempotent as-is on
    // Pekko-Streams (they no-op after the first call, modulo the
    // IllegalStateException below that the original also handled).
    ZioRuntime.unsafeFork(closedRef.set(true))
    killSwitch.shutdown()
    Try(requestQueue.complete()).recover {
      case t: IllegalStateException => logging.warn(this, t.getMessage)
    }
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
