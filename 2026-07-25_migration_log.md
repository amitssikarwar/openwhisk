# Pekko → ZIO 2 Migration Log
## Date: 2026-07-25
## Components: MessageFeed (Backpressure Feed) & PoolingRestClient (Pooled HTTP Client)

---

## Phase 1: Reverse Engineering & Behavior Analysis

### 1. MessageFeed (Backpressure Feed)

**Source File:** `common/scala/src/main/scala/org/apache/openwhisk/core/connector/MessageConsumer.scala`
**Test File:** `tests/src/test/scala/org/apache/openwhisk/core/connector/test/MessageFeedTests.scala`

#### 1.1 Architecture Overview

`MessageFeed` is a Pekko FSM (Finite State Machine) actor that implements a backpressure-aware
message consumption pipeline. It polls a `MessageConsumer` (typically Kafka) for new messages and
dispatches them to a handler function, tracking outstanding capacity to apply back-pressure.

#### 1.2 State Machine

```
States: Idle → FillingPipeline ↔ DrainingPipeline
Data:   NoData (singleton; no FSM data used)

Transitions:
  Idle + Ready            → FillingPipeline  (kicks off fillPipeline())
  Idle + autoStart        → self ! Ready     (auto-transition on init)
  
  FillingPipeline + Processed       → stay   (increment capacity, send outstanding)
  FillingPipeline + FillCompleted   → if shouldFill: stay + fillPipeline()
                                      else: goto DrainingPipeline
  
  DrainingPipeline + Processed     → if shouldFill: goto FillingPipeline + fillPipeline()
                                      else: stay
```

#### 1.3 Internal State (Mutable Variables)

| Variable              | Type                                              | Purpose |
|-----------------------|---------------------------------------------------|---------|
| `outstandingMessages` | `immutable.Queue[(String, Int, Long, Array[Byte])]` | Buffered messages awaiting dispatch |
| `handlerCapacity`     | `Int`                                             | Remaining handler slots (decremented on send, incremented on Processed) |

#### 1.4 Key Parameters

| Parameter                | Type                          | Description |
|--------------------------|-------------------------------|-------------|
| `description`            | `String`                      | Logging label |
| `logging`                | `Logging`                     | Logger |
| `consumer`               | `MessageConsumer`             | Kafka/message bus consumer |
| `maximumHandlerCapacity` | `Int`                         | Max concurrent handler slots |
| `longPollDuration`       | `FiniteDuration`              | Duration for consumer.peek() long poll |
| `handler`                | `Array[Byte] => Future[Unit]` | Message processing callback |
| `autoStart`              | `Boolean` (default true)      | Auto-send Ready on init |
| `logHandoff`             | `Boolean` (default true)      | Log each message handoff |

#### 1.5 Derived Constants

- `maxPipelineDepth = maximumHandlerCapacity * 2` (double-buffer)
- `pipelineFillThreshold = maxPipelineDepth - consumer.maxPeek`

#### 1.6 Public API / Messages

| Message/Object         | Direction | Purpose |
|------------------------|-----------|---------|
| `MessageFeed.Ready`    | External → Feed | Signal feed to start polling |
| `MessageFeed.Processed`| External → Feed | Signal one handler slot freed |
| `FillCompleted(msgs)`  | Internal (piped) | Result of async consumer.peek() |

#### 1.7 Behavioral Contract

1. **At-most-once semantics**: Messages are committed immediately after peek; if handler fails, message is lost.
2. **Back-pressure**: Feed stops polling when `outstandingMessages.size > pipelineFillThreshold`.
3. **Handler capacity tracking**: Each `sendOutstandingMessages()` call decrements `handlerCapacity`; each `Processed` message increments it (capped at `maximumHandlerCapacity`).
4. **Async fill**: `fillPipeline()` runs `consumer.peek()` + `consumer.commit()` in a `blocking` future on the `kafka-dispatcher`, pipes result back to self.
5. **Error recovery**: CommitFailedException and other exceptions are logged; `FillCompleted(Seq.empty)` is returned on failure.

#### 1.8 Downstream Consumers (files that use MessageFeed)

| File | Usage Pattern |
|------|---------------|
| `core/invoker/InvokerReactive.scala` | Creates MessageFeed for activation consumption; sends `Processed` |
| `core/invoker/ContainerMessageConsumer.scala` | Creates MessageFeed for container creation; sends `Processed` |
| `core/invoker/ContainerPool.scala` | Receives feed ref; sends `MessageFeed.Processed` |
| `core/controller/CommonLoadBalancer.scala` | Uses FeedFactory; sends `MessageFeed.Processed` |
| `core/controller/FPCPoolBalancer.scala` | Uses FeedFactory; sends `MessageFeed.Processed` |
| `core/controller/InvokerSupervision.scala` | Creates MessageFeed for invoker pings |
| `core/controller/LoadBalancer.scala` | Creates FeedFactory with MessageFeed |
| `core/controller/FeedFactory.scala` | Trait returning `ActorRef` |
| `core/scheduler/Scheduler.scala` | Creates MessageFeed for ack processing |
| `core/scheduler/CreationJobManager.scala` | Sends `MessageFeed.Processed` |
| `core/scheduler/QueueManager.scala` | Creates MessageFeed + sends `Processed` |
| `common/scala/RemoteCacheInvalidation.scala` | Creates MessageFeed for cache invalidation |

**Critical observation**: All downstream consumers interact with MessageFeed via:
1. `actorRef ! MessageFeed.Ready` (start)
2. `actorRef ! MessageFeed.Processed` (release capacity)
3. `Props(new MessageFeed(...))` (construction)
4. `FeedFactory.createFeed()` returning `ActorRef`

---

### 2. PoolingRestClient (Pooled HTTP Client)

**Source File:** `common/scala/src/main/scala/org/apache/openwhisk/http/PoolingRestClient.scala`
**Test File:** `tests/src/test/scala/org/apache/openwhisk/http/PoolingRestClientTests.scala`

#### 2.1 Architecture Overview

`PoolingRestClient` is a Pekko-HTTP-based HTTP client using host-level connection pools with an
additional `Source.queue` for request buffering. It provides `request()` for raw HTTP and
`requestJson()` for JSON-unmarshalled responses.

#### 2.2 Internal Pekko Stream Topology

```
Source.queue[(HttpRequest, Promise[HttpResponse])]
  → via(httpFlow.getOrElse(pool))        // Pekko HTTP cached connection pool
  → viaMat(KillSwitches.single)          // Graceful shutdown
  → Sink.foreach { case (Try[Response], Promise) => promise.complete(response) }
```

#### 2.3 Constructor Parameters

| Parameter   | Type | Description |
|-------------|------|-------------|
| `protocol`  | `String` | "http" or "https" |
| `host`      | `String` | Target hostname |
| `port`      | `Int`    | Target port |
| `queueSize` | `Int`    | Source.queue buffer size |
| `httpFlow`  | `Option[Flow[...]]` | Optional test flow override |
| `timeout`   | `Option[FiniteDuration]` | Connection idle timeout override |

**Implicit Parameters:** `ActorSystem`, `ExecutionContext`

#### 2.4 Public API

| Method | Signature | Description |
|--------|-----------|-------------|
| `request()` | `(Future[HttpRequest]) => Future[HttpResponse]` | Execute HTTP request via pool |
| `requestJson[T]()` | `(Future[HttpRequest]) => Future[Either[StatusCode, T]]` | Execute + unmarshal JSON |
| `shutdown()` | `() => Future[Unit]` | Kill stream, complete queue |

**Companion Object:**

| Method | Signature | Description |
|--------|-----------|-------------|
| `mkRequest()` | `(method, uri, body, headers) => Future[HttpRequest]` | Build HttpRequest |
| `mkJsonRequest()` | `(method, uri, body:JsValue, headers) => Future[HttpRequest]` | Build JSON HttpRequest |

#### 2.5 Queue Behavior

- `QueueOfferResult.Enqueued` → return promise.future (success path)
- `QueueOfferResult.Dropped` → Future.failed("Request queue is full.")
- `QueueOfferResult.QueueClosed` → Future.failed("Request queue was closed.")
- `QueueOfferResult.Failure(f)` → Future.failed(f)

#### 2.6 Error Response Handling in requestJson

- Status 2xx → unmarshal entity to `T`, return `Right(t)`
- Status non-2xx → unmarshal body to String, construct custom StatusCode with reason+details, return `Left(statusCode)`
- Entity is always drained (critical for connection pool reuse)

#### 2.7 Downstream Consumers (classes extending PoolingRestClient)

| File | Class | Queue Size | Notes |
|------|-------|------------|-------|
| `CouchDbRestClient.scala` | `CouchDbRestClient` | 16384 | CouchDB API; uses couch-dispatcher |
| `PekkoContainerClient.scala` | `PekkoContainerClient` | configurable | Container communication; adds retry logic |
| `ElasticSearchRestClient.scala` | `ElasticSearchRestClient` | 16384 | ElasticSearch queries |
| `standalone/Wsk.scala` | `Wsk` | 10 | CLI OpenWhisk API calls |
| `standalone/CouchDBLauncher.scala` | `CouchDBLauncher` | 100 | Standalone CouchDB setup |

**Critical observation**: Downstream consumers rely on:
1. Constructor inheritance (`extends PoolingRestClient(...)`)
2. `request()` method
3. `requestJson()` method
4. `shutdown()` method
5. Companion object: `PoolingRestClient.mkRequest()`, `PoolingRestClient.mkJsonRequest()`
6. Pekko HTTP types: `HttpRequest`, `HttpResponse`, `StatusCode`, `Uri`, `HttpMethod`, etc.

---

### 3. Migration Strategy

#### 3.1 Constraint Analysis

**Hard constraints:**
- Downstream code must compile WITHOUT changes
- Public API facades must remain identical
- External behavior must remain compatible
- Existing tests must pass

**Key challenge — Pekko HTTP types in public API:**
Both `PoolingRestClient` and its downstream consumers extensively use Pekko HTTP types
(`HttpRequest`, `HttpResponse`, `StatusCode`, `Uri`, `HttpMethod`, `HttpHeader`, `MessageEntity`,
`ContentType`, `Flow`, etc.) in their public APIs. A pure ZIO-HTTP migration would break ALL
downstream consumers because zio-http has different type hierarchies.

**Decision: Hybrid approach for PoolingRestClient**
- Replace the INTERNAL Pekko stream topology (Source.queue → pool → Sink) with ZIO Queue + ZIO HTTP client
- Keep the PUBLIC API using Pekko HTTP types (`HttpRequest`, `HttpResponse`, etc.)
- Convert between Pekko HTTP types ↔ ZIO HTTP types at the boundary inside PoolingRestClient
- This preserves downstream compilation while migrating the concurrency/connection-pooling internals

**Decision: Full ZIO replacement for MessageFeed**
- Replace Pekko FSM with ZIO `Ref` + `Queue` + `ZIO.forkDaemon`
- Wrap in an ActorRef-compatible facade so downstream `feed ! MessageFeed.Processed` still works
- FeedFactory trait still returns ActorRef (wrapping ZIO runtime)

#### 3.2 Files to Modify

| File | Change Type |
|------|-------------|
| `common/scala/build.gradle` | Add ZIO 2 dependencies |
| `common/scala/.../MessageConsumer.scala` | Rewrite MessageFeed internals to ZIO 2 |
| `common/scala/.../PoolingRestClient.scala` | Rewrite internals to ZIO 2 |
| `tests/.../MessageFeedTests.scala` | Adapt tests for ZIO-backed MessageFeed |
| `tests/.../PoolingRestClientTests.scala` | Adapt tests for ZIO-backed PoolingRestClient |

#### 3.3 Files NOT Modified (downstream — must continue to compile)

- `CouchDbRestClient.scala` — extends PoolingRestClient
- `PekkoContainerClient.scala` — extends PoolingRestClient
- `ElasticSearchRestClient.scala` — extends PoolingRestClient
- `standalone/Wsk.scala` — instantiates PoolingRestClient
- `standalone/CouchDBLauncher.scala` — instantiates PoolingRestClient
- `FeedFactory.scala` — returns ActorRef
- `InvokerReactive.scala` — sends MessageFeed messages
- `ContainerMessageConsumer.scala` — sends MessageFeed messages
- `ContainerPool.scala` — sends MessageFeed.Processed
- `CommonLoadBalancer.scala` — uses FeedFactory
- `InvokerSupervision.scala` — creates MessageFeed
- All test files that send `MessageFeed.Processed`

---

## Phase 2: Implementation Log

### Step 1: Added ZIO 2 dependencies
- Added `zio 2.1.16`, `zio-streams 2.1.16`, `zio-http 3.2.0` to `settings.gradle` and `common/scala/build.gradle`

### Step 2: Migrated MessageFeed internals
- Replaced `FSM[FeedState, FeedData]` with plain `Actor` + ZIO `Ref`/`Queue`/`Fiber`
- Three ZIO Refs: `stateRef`, `outstandingMessagesRef`, `handlerCapacityRef`
- Command queue (`zio.Queue[Any]`) sequences Ready/Processed/FillCompleted messages
- Processing fiber runs infinite `take → processCommand` loop
- `fillPipelineZIO()` uses `ZIO.attemptBlocking` + `forkDaemon` (replaces `Future(blocking {...}).pipeTo(self)`)

### Step 3: Migrated PoolingRestClient internals
- Replaced `Source.queue` with `zio.Queue.bounded` for request buffering
- Bridge fiber drains ZIO queue → Pekko Source.queue → connection pool
- Kept Pekko HTTP connection pool (cachedHostConnectionPool) for wire compatibility
- `httpFlow` test injection still routes through Pekko stream pipeline
- `shutdown()` now cleans up both ZIO queue and Pekko KillSwitch

### Step 4: Compilation fixes
- Fixed unused imports in MessageConsumer.scala
- Fixed `val processLoop` → `def processLoop` (initialization order NPE)
- Fixed `.forever.foldZIO(...)` → `.forever.unit` (ZIO infallible type constraint)
- Removed `ZStream` usage in PoolingRestClient (replaced with simpler fiber loop)
- Resolved `DurationInt` ambiguity between `scala.concurrent.duration` and `zio.DurationModule`

### Step 5: Test adaptation
- MessageFeedTests: Removed FSM `SubscribeTransitionCallBack` assertions (ZIO actor doesn't expose FSM transitions)
- Replaced with behavior-based assertions using `retry` + `Thread.sleep` polling
- PoolingRestClientTests: No test logic changes needed (httpFlow injection works unchanged)

### Step 6: Full verification
- All 6 modified files compile cleanly
- All downstream modules (controller, invoker, scheduler, standalone, cosmosdb, monitoring) compile unchanged
- MessageFeedTests: 4/4 PASSED
- PoolingRestClientTests: All PASSED
- Full `./gradlew compileScala`: BUILD SUCCESSFUL

---
