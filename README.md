# Alternator

[![CI](https://github.com/hiyainc-oss/alternator/workflows/Continuous%20Integration/badge.svg)](https://github.com/hiyainc-oss/alternator/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Scala 2.12](https://img.shields.io/badge/scala-2.12-red.svg)](https://www.scala-lang.org/)
[![Scala 2.13](https://img.shields.io/badge/scala-2.13-red.svg)](https://www.scala-lang.org/)
[![Scala 3](https://img.shields.io/badge/scala-3-red.svg)](https://www.scala-lang.org/)

> High-performance, type-safe DynamoDB client for Scala

Alternator is an alternative DynamoDB client for Scala, influenced by [Scanamo](https://scanamo.org). It provides significantly better performance (3-10x for read operations) while maintaining near-complete Scanamo compatibility for AttributeValue mapping.

## Why Alternator?

- 🚀 **Performance**: 3-10x faster than Scanamo for read operations (see [benchmarks](#performance))
- 🔒 **Type-safe**: Compile-time guarantees with `TableSchema` and type-safe condition expressions
- 🎯 **Scanamo-compatible**: Almost perfectly compatible DynamoFormat implementation for easy migration
- ⚡ **Flexible**: Choose your effect system (Akka Streams, Apache Pekko Streams, or Cats Effect)
- 🔧 **Multi-SDK**: Support for both AWS SDK v1 and v2

## Quick Start

### Installation

Alternator is not yet published to Maven Central. To use it:

1. Clone the repository:
```bash
git clone https://github.com/hiyainc-oss/alternator.git
cd alternator
```

2. Publish locally:
```bash
sbt publishLocal
```

3. Add dependency to your project (choose one based on your stack):

```scala
// Cats Effect + AWS SDK v2 (Recommended for new projects)
libraryDependencies += "com.hiya" %% "alternator-cats-aws2" % "0.12.0"

// Cats Effect + AWS SDK v1
libraryDependencies += "com.hiya" %% "alternator-cats-aws1" % "0.12.0"

// Apache Pekko Streams + AWS SDK v2 (Recommended for streaming)
libraryDependencies += "com.hiya" %% "alternator-pekko-aws2" % "0.12.0"

// Apache Pekko Streams + AWS SDK v1
libraryDependencies += "com.hiya" %% "alternator-pekko-aws1" % "0.12.0"

// Akka Streams + AWS SDK v2 (legacy, prefer Pekko for new projects)
libraryDependencies += "com.hiya" %% "alternator-akka-aws2" % "0.12.0"

// Akka Streams + AWS SDK v1
libraryDependencies += "com.hiya" %% "alternator-akka-aws1" % "0.12.0"
```

> **Note**: Both Akka 2.6.21 and Apache Pekko 2.0 are supported. The Pekko modules require Java 17+ and Scala 2.13 or 3 (Pekko 2 has no Scala 2.12 build). Pekko is an open-source fork of Akka maintained by the Apache Software Foundation with the same API but without licensing concerns. New projects should prefer Pekko.

> **Note:** Current version is 0.12.0. Check [releases](https://github.com/hiyainc-oss/alternator/releases) for the latest version

### Local Development with Colima

Integration tests require Docker. If you use **Colima** instead of Docker Desktop for local development, configure Testcontainers:

```bash
# Link Colima's Docker socket to the standard location
sudo ln -sf ~/.colima/default/docker.sock /var/run/docker.sock

# Configure Testcontainers to use the linked socket
echo 'docker.host=unix:///var/run/docker.sock' >> ~/.testcontainers.properties
```

### Basic Usage (Cats Effect)

```scala
import cats.effect.{IO, IOApp}
import com.hiya.alternator._
import com.hiya.alternator.generic.semiauto
import com.hiya.alternator.schema.{RootDynamoFormat, TableSchema}
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient

// 1. Define your data model
case class User(userId: String, name: String, email: String)

object User {
  // Derive DynamoFormat for serialization
  implicit val format: RootDynamoFormat[User] = semiauto.derive

  // Define table schema with partition key
  implicit val schema: TableSchema.Aux[User, String] =
    TableSchema.schemaWithPK[User, String]("userId", _.userId)
}

object Example extends IOApp.Simple {
  def run: IO[Unit] = {
    // 2. Create DynamoDB client
    val client = DynamoDbAsyncClient.builder().build()

    // 3. Define table
    val userTable = Table.tableWithPK[User]("users").withClient(client)

    // 4. Perform operations
    for {
      // Put an item
      _ <- DB.put(userTable, User("123", "Alice", "alice@example.com"))

      // Get an item
      user <- DB.get(userTable, "123")
      _ <- IO.println(s"Found user: $user")

      // Delete an item
      _ <- DB.delete(userTable, "123")
    } yield ()
  }
}
```

### Basic Usage (Pekko Streams)

```scala
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.Sink
import com.hiya.alternator._
import com.hiya.alternator.generic.semiauto
import com.hiya.alternator.schema.{RootDynamoFormat, TableSchema}
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient

import scala.concurrent.{ExecutionContext, Future}

object PekkoExample extends App {
  implicit val system: ActorSystem = ActorSystem("alternator-example")
  implicit val ec: ExecutionContext = system.dispatcher

  val client = DynamoDbAsyncClient.builder().build()
  val userTable = Table.tableWithPK[User]("users").withClient(client)

  val result: Future[Unit] = for {
    // Put an item
    _ <- DB.put(userTable, User("456", "Bob", "bob@example.com")).runWith(Sink.ignore)

    // Get an item
    user <- DB.get(userTable, "456").runWith(Sink.head)
    _ = println(s"Found user: $user")
  } yield ()

  result.onComplete(_ => system.terminate())
}
```

## Choosing a Module

| Your Stack | AWS SDK | Module to Use |
|------------|---------|---------------|
| Cats Effect | v2 (Recommended) | `alternator-cats-aws2` |
| Cats Effect | v1 | `alternator-cats-aws1` |
| Apache Pekko Streams | v2 (Recommended) | `alternator-pekko-aws2` |
| Apache Pekko Streams | v1 | `alternator-pekko-aws1` |
| Akka Streams (legacy) | v2 | `alternator-akka-aws2` |
| Akka Streams (legacy) | v1 | `alternator-akka-aws1` |

> **Note:** AWS SDK v2 is recommended for new projects (better performance, HTTP/2 support, more active development)

> **Apache Pekko vs Akka:** Apache Pekko is an open-source fork of Akka 2.6 maintained by the Apache Software Foundation with the same API. New projects should prefer Pekko to avoid Akka's BSL licensing concerns. Both are supported for compatibility.

## Core Features

- **Type-safe schemas**: Define table structure with compile-time guarantees using `TableSchema`
- **Automatic serialization**: Derive `DynamoFormat` for case classes with Shapeless-based generic derivation
- **Conditional operations**: Condition expressions for put and delete operations, built with either the untyped `attr(...)` escape hatch (e.g. `attr[Int]("age") > 18`) or the compile-time-checked `field[V](_.selector)` DSL (e.g. `field[User](_.age) > 18`), which only accepts conditions valid for `User`
- **Partial updates**: `UpdateItem` via a composable `UpdateExpression` DSL (`set`, `merge`, `increment`, `append`, `remove`, set add/delete), see [Updating Items](#updating-items)
- **Batch operations**: Efficient batch reads and writes with automatic batching
- **Secondary indexes**: Query and scan operations with Global and Local Secondary Index support
- **Streaming**: Memory-efficient streaming with fs2 (Cats Effect) or Akka Streams
- **Range key support**: Full support for composite keys (partition key + range key)

## Updating Items

`DB.update` / `DB.updateAndReturn` send an `UpdateItem` built from an `UpdateExpression[V]`. Actions combine with `|+|`
(cats) into one request, and an optional condition can be passed alongside:

```scala
import cats.syntax.all._
import com.hiya.alternator.syntax._

case class Counter(id: String, hits: Int, tags: Set[String], note: Option[String])

DB.update(
  table,
  "c1",
  increment(field[Counter](_.hits), 1) |+|
    addToSet(field[Counter](_.tags), Set("hot")) |+|
    remove(field[Counter](_.note)),
  field[Counter](_.hits) < 1000 // optional condition; returns F[Boolean]
)
```

| Action | DynamoDB clause |
|--------|-----------------|
| `set(path, value)` | `SET #p = :v` |
| `merge(item)` | one `SET` per attribute of `item` (see below) |
| `append` / `prepend(path, values)` | `SET #p = list_append(...)` |
| `increment(path, delta)` | `ADD #p :delta` |
| `addToSet` / `removeFromSet(path, values)` | `ADD` / `DELETE` |
| `remove(path)` | `REMOVE #p` |

`field[V](_.a.b)` also works for nested fields. Don't touch the same attribute with two actions in one update: DynamoDB
rejects overlapping paths.

### Merging a whole item with `merge`

`merge(item)` writes every attribute `item` serializes to, **except** the table's key attributes, so it merges
`item` into the stored row instead of replacing it the way `put` does:

```scala
DB.update(table, "u1", merge(User("u1", "Alice", "alice@example.com")))
```

- Attributes the item's format omits are **left untouched, never removed**: `None` and empty sets (DynamoDB can't store
  empty sets; omitting `None` is Alternator's convention). Attributes the case class doesn't know about survive too.
  Use `remove` to clear something deliberately.
- Attributes that serialize to `NULL` are skipped, so a `NULL` never lands on an index key.
- `Option[Set[_]]` is a confusing edge case that is deliberately left alone: `Some(Set())` serializes to `NULL`, so it
  is skipped just like `None`. It does not clear the stored set; use `remove` for that.
- Empty lists, maps and strings are written. DynamoDB rejects an empty string on an index key.
- If nothing is left to write, the request carries no `UpdateExpression`, so a missing item is created holding only its
  key (like a `put` of a key-only item).
- Non-`Option` fields are always written, so don't combine `merge` with `increment`, `append`, ... on those fields.

## Performance

Alternator provides significant performance improvements over Scanamo, particularly for read operations:

| ops/s | Alternator | Scanamo 1.0.0-M12-1 | Scanamo 1.0.0-M15 | Speedup (vs M15) |
|-------|------------|---------------------|-------------------|------------------|
| read_1 | 1,918,044 | 454,412 | 515,801 | **3.7x** |
| read_10 | 204,541 | 50,401 | 42,982 | **4.8x** |
| read_100 | 20,652 | 4,505 | 3,660 | **5.6x** |
| read_1000 | 1,656 | 154 | 136 | **12.2x** |
| read_10000 | 171 | 2 | 2 | **91x** |
| write_1 | 938,950 | 665,111 | 746,414 | 1.3x |
| write_10 | 81,272 | 103,486 | 83,890 | ~1x |
| write_100 | 7,999 | 12,229 | 8,889 | ~1x |
| write_1000 | 771 | 1,191 | 865 | ~1x |
| write_10000 | 73 | 114 | 84 | ~1x |

> **Benchmark environment**: JMH benchmarks measuring operations per second. Higher is better.

## AttributeValue Mapping

Alternator provides an almost perfectly Scanamo-compatible implementation of AttributeValue mapping.

### Compatibility with Scanamo

**Differences from Scanamo:**
- Case objects are only supported within sealed traits (not standalone)
- Binary sets are fully supported: Scanamo doesn't support [withBS](https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/dynamodbv2/model/AttributeValue.html#withBS-java.nio.ByteBuffer...-), but we map `Set[SdkBytes]`, `Set[ByteBuffer]`, and `Set[Array[Byte]]` to DynamoDB binary sets

**Compatible features:**
- Case class serialization/deserialization
- Nested structures
- Collections (List, Set, Map)
- Optional fields
- Sealed trait hierarchies
- All standard Scala primitives

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## Scala Version Support

- Scala 2.12.19 (all modules except `alternator-pekko-*`)
- Scala 2.13.18
- Scala 3.3.8

The `alternator-pekko-*` modules use Apache Pekko 2.0, which requires Java 17+.

## Acknowledgments

- Influenced by [Scanamo](https://github.com/scanamo/scanamo)

---

Copyright 2019-2025 Hiya, Inc.
