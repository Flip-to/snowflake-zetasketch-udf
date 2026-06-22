# snowflake-zetasketch-udf

BigQuery-compatible HLL++ functions for **Snowflake**, implemented as Java
UDFs/UDTFs that wrap [google/zetasketch](https://github.com/google/zetasketch).
Lets Snowflake read and re-aggregate the same `HLL_COUNT.*` sketches that
BigQuery already produces.

Sibling of `starrocks-zetasketch-udf` — same ZetaSketch core, different host
UDF model.

## Stack

- **Language**: Java 17 (Snowflake supports Java 11 / 17)
- **Build**: Maven via Maven Wrapper (`./mvnw`)
- **Library**: `com.google.zetasketch:zetasketch:0.1.0` (only version on Maven
  Central; 0.2.0 from GitHub is Bazel-only)
- **Test**: JUnit 5
- **Target**: Snowflake Java UDF/UDTF runtime

## Common commands

```bash
./mvnw test                    # unit tests
./mvnw package                 # shaded jar (also runs tests)
./mvnw package -DskipTests     # shaded jar without tests
./mvnw versions:set -DnewVersion=X.Y.Z -DgenerateBackupPoms=false
```

### Windows + corporate TLS

`PKIX path building failed` behind an MITM proxy whose CA isn't in cacerts:

```powershell
$env:MAVEN_OPTS = "-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"
```

Or a local `.mvn/jvm.config` with that flag (`.gitignored`; `WINDOWS-ROOT` is
invalid on Linux CI and breaks the JVM there).

## Architecture

```
src/main/java/to/flip/udf/
├── HllppExtract.java         # scalar:  BINARY -> NUMBER (cardinality)
├── HllppInitString.java      # UDTF: VARCHAR -> TABLE(sketch BINARY)
├── HllppInitLong.java        # UDTF: NUMBER  -> TABLE(sketch BINARY)
├── HllppInitBytes.java       # UDTF: BINARY  -> TABLE(sketch BINARY)
├── HllppMerge.java           # UDTF: BINARY  -> TABLE(cardinality NUMBER)
└── HllppMergePartial.java    # UDTF: BINARY  -> TABLE(sketch BINARY)
```

No `SketchCodec` — sketches are native `BINARY` (`byte[]`), not base64.

## Two facts that shape this repo (vs StarRocks)

1. **Snowflake has no Java aggregate UDF.** Java handlers are only *scalar* or
   *tabular (UDTF)*. There is **no UDAF state machine** here — no
   `create`/`update`/`serialize`/`merge`/`finalize`/`serializeLength`, no
   `ByteBuffer` length-prefix contract. Aggregation is a **UDTF**: a per-row
   `process(...)` folds into instance state and `endPartition()` emits the
   single result row. (Snowflake's native UDAF is Python-only, but ZetaSketch
   is Java-only, so UDTF is the way.)

2. **Snowflake maps `BINARY ↔ byte[]` directly.** Sketches are exchanged as
   native `BINARY` — no base64. The `ARRAY_AGG(sketch)` + scalar pattern is
   deliberately **not** used: Snowflake `ARRAY` maps to Java `String[]`/JSON
   (no `byte[][]`), which would force hex/base64 round-trips. UDTFs keep the
   bytes native.

## UDTF contract (Snowflake)

- Public class, public **no-arg constructor** (runs once per partition → init
  the sketch as an instance field).
- `public Stream<OutputRow> process(...)` — per input row; `sketch.add(...)`;
  return `Stream.empty()`. Must no-op on `null` input.
- `public Stream<OutputRow> endPartition()` — after all rows; emit exactly one
  `OutputRow`. Empty partition: init/merge_partial emit an empty/NULL sketch,
  `merge` emits cardinality `0`.
- `OutputRow` is a plain class with **public fields** matching the
  `RETURNS TABLE(...)` columns.
- SQL: `... FROM t, TABLE(fn(col) OVER (PARTITION BY key))`. Handler =
  **class name only** (no `.method`). Scalar handler = `Class.method`.

## ZetaSketch 0.1.0 quirks (same as StarRocks)

- Protobuf is shaded to `com.google.zetasketch.shaded.com.google.protobuf`.
  `HllppInitBytes` imports that `ByteString`; vanilla protobuf import won't
  compile.
- `HyperLogLogPlusPlus.merge(HyperLogLogPlusPlus<T>)` needs a matching type
  param — use `merge(byte[])` instead (round-trips through proto, works on raw
  types).
- `HllppMerge` / `HllppMergePartial` hold a **raw** `HyperLogLogPlusPlus`; the
  underlying type is unknown until the first sketch. First row →
  `forProto(bytes)`; later rows → `merge(byte[])`.
- The build relocates `com.google.{protobuf,common,errorprone,j2objc}` under
  `to.flip.shaded.*` (shade plugin) to avoid classpath clashes in the UDF JVM.

## Cross-type sketches throw

Mixing underlying types in `process()` (e.g. a long-typed sketch into a merge
that already saw a string-typed sketch) throws inside ZetaSketch. The
`crossTypeMerge_throws` test asserts this. Mirrors BigQuery.

## Deploy

`PUT` the shaded jar to a Snowflake stage, then `CREATE FUNCTION ... LANGUAGE
JAVA RUNTIME_VERSION='17' IMPORTS=('@stage/jar') HANDLER='...'`. Full SQL in
`README.md`. Snowflake does **not** fetch jars from a URL (unlike StarRocks).

## When you edit this repo

- New UDF → drop a class in `src/main/java/to/flip/udf/`, add it to the table
  in this file + the README, write a JUnit test in `HllppRoundTripTest.java`
  (drive UDTFs directly: `new Handler()` → loop `process()` → `endPartition()`;
  use the `±2%` `assertWithinRelativeError` helper).
- New BQ HLL semantics → mirror BigQuery's `HLL_COUNT.*` docs exactly. Wrong
  semantics silently produce different cardinalities than BQ.
- Aggregation logic → it's a UDTF, not a UDAF. Do not reach for the StarRocks
  `ByteBuffer`/`serializeLength` contract — it does not exist here.
- Keep sketches as native `BINARY`/`byte[]`; do not reintroduce base64.
