# Distributed Copy (`dcp`) v1 Specification

## 1. Overview

`dcp` transfers objects between cloud object storage locations using a central coordinator and one or more pull-based agents.

A single `dcp coordinator ...` invocation defines one transfer run:

- the source location
- the destination location
- the ordered list of object keys to transfer
- the coordinator settings for this run

Agents connect to the coordinator over HTTP, claim work, renew leases for in-flight work, perform transfers, and submit results.

The design goal for v1 is a small, explicit system with predictable behavior:

- one job per object key
- pure FIFO scheduling
- pull-based workers
- lease-based retries
- append-only attempt history
- S3-compatible storage only, using the MinIO client library defaults

---

## 2. Goals

### In scope for v1

- Transfer objects from one S3-compatible location to another
- Use a central coordinator with a FIFO queue
- Allow many agents to work concurrently
- Recover from agent failure using lease expiration and retry
- Persist run configuration and attempt history to disk
- Expose per-attempt transfer metrics

### Out of scope for v1

- Directory discovery or recursive listing
- Comparing source and destination before deciding to copy
- Copying non-current object versions
- Glacier or archive restore workflows
- Resuming partial object transfers
- TLS termination inside `dcp`
- ACL, tag, or advanced metadata preservation guarantees
- Batch job claiming

---

## 3. Terminology

- **Run**: one coordinator process and its associated manifest/state.
- **Job**: the transfer of exactly one logical input key.
- **Attempt**: one leased execution of a job by one agent.
- **Lease**: the coordinator-granted deadline for one attempt.
- **Input key**: the key provided on the coordinator command line or via key list files.
- **Resolved source key**: `source.prefix + inputKey`.
- **Resolved destination key**: `destination.prefix + inputKey`.

---

## 4. CLI

## 4.1 Coordinator

```sh
dcp coordinator [options] <source> <destination> <key-or-list>...
```

When `--state-dir` points to an existing run directory containing `metadata.json`, the coordinator resumes from that persisted state. In that case, `<source>`, `<destination>`, and `<key-or-list>...` may be omitted, and if they are provided they are ignored in favor of `metadata.json`.

Example with inline JSON:

```sh
dcp coordinator \
  '{"type":"s3","endpoint":"https://s3.us-east-2.amazonaws.com","bucket":"source-bucket","region":"us-east-2","accessKeyId":"foo","secretAccessKey":"bar","prefix":"source/"}' \
  '{"type":"s3","endpoint":"https://s3.us-east-1.wasabisys.com","bucket":"dest-bucket","accessKeyId":"foo","secretAccessKey":"bar","prefix":"backup/"}' \
  key/path/1.ext key/path/2.ext
```

Example using file-backed arguments:

```sh
dcp coordinator @src.json @dst.json @list1.txt @list2.txt
```

Example using process substitution in bash:

```sh
dcp coordinator @<(jq . src.json) @<(jq . dst.json) @keys.txt
```

### Coordinator options

- `--listen <host:port>`
  - default: `127.0.0.1:8080`
- `--password <password>`
  - if omitted, the coordinator generates a random password on startup and prints it
- `--job-deadline <duration>`
  - default: `5m`
- `--max-attempts <n>`
  - default: `3`
  - maximum number of attempts for any job, including expired attempts
- `--metadata <mode>`
  - optional
  - default: `common`
  - controls object metadata copying behavior
  - supported values:
    - `none`: copy object bytes only and do not intentionally copy metadata
    - `common`: copy only `Content-Type`, `Content-Encoding`, `Cache-Control`, `Content-Disposition`, and `Content-Language`
    - `all`: copy as much object metadata as practical with the chosen client library and APIs
- `--state-dir <path>`
  - optional
  - if omitted, the coordinator creates a new run directory in the current working directory named like `dcp-run-YYYYMMDD-HHMMSS`
  - if the directory already exists and contains `metadata.json`, the coordinator resumes that run using the persisted run metadata in `metadata.json` instead of the source/destination/keys supplied on the CLI
- `--agent-user <username>`
  - optional
  - default: `dcp`
  - used as the fixed HTTP Basic Auth username for all agents

### Coordinator process lifecycle

A coordinator invocation represents one finite run.

The coordinator exits when every job has reached a terminal run outcome:

- succeeded
- permanently failed because max attempts were exhausted

Exit codes:

- `0`: every job succeeded
- non-zero: one or more jobs permanently failed, or coordinator startup/runtime error

---

## 4.2 Agent

```sh
dcp agent [options] <coordinator-url> <password>
```

Example:

```sh
dcp agent http://127.0.0.1:8080 this-is-the-password --concurrency 8
```

### Agent options

- `--concurrency <n>`
  - default: `1`
  - maximum number of jobs processed concurrently by this agent
- `--agent-id <id>`
  - optional override for agent identity
  - default: local hostname
- `--agent-user <username>`
  - optional
  - default: `dcp`
  - must match the coordinator run's configured HTTP Basic Auth username
- `--endpoint-rewrite <from=to>`
  - optional
  - repeatable
  - rewrites S3 endpoint hostnames inside claimed job payloads before the agent connects
  - only the hostname portion is rewritten; scheme, port, path, and all other fields are preserved
  - useful when an agent needs a different network path to the same service, for example rewriting `s3.us-east-1.amazonaws.com=s3.dualstack.us-east-1.amazonaws.com`

### Agent process lifecycle

The agent runs until interrupted, until it encounters a fatal client-side or coordinator `4xx` protocol error, or until it decides there is no more work.

For purposes of deciding that there is no more work in v1, the agent treats the following claim outcomes equivalently:

- `204 No Content`
- coordinator `5xx` responses
- failed connections to the coordinator

When any of those conditions is observed, the agent stops claiming new jobs and exits with code `0` only after all already-active local jobs finish processing.

On graceful shutdown, the agent:

1. stops claiming new jobs
2. allows active attempts to finish if possible
3. submits final results for completed attempts when possible
4. otherwise allows leases to expire naturally

---

## 4.3 `@`-prefixed arguments

Any argument that begins with `@` is treated as an indirection.

### Source and destination arguments

For `<source>` and `<destination>`:

- inline JSON is allowed directly
- `@path` means: read the entire file at `path` and parse it as JSON
- `@-` means: read all of standard input and parse it as JSON

`@-` may appear at most once in the full invocation.

### Key arguments

For `<key-or-list>`:

- a plain argument is treated as one literal input key
- `@path` means: read a UTF-8 text file and treat each non-empty line as one input key
- `@-` means: read UTF-8 text from standard input and treat each non-empty line as one input key
- `@@something` means the literal key `@something`

For key list files and stdin key lists:

- line endings are removed
- blank lines are ignored
- otherwise each line is preserved exactly
- there is no comment syntax in v1

---

## 5. Location specification

v1 supports only `type: "s3"`.

Example:

```json
{
  "type": "s3",
  "endpoint": "https://s3.us-east-2.amazonaws.com",
  "bucket": "source-bucket",
  "region": "us-east-2",
  "accessKeyId": "foo",
  "secretAccessKey": "bar",
  "sessionToken": "optional",
  "prefix": "path/prefix/"
}
```

### Fields

- `type`
  - required
  - must be `"s3"`
- `endpoint`
  - required
  - base endpoint URL
- `bucket`
  - required
- `region`
  - optional
- `accessKeyId`
  - required
- `secretAccessKey`
  - required
- `sessionToken`
  - optional
- `prefix`
  - optional
  - default: `""`

### Prefix semantics

`prefix` is treated as an opaque string.

The implementation does not automatically insert, remove, or normalize `/`.

Resolved keys are computed as:

- `resolvedSourceKey = source.prefix + inputKey`
- `resolvedDestinationKey = destination.prefix + inputKey`

If a slash separator is desired, it must be included in the prefix value.

---

## 6. Job model

## 6.1 Job granularity

Each input key produces exactly one logical job.

Example:

- source prefix: `source/`
- destination prefix: `archive/`
- input key: `images/cat.jpg`

Result:

- source object key: `source/images/cat.jpg`
- destination object key: `archive/images/cat.jpg`

## 6.2 Ordering

The coordinator queue is pure FIFO in the order keys are provided after expansion of all key list arguments.

If the same input key appears multiple times, each occurrence is treated as a separate job in v1.

## 6.3 Versions

Only the current version of each key is copied.

Version IDs are not supported in v1.

Source consistency across retries is undefined behavior in v1. Different attempts for the same logical job may observe different source object contents if the source changes between attempts.

## 6.4 Success criteria

An attempt is successful when:

1. the source object is read successfully
2. the destination upload completes successfully
3. the destination reports the expected final object size

Destination objects are overwritten unconditionally in v1.

v1 does not require content checksum verification beyond what the underlying client/server provide.

## 6.5 Metadata behavior

v1 guarantees copying object bytes.

Object metadata copying is controlled by the coordinator `--metadata` flag:

- `none`
  - copy object bytes only
  - do not intentionally copy metadata
- `common`
  - default
  - copy only:
    - `Content-Type`
    - `Content-Encoding`
    - `Cache-Control`
    - `Content-Disposition`
    - `Content-Language`
- `all`
  - copy as much object metadata as practical with the chosen client library and APIs
  - behavior is best-effort rather than a strict compatibility guarantee

Regardless of metadata mode, v1 does not guarantee preservation of:

- ACLs
- tags
- storage class
- encryption settings
- version history

---

## 7. Retry model

Each lease claim creates a new attempt.

A job may be attempted up to `maxAttempts` times.

### Retryable cases

A job is requeued if:

- its attempt expires
- its attempt fails with `retryable: true`

### Non-retryable cases

A job becomes permanently failed immediately if an attempt finishes with:

- `status: "failed"`
- `retryable: false`

### Max attempts

If the number of attempts for a job reaches `maxAttempts` without a success, the job becomes permanently failed.

---

## 8. Run state and persistence

Each coordinator run persists its state in a run directory.

If a new run is started without reusing a prior `--state-dir`, it is treated as a distinct new run even if the source, destination, and keys are identical.

### Required files

#### `metadata.json`

Written once when the run starts for a new run directory.

Contains at least:

- normalized source location
- normalized destination location
- coordinator settings relevant to the run, including `metadata` mode
- ordered list of input keys
- creation timestamp

Secrets are persisted in `metadata.json` in v1 so that a resumed run can be reconstructed without re-supplying credentials.

If the coordinator is started with `--state-dir` pointing at an existing run directory containing `metadata.json`, the coordinator must resume using `metadata.json` as the source of truth for persisted run configuration rather than the source/destination/key inputs supplied on the CLI.

#### `attempts.csv`

Append-only file.

A row is written only when an attempt reaches a terminal attempt outcome:

- `succeeded`
- `failed`
- `expired`

No row is written when an attempt is merely claimed or extended.

### Suggested CSV columns

```text
job_id,attempt_id,agent_id,input_key,source_key,destination_key,status,retryable,error_code,error_message,started_at,finished_at,lease_timeout_seconds,bytes_transferred,download_duration_ms,upload_duration_ms,total_duration_ms,avg_download_bps,avg_upload_bps,pct_time_downloading,pct_time_uploading
```

### Restart/resume behavior

If the coordinator is started against an existing run directory, it reconstructs queue state from:

- `metadata.json`
- `attempts.csv`

Reconstruction rules:

- if a job has at least one successful attempt, it is complete
- otherwise, if its attempt count is below `maxAttempts`, it is queued
- otherwise, it is permanently failed

Leased but unfinished attempts are not persisted directly. After restart, those in-flight attempts are treated as not running unless a terminal row for them already exists.

This means a restarted coordinator may reissue work for a job that an older agent process is still copying. Duplicate writes are allowed in v1 as long as idempotency is preserved at the destination outcome level; in practice, later successful writes may overwrite earlier ones because destination objects are overwritten unconditionally.

---

## 9. Coordinator/agent protocol

All coordinator endpoints use HTTP with JSON request/response bodies.

Authentication uses HTTP Basic Auth:

- username: fixed for the run, default `dcp`
- password: generated or provided at coordinator startup

TLS is expected to be provided externally when needed.

### Time format

All timestamps in the protocol use RFC 3339 UTC.

### IDs

- `job_id`: opaque stable identifier for a logical job within a run
- `attempt_id`: opaque unique identifier for one attempt

---

## 9.1 Claim one job

`POST /v1/jobs/claim`

### Request

```json
{
  "agentId": "worker-01"
}
```

### Success response with work

```json
{
  "job": {
    "jobId": "job_000001",
    "attemptId": "attempt_000001",
    "inputKey": "images/cat.jpg",
    "sourceKey": "source/images/cat.jpg",
    "destinationKey": "archive/images/cat.jpg",
    "metadataMode": "common",
    "source": {
      "type": "s3",
      "endpoint": "https://s3.us-east-2.amazonaws.com",
      "bucket": "source-bucket",
      "region": "us-east-2",
      "accessKeyId": "foo",
      "secretAccessKey": "bar",
      "sessionToken": "optional",
      "prefix": "source/"
    },
    "destination": {
      "type": "s3",
      "endpoint": "https://s3.us-east-1.wasabisys.com",
      "bucket": "dest-bucket",
      "accessKeyId": "foo",
      "secretAccessKey": "bar",
      "prefix": "archive/"
    },
    "leaseTimeoutSeconds": 300,
    "leaseExpiresAt": "2026-06-28T12:00:00Z"
  }
}
```

### No work response

- HTTP `204 No Content`

### Claim behavior

- claiming a job moves it from queued to leased
- only one active lease may exist for a job at a time
- one HTTP claim returns at most one job in v1
- the claimed job payload includes the run's effective `metadataMode` so the agent can apply the configured metadata-copying policy

---

## 9.2 Extend a lease

`POST /v1/jobs/extend`

### Request

```json
{
  "agentId": "worker-01",
  "jobId": "job_000001",
  "attemptId": "attempt_000001"
}
```

### Success response

```json
{
  "leaseTimeoutSeconds": 300,
  "leaseExpiresAt": "2026-06-28T12:04:30Z"
}
```

### Rejected response

- HTTP `409 Conflict`
- returned when the lease is no longer valid, including:
  - attempt expired
  - attempt superseded
  - job already completed

### Renewal behavior

- the agent should extend an attempt only when the remaining lease time is less than or equal to the lesser of 60 seconds or 20% of the total lease duration
- the coordinator resets the lease to a fresh full lease duration on successful extension
- if the extension request arrives after expiry, it must be rejected

---

## 9.3 Submit a result

`POST /v1/jobs/complete`

### Request

```json
{
  "agentId": "worker-01",
  "jobId": "job_000001",
  "attemptId": "attempt_000001",
  "result": {
    "status": "succeeded",
    "retryable": false,
    "errorCode": "",
    "errorMessage": "",
    "bytesTransferred": 10485760,
    "downloadDurationMs": 1200,
    "uploadDurationMs": 1400,
    "totalDurationMs": 1800,
    "avgDownloadBps": 8738133.33,
    "avgUploadBps": 7489828.57,
    "pctTimeDownloading": 66.67,
    "pctTimeUploading": 77.78
  }
}
```

### Response

- HTTP `200 OK` if accepted
- HTTP `409 Conflict` if the attempt is no longer valid

### Submission behavior

- only the active lease holder for `jobId` + `attemptId` may submit a result
- once accepted, the attempt becomes terminal and must be appended to `attempts.csv`
- stale or superseded attempts must not overwrite newer state

---

## 10. Attempt expiration

An attempt expires when its lease deadline passes before the coordinator accepts a successful extension or completion for that attempt.

Expiration is enforced by a coordinator timer mechanism rather than only by opportunistic checks on incoming requests.

Expiration effects:

1. the coordinator records the expired attempt in `attempts.csv`
2. if the job has remaining attempts, it is requeued at the back of the FIFO queue
3. otherwise the job becomes permanently failed

An expired attempt is terminal even if the agent later finishes work locally.

Late extensions and late completions for expired attempts must be rejected with `409 Conflict`.

---

## 11. Agent behavior

For each active slot up to `--concurrency`:

1. claim a job
2. if the coordinator returns `204 No Content`, a coordinator `5xx`, or a failed connection while claiming, stop claiming new jobs and allow the agent process to exit once all active slots are idle
3. begin transfer
4. renew the lease only when remaining time is less than or equal to the lesser of 60 seconds or 20% of the total lease duration
5. finish transfer
6. submit the result
7. repeat

### Agent identity

The agent sends an `agentId` on every request.

- default: local hostname
- override: `--agent-id`

This identity is used for metrics and attempt history only.

### Transfer implementation

v1 should use the MinIO client library defaults for S3-compatible behavior.

The implementation may use multipart upload as required by the client library or object size, but partial transfer resume is out of scope.

On failure during multipart upload, the agent should clean up the failed upload when practical.

When a claim request receives `204 No Content`, the agent should stop claiming new jobs and exit once all already-active local jobs finish.

The agent also treats coordinator `5xx` responses and failed connections during claim as equivalent to `204 No Content` for run-completion purposes in v1.

If coordinator `5xx` responses or failed connections occur during lease renewal or result submission, the agent should stop claiming new jobs, allow already-running local jobs to finish, and exit cleanly after local processing completes even if some results could not be reported back to the coordinator.

Coordinator `4xx` responses are treated as errors in v1 and should be surfaced to the operator, including the response body when available. The exception is `409 Conflict` for lease extension or result submission, which indicates that the attempt is no longer valid rather than a fatal agent error.

---

## 12. Metrics and result fields

Each terminal attempt reports:

- `bytesTransferred`
- `downloadDurationMs`
- `uploadDurationMs`
- `totalDurationMs`
- `avgDownloadBps`
- `avgUploadBps`
- `pctTimeDownloading`
- `pctTimeUploading`

Timing-related metrics are best-effort in v1, especially for streaming implementations where download and upload overlap.

### Definitions

- `bytesTransferred`
  - total object bytes successfully read from source and intended for destination
- `downloadDurationMs`
  - time spent reading from the source
- `uploadDurationMs`
  - time spent writing to the destination
- `totalDurationMs`
  - wall-clock duration of the attempt from transfer start to transfer end
- `avgDownloadBps`
  - `bytesTransferred / (downloadDurationMs / 1000)` when `downloadDurationMs > 0`
- `avgUploadBps`
  - `bytesTransferred / (uploadDurationMs / 1000)` when `uploadDurationMs > 0`
- `pctTimeDownloading`
  - `downloadDurationMs / totalDurationMs * 100`
- `pctTimeUploading`
  - `uploadDurationMs / totalDurationMs * 100`

Because download and upload may overlap in a streaming implementation, `pctTimeDownloading + pctTimeUploading` may exceed `100`.

That is valid in v1.

---

## 13. Failure reporting

Attempt results should use a small structured error vocabulary where practical.

Suggested error codes:

- `SOURCE_NOT_FOUND`
- `SOURCE_ACCESS_DENIED`
- `DESTINATION_ACCESS_DENIED`
- `NETWORK_ERROR`
- `TIMEOUT`
- `UPLOAD_ERROR`
- `DOWNLOAD_ERROR`
- `INVALID_CONFIGURATION`
- `UNEXPECTED_ERROR`

### Retry guidance

Suggested defaults:

- `SOURCE_NOT_FOUND`: non-retryable
- `SOURCE_ACCESS_DENIED`: non-retryable
- `DESTINATION_ACCESS_DENIED`: non-retryable
- `INVALID_CONFIGURATION`: non-retryable
- `NETWORK_ERROR`: retryable
- `TIMEOUT`: retryable
- `UPLOAD_ERROR`: retryable unless clearly permanent
- `DOWNLOAD_ERROR`: retryable unless clearly permanent
- `UNEXPECTED_ERROR`: retryable by default in v1

The agent decides `retryable` and includes it in the completion payload.

---

## 14. Security

The coordinator-agent link uses HTTP Basic Auth and carries storage credentials inside job payloads.

Run persistence in v1 also stores storage credentials inside `metadata.json` so that existing state directories can be resumed without re-supplying secrets.

Therefore:

- TLS is strongly recommended in any non-local deployment
- if TLS is not used, both coordinator credentials and storage credentials are exposed in transit
- if filesystem protections are weak, persisted storage credentials in `metadata.json` may also be exposed at rest
- TLS termination may be provided by a reverse proxy, tunnel, or other external component

The randomly generated coordinator password is intended for convenience, not high-assurance identity management.

---

## 15. v1 limitations summary

- only S3-compatible endpoints are supported
- only current object versions are copied
- no server-side recursive listing
- no checksum-based end-to-end verification requirement
- no batch claim endpoint
- no built-in TLS
- no partial transfer resume
- source consistency across retries is undefined behavior in v1
- no ACL/tag/version preservation guarantees

---

## 16. Recommended implementation order

1. Parse CLI and normalize source/destination specs
2. Expand key inputs and write `metadata.json`
3. Start coordinator HTTP server with Basic Auth
4. Implement FIFO queue, in-memory lease tracking, and expiration timers
5. Implement `claim`, `extend`, and `complete` endpoints
6. Append terminal attempts to `attempts.csv`
7. Implement agent polling, `204` exit behavior, backoff, and lease renewal
8. Implement S3-to-S3 transfer logic using MinIO, including `--metadata` modes
9. Add restart-from-state support using `metadata.json` + `attempts.csv`
10. Add summary output and final exit status
