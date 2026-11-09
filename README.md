# Netflix-Style Streaming Platform

### A production-inspired, event-driven video streaming backend built with Spring Boot, Kafka, AWS S3 and FFmpeg

[![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.1.2-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-7.4.0-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![MySQL](https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![AWS S3](https://img.shields.io/badge/AWS-S3-FF9900?logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![FFmpeg](https://img.shields.io/badge/FFmpeg-HLS%20Encoding-007808?logo=ffmpeg&logoColor=white)](https://ffmpeg.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Maven](https://img.shields.io/badge/Maven-3-C71A36?logo=apachemaven&logoColor=white)](https://maven.apache.org/)

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [End-to-End Video Pipeline](#end-to-end-video-pipeline)
- [Services & API Reference](#services--api-reference)
- [Data Model](#data-model)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Configuration Reference](#configuration-reference)
- [Engineering Highlights](#engineering-highlights)
- [Demo Player](#demo-player)
- [Roadmap](#roadmap)
- [Author](#author)

---

## Overview

This project is a **Netflix-style video streaming backend** split into four independently deployable Spring Boot services. It covers the complete media lifecycle: catalog management, raw video upload, asynchronous multi-quality HLS transcoding, secure signed playback, and caching.

The design mirrors how real streaming platforms separate concerns across services:

- **Catalog** data lives in **MySQL**.
- **Raw and encoded media** lives in **AWS S3**.
- **Services communicate asynchronously** over **Apache Kafka** topics.
- **Playback URLs** are short-lived **S3 presigned URLs**, never public object links.
- **Hot lookup data** is cached in **Redis**.

The repository is intentionally **event-driven and stateless at the HTTP layer**, which makes each service independently scalable and resilient to downstream failures.

---

## Architecture

```mermaid
flowchart LR
    Client(["Client / HLS Player"])

    subgraph Content["content-service :8081"]
        CAPI["REST API"]
        CDB[("MySQL<br/>content_db")]
    end

    subgraph Video["video-service :8082"]
        VAPI["REST API"]
    end

    subgraph Encoding["encoding-service :8083"]
        EW["FFmpeg Worker"]
    end

    subgraph Streaming["streaming-service :8084"]
        SAPI["REST API"]
        RDS[("Redis Cache")]
    end

    S3[("AWS S3<br/>raw/ + encoded/")]
    K[["Apache Kafka"]]

    Client -->|"Catalog CRUD"| CAPI
    Client -->|"Upload MP4"| VAPI
    CAPI <--> CDB

    VAPI -->|"PutObject raw/"| S3
    VAPI -->|"publish video.uploaded"| K

    K -->|"video.uploaded"| EW
    EW -->|"GetObject / PutObject encoded/"| S3
    EW -->|"publish video.encoded"| K

    K -->|"video.encoded"| CAPI
    K -->|"video.encoded"| SAPI

    SAPI <--> RDS
    Client -->|"Get stream URL"| SAPI
    SAPI -->|"Presign playlist + segments"| S3
```

### Service Responsibilities

| Service | Port | Role | Primary Backing Store |
| :--- | :---: | :--- | :--- |
| **content-service** | `8081` | Movie catalog CRUD, genre/search queries, video status lifecycle | MySQL |
| **video-service** | `8082` | Accepts multipart uploads, stores raw video, emits `video.uploaded` | AWS S3 + Kafka |
| **encoding-service** | `8083` | Consumes upload events, transcodes to adaptive HLS, emits `video.encoded` | FFmpeg + AWS S3 + Kafka |
| **streaming-service** | `8084` | Resolves playback requests, signs S3 objects, caches hot data | Redis + AWS S3 |

---

## Tech Stack

### Core Platform

| Category | Technology | Usage |
| :--- | :--- | :--- |
| **Language** | Java 21 | Records-friendly modern Java, virtual-thread-ready runtime |
| **Framework** | Spring Boot 4.1.2 | Auto-configuration, embedded server, production defaults |
| **Web** | Spring MVC (`spring-boot-starter-webmvc`) | REST controllers, multipart upload, CORS |
| **Validation** | Jakarta Bean Validation | Request contract enforcement (`@NotBlank`, `@Min`, `@DecimalMin`, `@DecimalMax`) |
| **Persistence** | Spring Data JPA + Hibernate | Repository abstraction, JPQL update queries, optimistic-safe updates |
| **Database** | MySQL 8.0 | Durable catalog storage |
| **Messaging** | Apache Kafka (Confluent 7.4.0) | Decoupled async event flow between services |
| **Cache** | Redis + Spring Data Redis | Presigned URL caching and playlist key lookup |
| **Object Storage** | AWS S3 (AWS SDK for Java v2, `2.21.0`) | Raw uploads, HLS renditions, presigned playback |
| **Media Processing** | FFmpeg (`libx264`, AAC, HLS) | Multi-bitrate adaptive transcoding |
| **Observability** | Spring Boot Actuator | `/actuator/health`, `/actuator/info` per service |
| **Build** | Maven 3 + Maven Wrapper | Reproducible per-service builds |
| **Containerization** | Docker Compose | Local MySQL, Redis, Zookeeper, Kafka |
| **Developer Tooling** | Lombok, Spring Boot DevTools | Reduced boilerplate, hot reload |
| **Demo Frontend** | HTML5 + HLS.js | Browser-based playback verification |

### Architectural Patterns Applied

- **Database-per-service** — the catalog service owns its schema; media services own no relational state.
- **Event-driven choreography** — no synchronous service-to-service HTTP calls in the media pipeline.
- **Backend-for-storage** — media never passes through application memory during playback; it is streamed/signed.
- **Layered architecture** — `controller → service → repository` with DTO boundaries and centralized exception handling.
- **Cache-aside** — Redis is read first, populated on a miss, and TTL-bounded.
- **Idempotent consumers** — event handlers tolerate replayed and malformed messages.

---

## End-to-End Video Pipeline

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant C as content-service
    participant V as video-service
    participant S3 as AWS S3
    participant K as Kafka
    participant E as encoding-service
    participant ST as streaming-service
    participant R as Redis

    User->>C: POST /api/v1/movies
    C-->>User: 201 Created (PENDING)

    User->>V: POST /api/v1/videos/upload/{movieId}
    V->>S3: PutObject raw/{movieId}/{uuid}_{file}
    V->>K: publish video.uploaded
    V-->>User: 200 OK

    K-->>E: video.uploaded
    E->>S3: GetObject raw video
    E->>E: FFmpeg → 1080p / 720p / 480p / 360p HLS
    E->>S3: PutObject encoded/{movieId}/...
    E->>K: publish video.encoded

    K-->>C: video.encoded
    C->>C: Persist hlsUrl → status READY

    K-->>ST: video.encoded
    ST->>R: Cache master playlist key

    User->>ST: GET /api/v1/stream/{movieId}
    ST->>R: Read cached playlist key
    ST->>S3: Generate presigned master.m3u8 URL
    ST-->>User: Signed streamingUrl (60 min TTL)

    User->>ST: GET /api/v1/stream/{movieId}/playlist?path=...
    ST->>S3: GetObject m3u8
    ST-->>User: m3u8 with presigned segment URLs
```

### Pipeline Steps

1. **Catalog entry** — a movie is created with `VideoStatus.PENDING`.
2. **Upload** — `video-service` writes the raw file to `raw/{movieId}/{uuid}_{filename}` and publishes `video.uploaded`.
3. **Transcode** — `encoding-service` downloads the raw object, runs FFmpeg for four renditions, generates per-quality playlists and a master playlist, uploads everything under `encoded/{movieId}/`, and publishes `video.encoded`.
4. **Catalog update** — `content-service` consumes `video.encoded`, persists the HLS URL, and moves the movie to `READY`.
5. **Streaming readiness** — `streaming-service` consumes the same event and caches the master playlist key in Redis.
6. **Playback** — the client requests a signed URL; `streaming-service` rewrites playlist entries into short-lived presigned segment URLs.

### S3 Key Layout

```
raw/{movieId}/{uuid}_{originalFileName}

encoded/{movieId}/master.m3u8
encoded/{movieId}/1080p/playlist.m3u8
encoded/{movieId}/1080p/segment_000.ts
encoded/{movieId}/720p/playlist.m3u8
encoded/{movieId}/480p/playlist.m3u8
encoded/{movieId}/360p/playlist.m3u8
```

---

## Services & API Reference

### 1. content-service — `http://localhost:8081`

Owns the movie catalog and the video processing state machine.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/movies` | Create a movie (starts as `PENDING`) |
| `GET` | `/api/v1/movies` | List all movies |
| `GET` | `/api/v1/movies/{movieId}` | Get a movie by ID |
| `GET` | `/api/v1/movies/genre/{genre}` | Filter by genre enum |
| `GET` | `/api/v1/movies/search?title=` | Case-insensitive title search |
| `PUT` | `/api/v1/movies/{movieId}/video` | Attach an existing `videoKey` and/or `hlsUrl` |

**Kafka consumers (group: `content-service-group`):** `video.uploaded`, `video.encoded`

### 2. video-service — `http://localhost:8082`

Receives raw media and hands it off to the pipeline.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/videos/upload/{movieId}` | Multipart upload (max `2GB`) |

**Kafka producer:** `video.uploaded`
**Kafka topics declared:** `video.uploaded`, `video.encoded` (3 partitions, 1 replica)

### 3. encoding-service — `http://localhost:8083`

Headless, Kafka-driven transcoding worker. No public REST API — Actuator only.

**Kafka consumer (group: `encoding-service-group`):** `video.uploaded`
**Kafka producer:** `video.encoded`

Encoding ladder:

| Quality | Resolution | Video Bitrate | Audio |
| :--- | :--- | :--- | :--- |
| 1080p | 1920 × 1080 | 5000 kbps | AAC 128 kbps |
| 720p | 1280 × 720 | 2800 kbps | AAC 128 kbps |
| 480p | 854 × 480 | 1400 kbps | AAC 128 kbps |
| 360p | 640 × 360 | 800 kbps | AAC 128 kbps |

HLS settings: `libx264`, 10-second segments, `hls_list_size 0`, aspect-ratio-preserving scale with padding.

### 4. streaming-service — `http://localhost:8084`

Issues short-lived playback URLs and serves signed playlists.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/v1/stream/{movieId}` | Get a presigned master playlist URL |
| `GET` | `/api/v1/stream/{movieId}/playlist?path=` | Serve an m3u8 with signed segment URLs |

**Kafka consumer (group: `streaming-service-group`):** `video.encoded`
**Cache keys:** `streaming:playlist:{movieId}`, `streaming:url:{movieId}`

### API Examples

**Create a movie**

```bash
curl -X POST http://localhost:8081/api/v1/movies \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Inception",
    "description": "A thief who steals corporate secrets through dream-sharing technology.",
    "genre": "SCI_FI",
    "director": "Christopher Nolan",
    "cast": "Leonardo DiCaprio, Joseph Gordon-Levitt",
    "releaseYear": 2010,
    "rating": 8.8,
    "durationMinutes": 148,
    "thumbnailUrl": "https://example.com/inception.jpg"
  }'
```

```json
{
  "id": "6f1c2a8e-9b3d-4e7a-8c1f-2d5e9a0b7c34",
  "title": "Inception",
  "description": "A thief who steals corporate secrets through dream-sharing technology.",
  "genre": "SCI_FI",
  "director": "Christopher Nolan",
  "cast": "Leonardo DiCaprio, Joseph Gordon-Levitt",
  "releaseYear": 2010,
  "rating": 8.8,
  "thumbnailUrl": "https://example.com/inception.jpg",
  "durationMinutes": 148,
  "videoKey": null,
  "videoStatus": "PENDING",
  "hlsUrl": null,
  "createdAt": "2026-01-01T12:00:00"
}
```

**Upload a video**

```bash
curl -X POST http://localhost:8082/api/v1/videos/upload/6f1c2a8e-9b3d-4e7a-8c1f-2d5e9a0b7c34 \
  -F "file=@/path/to/inception.mp4"
```

**Request a stream**

```bash
curl http://localhost:8084/api/v1/stream/6f1c2a8e-9b3d-4e7a-8c1f-2d5e9a0b7c34
```

```json
{
  "movieId": "6f1c2a8e-9b3d-4e7a-8c1f-2d5e9a0b7c34",
  "streamingUrl": "https://<bucket>.s3.eu-north-1.amazonaws.com/encoded/<movieId>/master.m3u8?X-Amz-Signature=...",
  "quality": "1080p, 720p, 480p, 360p",
  "expiresInMinutes": 60
}
```

**Error format** — RFC 7807 `ProblemDetail`:

```json
{
  "type": "about:blank",
  "title": "Movie not found",
  "status": 404,
  "detail": "Movie not found: 6f1c2a8e-9b3d-4e7a-8c1f-2d5e9a0b7c34"
}
```

---

## Data Model

### `Movie` Entity

| Field | Type | Notes |
| :--- | :--- | :--- |
| `id` | `String` (UUID) | `@GeneratedValue(strategy = UUID)` |
| `title` | `String` | Required |
| `description` | `String` | Up to 1000 chars |
| `genre` | `Genre` enum | `ACTION`, `COMEDY`, `DRAMA`, `HORROR`, `THRILLER`, `ROMANCE`, `DOCUMENTARY`, `ANIMATION`, `SCI_FI` |
| `director` | `String` | |
| `cast` | `String` | |
| `releaseYear` | `int` | Validated `>= 1888` |
| `rating` | `double` | Validated `0.0 – 10.0` |
| `thumbnailUrl` | `String` | |
| `durationMinutes` | `int` | Validated `>= 0` |
| `videoKey` | `String` | S3 key of the raw upload |
| `hlsUrl` | `String` | Master playlist URL |
| `videoStatus` | `VideoStatus` enum | Processing lifecycle |
| `createdAt` / `updatedAt` | `LocalDateTime` | Hibernate timestamp annotations |

### `VideoStatus` Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: Movie created
    PENDING --> UPLOADED: video.uploaded consumed
    UPLOADED --> ENCODING: FFmpeg job starts
    ENCODING --> ENCODED: All renditions uploaded
    ENCODED --> READY: video.encoded consumed
    ENCODING --> FAILED: Encoding error
    READY --> [*]
    FAILED --> [*]
```

---

## Project Structure

Each service is an **independent Maven project** with an identical layered package layout, so the repository is easy to navigate and each service can be built and deployed on its own.

```
Spring-Boot-Netflix-Steam/
├── .env.example                     # Environment variable template (no secrets)
├── .gitignore                       # Root ignore rules
├── docker-compose.yaml              # MySQL, Redis, Zookeeper, Kafka
├── netflix-player.html              # HLS.js browser demo
│
├── content-service/                 # :8081 — catalog + status lifecycle
│   ├── mvnw / mvnw.cmd
│   ├── pom.xml
│   └── src/main/
│       ├── java/org/bakheet/content/
│       │   ├── ContentServiceApplication.java
│       │   ├── controller/ContentController.java
│       │   ├── service/
│       │   │   ├── ContentService.java
│       │   │   └── VideoUploadedEncodedEventConsumer.java
│       │   ├── repository/MovieRepository.java
│       │   ├── model/{Movie, Genre, VideoStatus}.java
│       │   ├── dto/{MovieRequest, MovieResponse, VideoAssetRequest}.java
│       │   └── exception/{GlobalExceptionHandler, MovieNotFoundException}.java
│       └── resources/application.yaml
│
├── video-service/                   # :8082 — raw upload + event producer
│   ├── mvnw / mvnw.cmd
│   ├── pom.xml
│   └── src/main/
│       ├── java/org/bakheet/video/
│       │   ├── VideoServiceApplication.java
│       │   ├── config/{S3Config, KafkaConfig}.java
│       │   ├── controller/VideoController.java
│       │   ├── event/VideoUploadedEvent.java
│       │   └── service/VideoService.java
│       └── resources/application.yaml
│
├── encoding-service/                # :8083 — FFmpeg HLS worker
│   ├── mvnw / mvnw.cmd
│   ├── pom.xml
│   └── src/main/
│       ├── java/org/bakheet/encoding/
│       │   ├── EncodingServiceApplication.java
│       │   ├── config/S3Config.java
│       │   ├── event/{VideoUploadedEvent, VideoEncodedEvent}.java
│       │   └── service/
│       │       ├── EncodingService.java
│       │       └── VideoEventConsumer.java
│       └── resources/application.yaml
│
└── streaming-service/               # :8084 — signed playback + cache
    ├── mvnw / mvnw.cmd
    ├── pom.xml
    └── src/main/
        ├── java/org/bakheet/streaming/
        │   ├── StreamingServiceApplication.java
        │   ├── config/{AppConfig, CorsConfig}.java
        │   ├── controller/StreamingController.java
        │   ├── dto/StreamingResponse.java
        │   ├── event/VideoEncodedEvent.java
        │   └── service/
        │       ├── StreamingService.java
        │       └── VideoEncodedEventConsumer.java
        └── resources/application.yaml
```

---

## Getting Started

### Prerequisites

| Requirement | Version / Notes |
| :--- | :--- |
| **JDK** | 21+ |
| **Maven** | 3.9+ (or use the included `mvnw`) |
| **Docker Desktop** | For MySQL, Redis, Zookeeper, Kafka |
| **FFmpeg** | Installed locally; path configured in `encoding-service` |
| **AWS Account** | An S3 bucket in your target region |
| **AWS Credentials** | Programmatic access with S3 read/write permissions |

### 1. Start Infrastructure

```bash
docker compose up -d
```

This starts:

| Container | Port | Purpose |
| :--- | :---: | :--- |
| `mysql-netflix` | `3306` | `content_db` (`root` / `root`) |
| `redis-netflix` | `6379` | Streaming URL cache |
| `zookeeper` | `2181` | Kafka coordination |
| `kafka` | `9092` | Event broker |

Verify:

```bash
docker compose ps
```

### 2. Configure AWS & FFmpeg

Provide credentials and local paths through environment variables. A ready-to-use template is included at [`.env.example`](.env.example) — copy it to `.env`, fill in your values, and export them (or set them in your IDE run configuration). The `application.yaml` files contain no secrets.

PowerShell:

```powershell
$env:AWS_ACCESS_KEY      = "<your-access-key>"
$env:AWS_SECRET_KEY      = "<your-secret-key>"
$env:AWS_REGION          = "eu-north-1"
$env:AWS_S3_BUCKET_NAME  = "<your-bucket-name>"
$env:FFMPEG_PATH         = "C:/ffmpeg/bin/ffmpeg.exe"
$env:ENCODING_TEMP_DIR   = "C:/temp/encoding"
```

Bash:

```bash
export AWS_ACCESS_KEY="<your-access-key>"
export AWS_SECRET_KEY="<your-secret-key>"
export AWS_REGION="eu-north-1"
export AWS_S3_BUCKET_NAME="<your-bucket-name>"
export FFMPEG_PATH="/usr/local/bin/ffmpeg"
export ENCODING_TEMP_DIR="/tmp/encoding"
```

> **Never commit real AWS credentials.** Use environment variables, a local untracked profile, or a secrets manager.

### 3. Build the Services

Each service is built independently:

```bash
./mvnw -f content-service/pom.xml    clean package
./mvnw -f video-service/pom.xml      clean package
./mvnw -f encoding-service/pom.xml   clean package
./mvnw -f streaming-service/pom.xml  clean package
```

### 4. Run the Services

Start each service in its own terminal (any order — Kafka consumers attach when ready):

```bash
./mvnw -f content-service/pom.xml    spring-boot:run   # :8081
./mvnw -f video-service/pom.xml      spring-boot:run   # :8082
./mvnw -f encoding-service/pom.xml   spring-boot:run   # :8083
./mvnw -f streaming-service/pom.xml  spring-boot:run   # :8084
```

Or run the packaged JARs:

```bash
java -jar content-service/target/content-service-1.0.1.jar
java -jar video-service/target/video-service-0.0.1-SNAPSHOT.jar
java -jar encoding-service/target/encoding-service-0.0.1-SNAPSHOT.jar
java -jar streaming-service/target/streaming-service-0.0.1-SNAPSHOT.jar
```

### 5. Health Checks

```bash
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
curl http://localhost:8083/actuator/health
curl http://localhost:8084/actuator/health
```

### 6. Run the Full Flow

1. Create a movie with `POST /api/v1/movies`.
2. Upload a file with `POST /api/v1/videos/upload/{movieId}`.
3. Watch Kafka in the encoding service logs for the transcoding progress.
4. Poll `GET /api/v1/movies/{movieId}` until `videoStatus` becomes `READY`.
5. Open `netflix-player.html`, paste the movie ID, and play.
6. Or call `GET /api/v1/stream/{movieId}` directly.

---

## Configuration Reference

| Property | Environment Variable | Service | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `server.port` | — | all | `8081–8084` | HTTP port per service |
| `spring.datasource.url` | `MYSQL_URL` | content | `jdbc:mysql://localhost:3306/content_db...` | MySQL connection |
| `spring.datasource.username` | `MYSQL_USERNAME` | content | `root` | MySQL user |
| `spring.datasource.password` | `MYSQL_PASSWORD` | content | `root` | MySQL password |
| `spring.jpa.hibernate.ddl-auto` | — | content | `update` | Schema management for local dev |
| `spring.data.redis.host` | — | streaming | `localhost` | Redis host |
| `spring.data.redis.port` | — | streaming | `6379` | Redis port |
| `spring.kafka.bootstrap-servers` | — | all | `localhost:9092` | Kafka broker |
| `aws.access-key` | `AWS_ACCESS_KEY` | video, encoding, streaming | — (required) | AWS access key ID |
| `aws.secret-key` | `AWS_SECRET_KEY` | video, encoding, streaming | — (required) | AWS secret access key |
| `aws.region` | `AWS_REGION` | video, encoding, streaming | `eu-north-1` | S3 region |
| `aws.s3.bucket-name` | `AWS_S3_BUCKET_NAME` | video, encoding, streaming | — (required) | Target bucket |
| `aws.s3.presigned-url-expiry` | `PRESIGNED_URL_EXPIRY_MINUTES` | streaming | `60` | Presigned URL TTL (minutes) |
| `ffmpeg.path` | `FFMPEG_PATH` | encoding | `C:/ffmpeg/bin/ffmpeg.exe` | Path to the FFmpeg binary |
| `encoding.temp-dir` | `ENCODING_TEMP_DIR` | encoding | `C:/temp/encoding` | Working directory for transcode jobs |
| `spring.servlet.multipart.max-file-size` | — | video | `2GB` | Max upload size |
| `spring.servlet.multipart.max-request-size` | — | video | `2GB` | Max request size |

The binding used throughout this repository is environment-first:

```yaml
aws:
  access-key: ${AWS_ACCESS_KEY}
  secret-key: ${AWS_SECRET_KEY}
  region: ${AWS_REGION:eu-north-1}
  s3:
    bucket-name: ${AWS_S3_BUCKET_NAME}
    presigned-url-expiry: ${PRESIGNED_URL_EXPIRY_MINUTES:60}

ffmpeg:
  path: ${FFMPEG_PATH:C:/ffmpeg/bin/ffmpeg.exe}

encoding:
  temp-dir: ${ENCODING_TEMP_DIR:C:/temp/encoding}
```

The AWS credentials and bucket name have **no defaults**, so services fail fast at startup instead of running with missing or insecure configuration. Copy `.env.example` for the full list of variables.

> Prefer an IAM role or the AWS default credential provider chain over static keys. Never commit real credentials — they belong only in your local environment or a secrets manager.

---

## Engineering Highlights

This section summarizes the backend decisions that make the project portfolio-worthy.

### 1. Event-Driven Choreography
Services are decoupled through two Kafka topics. The upload endpoint returns quickly, while transcoding happens asynchronously. If the encoding worker is down, events remain in the topic and are processed when it recovers.

### 2. Adaptive Bitrate HLS
`encoding-service` produces a four-rendition ladder (1080p/720p/480p/360p) with 10-second segments and a generated master playlist. The player adapts quality based on bandwidth automatically.

### 3. Secure Media Delivery
No S3 object is public. `streaming-service` generates **presigned URLs** with a 60-minute TTL, and rewrites every segment reference inside each `.m3u8` into its own signed URL. This is the detail that turns a demo into something resembling a real platform.

### 4. Cache-Aside with Redis
The master playlist key is cached as soon as encoding finishes, and resolved presigned stream URLs are cached for 55 minutes — just inside the 60-minute signature window. This avoids repeated S3 round-trips on hot titles.

### 5. Lost-Update Prevention
The catalog uses **targeted JPQL `@Modifying` queries** rather than full-entity saves for event-driven updates. For example, `video.uploaded` only sets `videoKey` and never overwrites `hlsUrl`, so a concurrent or replayed `video.encoded` update cannot be lost. A guard clause prevents an already-encoded movie from being downgraded to `UPLOADED`.

### 6. Idempotent & Defensive Consumers
Kafka topics replay from `earliest` on consumer-group resets. Consumers validate `movieId`/`videoKey`/`hlsUrl` before writing, ignore malformed payloads, and log instead of throwing — preventing poison messages from stopping the pipeline.

### 7. Path-Traversal Protection
The playlist endpoint validates that the requested path belongs to the target movie (`encoded/{movieId}/`) and rejects `..` and backslashes. Without this, a caller could sign or read arbitrary bucket objects.

### 8. Input Hardening
- Jakarta Validation on the movie request contract (`title`, `genre`, rating range, duration, release year).
- S3 key sanitization strips path components and unsafe characters from uploaded filenames.
- Configurable upload limits prevent unbounded multipart requests.

### 9. Robust Encoding Jobs
Each transcode runs in a **unique temporary directory** (`{movieId}-{uuid}`) so concurrent jobs for the same movie cannot collide. A `finally` block always cleans up temp files, and every failure publishes a `video.encoded` failure event so the catalog can move to `FAILED`.

### 10. Clean API Error Contract
A single `@RestControllerAdvice` maps domain exceptions and validation failures to **RFC 7807 `ProblemDetail`** responses with consistent titles, status codes and details.

### 11. Operability
Every service exposes Actuator `health` and `info` endpoints, and Docker Compose provides a one-command local environment.

---

## Demo Player

`netflix-player.html` is a zero-build HLS.js client used to verify playback end-to-end. It:

- accepts a movie ID,
- calls `GET /api/v1/stream/{movieId}`,
- routes `.m3u8` requests through the signing endpoint,
- renders available qualities, URL expiry, and stream metadata.

Open the file directly in a browser while the streaming service is running.

> The streaming service enables CORS for `/api/**` so the local file-based player can call it.

---

## Roadmap

- [ ] Add an aggregator `pom.xml` and a single `docker compose` stack for all four services
- [ ] Introduce Spring Security with JWT authentication and role-based authorization
- [ ] Add OpenAPI / Swagger documentation per service
- [ ] Add Testcontainers integration tests for Kafka, MySQL and Redis
- [ ] Add retry topics and a dead-letter topic for failed encoding events
- [ ] Move encoding to a containerized worker with an FFmpeg image
- [ ] Add pagination and sorting to catalog endpoints
- [ ] Add structured JSON logging and Micrometer metrics
- [ ] Add a Next.js / React frontend for browsing and playback
- [ ] Add CI/CD with GitHub Actions and container image publishing

---

## Author

**Diaa Bakheet**

Spring Boot backend developer focused on distributed systems, event-driven architecture and media pipelines.

- GitHub: [@diaabashtawi](https://github.com/diaabashtawi)
- Repository: [Spring-Boot-Netflix-Steam](https://github.com/diaabashtawi/Spring-Boot-Netflix-Steam)

---

<p align="center">
  Built with Java 21 · Spring Boot · Apache Kafka · AWS S3 · Redis · FFmpeg
</p>
