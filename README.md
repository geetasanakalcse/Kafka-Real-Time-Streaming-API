# Kafka Real-Time Streaming API

Kotlin Spring Boot service that reads a CSV file, produces data to Kafka, and exposes APIs for consumption.

## Prerequisites

- Java 21
- Docker (for Kafka)

## Quick Start

1. **Start Kafka**
   ```bash
   docker-compose up -d
   ```

2. **Run the application**
   ```bash
   ./gradlew bootRun
   ```

3. **Load CSV and produce to Kafka**
   ```bash
   curl -X POST http://localhost:8080/load-local
   ```

4. **Consume records one at a time**
   ```bash
   curl http://localhost:8080/next
   ```

5. **Stream all records continuously**
   ```bash
   curl -N http://localhost:8080/stream
   ```

## API Endpoints

| Method | Endpoint      | Description                          |
|--------|---------------|--------------------------------------|
| POST   | /load-local   | Load CSV and produce to Kafka        |
| GET    | /next         | Get one record (204 if empty)        |
| GET    | /stream       | SSE stream of all records            |
| GET    | /status       | Check queue size                     |

## Stop Kafka

```bash
docker-compose down
```
