# Flink Kafka Multi-Job Testing Project

This project is a collection of various Flink jobs designed for testing and examining different streaming scenarios using Apache Flink 2.2.0 and Kafka 4.x. 

### Core Purpose
The primary goal of this project is to provide comprehensive, examinable **unit tests** for each job. These tests run standalone using an embedded Flink environment, allowing you to verify and study the streaming logic without any external infrastructure.

- **Word Count Job**: The first example job, implementing windowed word counting. Matches the Flink 2.0+ API.

### Optional Infrastructure
For those who wish to run and test these jobs in a live environment, an optional Kafka and Flink infrastructure setup is available:
[qpias/kafka4_flink2_example](https://github.com/qpias/kafka4_flink2_example)

## Project Structure

- `word-count-job/`: The Main Flink Java application.
  - `src/main/java/org/example/flink/WordCountJob.java`: The job entry point with Kafka Source/Sink configuration and diagnostic checks.
  - `src/main/java/org/example/flink/WindowedWordCount.java`: The core logic for windowed word counting.
- `scripts/`: Python scripts for testing and manual interaction with Kafka.
  - `produce.py`: Sends sample text to the input topic.
  - `consume.py`: Reads and prints word counts from the output topic.

## Prerequisites

- **Java 21**: Required for building and running the job.
- **Maven**: For dependency management and building the JAR.
- **Docker & Docker Compose**: For the Kafka and Flink infrastructure.
- **Python 3**: For running the test scripts.

## Getting Started

### 1. Run Standalone Tests (Recommended)

Verify the examples immediately by running the built-in unit tests. This does not require any external infrastructure.

```bash
/opt/homebrew/bin/mvn test
```

### 2. Build the Project

Use Maven to build the shaded (fat) JAR for deployment:

```bash
/opt/homebrew/bin/mvn clean package -DskipTests
```

The resulting JAR will be located at:
`word-count-job/target/word-count-job-1.0-SNAPSHOT.jar`

### 2. Infrastructure Setup

Ensure your Docker containers (Kafka and Flink) are running. This project assumes a setup where:
- Kafka is accessible internally as `kafka:29092`.
- Kafka is accessible externally on your host as `localhost:9092`.

### 3. Deploy the Flink Job

Deploy the built JAR to the Flink JobManager:

```bash
docker-compose exec flink-jobmanager ./bin/flink run \
  -c org.example.flink.WordCountJob \
  /opt/flink/jobs/word-count-job-1.0-SNAPSHOT.jar \
  --kafka-brokers=kafka:29092
```

> [!NOTE]
> The job includes a pre-flight connectivity check. Monitor the logs using `docker logs kafka-flink-jobmanager-1` to verify successful connection to Kafka.

## Testing with Python

We provide Python scripts to easily verify the job's functionality.

### 1. Install Dependencies

Install the `kafka-python-ng` library on your host:

```bash
pip install kafka-python-ng
```

### 2. Monitor Output

Start the consumer in one terminal window:

```bash
python scripts/consume.py
```

### 3. Send Test Data

In another terminal window, send sample sentences:

```bash
python scripts/produce.py
```

You should see the windowed word counts appearing in the consumer terminal (e.g., `hello:2`, `flink:1`).

## Troubleshooting

- **Compilation Errors**: Ensure you are using Java 21 and the correct Maven path.
- **Kafka Timeout**: Verify that the `--kafka-brokers` argument is correct for the deployment environment (`kafka:29092` inside Docker, `localhost:9092` on host).
- **No Results**: Check the JobManager and TaskManager logs for any runtime exceptions. Ensure the input topic has partitions and the job is successfully consuming from it.
