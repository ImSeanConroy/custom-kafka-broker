# Custom Kafka

A lightweight Python implementation of a Kafka-style message broker built from
scratch with raw TCP sockets and threads. The project implements a small subset
of the Kafka protocol so a producer can append messages to a topic partition and
a consumer can fetch them from the broker.

## Table of Contents

- [Custom Kafka](#custom-kafka)
  - [Table of Contents](#table-of-contents)
  - [About the Project](#about-the-project)
  - [Features](#features)
  - [Limitations](#limitations)
  - [Getting Started](#getting-started)
    - [Prerequisites](#prerequisites)
    - [Installation](#installation)
    - [Start the Broker](#start-the-broker)
  - [Usage](#usage)
    - [Produce Messages](#produce-messages)
    - [Consume Messages](#consume-messages)
  - [Data Storage](#data-storage)
  - [Contributing](#contributing)
  - [License](#license)
  - [Support](#support)

## About the Project

This project is an educational implementation of a Kafka-compatible broker using
only Python's standard library. It demonstrates the core request and response
flow of a message broker without depending on Kafka, a web framework, or an
external messaging library.

The broker accepts TCP connections on `127.0.0.1:9092`. Each request is handled
in a daemon thread, and the broker currently supports API version discovery,
metadata lookup, message production, and message fetching. The included client
scripts continuously produce random messages and fetch messages from the
`test` topic.

## Features

- Accepts multiple client connections concurrently with threads
- Implements a small subset of the Kafka request protocol
- Supports API versions, metadata, produce, and fetch requests
- Stores messages in append-only files under `data/`
- Includes standalone producer and consumer example clients
- Uses only Python's standard library

## Limitations

- This is an educational implementation, not a production Kafka replacement
- Only the `test` topic with partitions `0` and `1` is configured by default
- The included clients use the `test` topic and partition `0` only
- Handles one request per TCP connection
- Does not support consumer groups, offsets, replication, or acknowledgements
- Does not support authentication, encryption, or authorization
- Request reads are not guaranteed to handle fragmented TCP packets
- The broker has no configurable shutdown timeout or broker configuration file

## Getting Started

### Prerequisites

Before getting started, ensure you have the following installed:
- [Python 3.8+](https://www.python.org/downloads/)

### Installation

1. **Clone the repository:**
```
git clone https://github.com/imseanconroy/custom-kafka.git
cd custom-kafka
```

2. **Create and activate the virtual environment:**
```
python3 -m venv env
source env/bin/activate
```

### Start the Broker

1. **Start the broker in one terminal:**
```
python3 broker.py
```

The broker creates the `data/` directory automatically and listens using these
default settings:
```
HOST: 127.0.0.1
PORT: 9092
```

Keep this terminal running. Press `Ctrl+C` to stop accepting connections and
shut down the broker cleanly.

## Usage

The producer and consumer should be started in separate terminals after the
broker is running. Activate the virtual environment in each terminal first if
you created one.

### Produce Messages

2. **Start the producer in a second terminal:**
```bash
python3 producer.py
```

The producer connects once per message, generates a random ten-letter message,
and appends it to `test` partition `0` approximately once per second.

Example output:
```text
Starting producer...
Produced message: abcdefghij (correlation_id=1)
```

### Consume Messages

3. **Start the consumer in a third terminal:**
```bash
python3 consumer.py
```

The consumer fetches all messages currently stored in `test` partition `0` and
prints them approximately once per second.

Example output:
```text
Starting consumer...
Message: abcdefghij
```

## Data Storage

Produced messages are stored as length-prefixed binary records in files named
`<topic>_<partition>.log`. For the default client configuration, messages are
written to `data/test_0.log`.

The files are append-only and remain after the broker stops. To start with an
empty log, stop the broker and remove the relevant file:

```bash
rm data/test_0.log
```

## Contributing

Contributions are welcome. Please open an issue or fork the repository, create a new branch (`feature/your-feature-name`) and submit a pull request for any enhancements or bug fixes.


## License

This project is Distributed under the MIT License - see the [LICENSE](LICENSE) file for information.

## Support

If you are having problems, please let me know by [raising a new issue](https://github.com/ImSeanConroy/custom-kafka/issues/new/choose).
