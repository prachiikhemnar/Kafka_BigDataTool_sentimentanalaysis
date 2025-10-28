# Kafka-Zookeeper Based Sentiment Analysis Pipeline

## Overview
This project demonstrates a Big Data streaming pipeline for real-time sentiment analysis, leveraging Apache Kafka for distributed messaging and Zookeeper for coordination. It processes online user review data, performs sentiment classification, and outputs results.

## Features
- Kafka Producer: Streams review data into Kafka topics.
- Kafka Consumer: Consumes review streams, applies sentiment analysis, and outputs scores.
- Real-time data flow with Apache Kafka and Python.
- Sample output file included: `sentiment-score.csv`.
- Uses Python scripts for producer and consumer logic.

## Technology Stack
- Apache Kafka 2.13-3.9.1
- Zookeeper
- Python (Producer/Consumer scripts)
- CSV for output data

## Project Structure
- `kafka_2.13-3.9.1/`: Kafka and Zookeeper binaries and configs
- `kafka_producer_reviews.py`: Producer script sending review data to Kafka
- `kafka_consumer_sentiment.py`: Consumer script performing sentiment analysis
- `sentiment-score.csv`: Sample output data

## Setup & Usage
1. Start Zookeeper and Kafka servers:
bin/zookeeper-server-start.sh config/zookeeper.properties
bin/kafka-server-start.sh config/server.properties

2. Run Producer:

3. Run Consumer:

4. Check `sentiment-score.csv` or console logs for results.

## Contribution
Feel free to open issues or submit pull requests for improvements.
