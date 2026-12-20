# Distributed Event Streaming Platform

A project to build a Kafka-inspired event streaming broker from scratch in C++23
and compare it with Kafka and Redpanda using recorded financial market data.

**Status:** Planning. The first milestone is to send one message from a producer
through the broker to a consumer over TCP.

## Roadmap

- [ ] **V1** — Single-node broker with persistent storage, offset-based replay and crash recovery
- [ ] **V1.1** — Reproducible throughput and latency benchmarks using the same market data across all three brokers
- [ ] **V2** — Multiple brokers, partitioning, replication and automatic failover
- [ ] **V3** — Order book reconstruction, gap detection and historical market replay
