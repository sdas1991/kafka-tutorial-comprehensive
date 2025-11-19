# Module 1: Kafka Fundamentals 🎯

Welcome to your Kafka journey! This module builds a rock-solid foundation of Kafka concepts through hands-on examples and interactive labs.

## 🎯 Learning Objectives

By the end of this module, you will:

- ✅ Understand Kafka's distributed architecture
- ✅ Explain topics, partitions, and offsets
- ✅ Grasp replication and fault tolerance mechanisms
- ✅ Differentiate between ZooKeeper and KRaft modes
- ✅ Deploy and interact with your first Kafka cluster

## 📚 Lessons

### [1.1 What is Kafka? Architecture Deep Dive](./01-architecture.md)
**Duration: 45 minutes**

- Event streaming fundamentals
- Kafka's role in modern architectures
- Broker architecture and responsibilities
- How Kafka achieves high throughput
- Comparison with traditional message queues

### [1.2 Topics, Partitions, and Offsets](./02-topics-partitions.md)
**Duration: 1 hour**

- Topic organization and naming conventions
- Partition mechanics and ordering guarantees
- Offset management and tracking
- Interactive lab: Creating and inspecting topics

### [1.3 Replication and Fault Tolerance](./03-replication.md)
**Duration: 1 hour**

- Replication factor and ISR (In-Sync Replicas)
- Leader and follower mechanics
- Failure scenarios and recovery
- min.insync.replicas configuration
- Lab: Simulating broker failures

### [1.4 ZooKeeper vs KRaft Mode](./04-kraft-mode.md)
**Duration: 45 minutes**

- ZooKeeper's role in Kafka (legacy)
- KRaft: Kafka's new consensus protocol
- Migration strategies
- Why KRaft is the future

### [1.5 Interactive Lab: Your First Kafka Cluster](./05-first-cluster-lab.md)
**Duration: 1.5 hours**

- Hands-on cluster setup
- Creating topics with different configurations
- Producing and consuming messages
- Monitoring cluster health

## 🛠️ Prerequisites

- Docker and Docker Compose installed
- Basic understanding of distributed systems (helpful but not required)
- Terminal/command line familiarity

## 🚀 Getting Started

```bash
# Ensure you're in the module directory
cd 01-fundamentals

# Start the Kafka environment (if not already running)
docker-compose up -d

# Verify Kafka is running
docker ps
```

## 📊 Module Progress Tracker

Track your progress as you complete each lesson:

- [ ] 1.1 Architecture Deep Dive
- [ ] 1.2 Topics, Partitions, and Offsets
- [ ] 1.3 Replication and Fault Tolerance
- [ ] 1.4 ZooKeeper vs KRaft Mode
- [ ] 1.5 Interactive Lab

## 💡 Pro Tips

1. **Hands-On Practice**: Don't just read—run every example!
2. **Kafka UI**: Keep http://localhost:8080 open to visualize concepts
3. **Take Notes**: Kafka has many concepts; jot down key learnings
4. **Experiment**: Break things! It's the best way to learn

## 🔗 Quick References

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Kafka Tutorials](https://kafka-tutorials.confluent.io/)
- [Module Exercises](./exercises/)

---

**Ready? Let's start with [Lesson 1.1: Kafka Architecture](./01-architecture.md)** →
