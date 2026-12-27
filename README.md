# Kafka client examples in Java

Small, focused examples of Kafka producer and consumer features, including Avro serialization.

**Status:** learning notes written against Kafka clients 0.10 and Java 8. The concepts still apply, but some calls, such as `poll(long)`, have since been replaced.

## Examples

| Topic | Start with |
| --- | --- |
| Basic, synchronous and asynchronous sends | `producer/SimpleProducer`, `SynchronousProducer`, `AsynchronousProducer` |
| Custom partitioning | `producer/CustomPartitioner` |
| Custom serialization | `producer/SupplierSerializer`, `consumer/SupplierDeserializer` |
| Tracking offsets across a rebalance | `consumer/RebalanceListner` |
| Auto-commit turned off, with a rebalance listener | `consumer/FullFeaturedConsumer` |
| Avro with Twitter Bijection | `kafka/avro/AvroProducerWithParsersUsingBijection` |

## Run it

1. Start Kafka brokers on `localhost:9092`, `9093` and `9094`.
2. Create the topic that the example uses.
3. Run the consumer's `main` method, then the matching producer's.

Some examples load Avro schemas from a hard-coded `D:\Workspace` path. Change it to `src/main/resources/avro/schema` first.

## Next steps

- [ ] Upgrade to a current Kafka client
- [ ] Add a Docker Compose file for the brokers
- [ ] Load schemas from the classpath
