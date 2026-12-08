# Coordination and scaling

A gateway commits business data, versions, mutation results, and feed entries in
one transaction. In single-scope mode, writers share one feed clock. In
partitioned mode, each provisioned tenant has its own logical feed and clock.
PostgreSQL and MySQL can process distinct partitions independently. SQLite still
serializes writes per database file. MongoDB uses transactions and majority
history reads. See [sync contracts](contracts.md) and [partitioned sync](partitioning.md).

Gateway admission limits are process-local. The optional Kafka relay persists
checkpoints and uses scoped leases and fencing when configured for coordinated
delivery. Review [operations](operations.md) for pool sizing and deployment
limits, and [event streaming](events.md) for relay guarantees.

The [benchmark guide](benchmarks.md) covers single-scope throughput. The
[distributed scalability report](releases/distributed-scalability.md) compares
single- and four-partition runs. See the [qualification evidence](qualification-evidence.md)
for newer verification and local worker measurements.
