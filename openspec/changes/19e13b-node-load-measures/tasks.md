## 1. API and drivers

- [x] 1.1 Add the node load constants to `MetricKeys`. Check: `NodeLoadTest`, `RabbitMqNodesTest` compile and pass.
- [x] 1.2 RabbitMQ: fill the measures from `/api/nodes`; a field that is not a non-negative number leaves its measure absent. Check: `RabbitMqNodesTest`.
- [x] 1.3 Artemis: read the measures apart from the HA read, from a started node only; a failure leaves them absent. Check: `NodeLoadTest`.
- [x] 1.4 TCK: every reported measure is sane, and each driver declares the measures it must report. Check: compiles; CI runs it against real brokers.

## 2. Documents

- [x] 2.1 ADR-0041, the `broker-sdk` delta, and the commands in `CLAUDE.md`.
