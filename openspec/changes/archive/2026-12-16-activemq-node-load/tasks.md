## 1. API

- [x] 1.1 Add `NODE_STORE_USED` and `NODE_STORE_LIMIT` to `MetricKeys`
- [x] 1.2 Check the store keys in the contract test's node measures

## 2. ActiveMQ Classic driver

- [x] 2.1 Read the memory, store and temp limits and percentages in `ActiveMqNodes` and emit them
- [x] 2.2 Add `ActiveMqMetricKeys` for the temporary store
- [x] 2.3 Unit test in `ClusterTest`; declare the measures in `ActiveMqTckEnvironment`

## 3. Build and docs

- [x] 3.1 Move the baseline to 0.19.0-SNAPSHOT against 0.18.0 and drop the Classic module's japicmp skip
- [x] 3.2 ADR-0049 and its index entry
