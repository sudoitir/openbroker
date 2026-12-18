## 1. Prove the floor

- [x] 1.1 Connect the driver to a Kafka 2.1.1 broker (Confluent Platform 5.1.4) and read what works
- [x] 1.2 Confirm the thresholds against Kafka's source at each release tag

## 2. The API table

- [x] 2.1 Keep the newest version per key and intersect the answers of every broker (`ClusterApis`)
- [x] 2.2 `ApiRequirements`: capability to keys and versions, with cause, release and remedy
- [x] 2.3 Name the floor from Produce and Fetch versions; refuse a cluster below it before any Admin call
- [x] 2.4 Decide election, reassignment, dynamic settings, offset delete, member removal and quotas from the table
- [x] 2.5 `Assessment.cause`; give the existing feature assessments a cause
- [x] 2.6 A topic without an id reports none; its etag follows the replica assignment

## 3. Tests and build

- [x] 3.1 Unit tests: the table, the requirements, the floor, a garbled answer
- [x] 3.2 Rename the ZooKeeper-mode integration tests; add the Kafka 2.1 and below-floor ones
- [x] 3.3 Ban `org.apache.zookeeper` in the module; add the 2.1 and below-floor legs to CI

## 4. Documents

- [x] 4.1 ADR-0051 supersedes ADR-0032
- [x] 4.2 README and the spec
