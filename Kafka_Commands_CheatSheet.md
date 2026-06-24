# 🟠 Apache Kafka CLI Commands — Cheat Sheet

> **Target:** Kafka 3.x+ (KRaft-compatible, `--bootstrap-server` only — no ZooKeeper flags)
> **Auth:** SASL_SSL — every command references `client_sasl.properties`

---

## 📌 Prerequisites

### `client_sasl.properties` (sample)

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512

sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
    username="<your-username>" \
    password="<your-password>";

ssl.truststore.location=/path/to/kafka.client.truststore.jks
ssl.truststore.password=<truststore-password>

# Optional — disable hostname verification for self-signed certs (dev only)
# ssl.endpoint.identification.algorithm=
```

> **Tip:** For `PLAIN` auth swap the JAAS line to use `PlainLoginModule`. For `GSSAPI` (Kerberos), point to a keytab.

---

## Table of Contents

| # | Section |
|---|---------|
| 1 | [Topic Management](#1--topic-management) |
| 2 | [Partition Management](#2--partition-management) |
| 3 | [Consumer Group Management](#3--consumer-group-management) |
| 4 | [Console Producer & Consumer](#4--console-producer--consumer) |
| 5 | [Configuration Management](#5--configuration-management) |
| 6 | [ACL Management](#6--acl-management) |
| 7 | [Cluster & Broker Info](#7--cluster--broker-info) |
| 8 | [Log Directories](#8--log-directories) |
| 9 | [Delegation Tokens](#9--delegation-tokens) |
| 10 | [Transactions](#10--transactions) |
| 11 | [Quick-Reference Flags](#11--quick-reference-flags) |

---

## 1 — Topic Management

> **Tool:** `kafka-topics.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### Create a topic

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --create \
  --topic my-topic \
  --partitions 6 \
  --replication-factor 3
```

### Create a topic with custom configs

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --create \
  --topic my-compact-topic \
  --partitions 6 \
  --replication-factor 3 \
  --config cleanup.policy=compact \
  --config retention.ms=604800000 \
  --config min.insync.replicas=2
```

### List all topics

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --list
```

### Describe a topic (partitions, replicas, ISR, configs)

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --topic my-topic
```

### Describe topics that have under-replicated partitions

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --under-replicated-partitions
```

### Describe topics that have unavailable (offline) partitions

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --unavailable-partitions
```

### Increase partitions (cannot decrease)

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --alter \
  --topic my-topic \
  --partitions 12
```

### Delete a topic

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --delete \
  --topic my-topic
```

### List topics matching a pattern (exclude internal)

```bash
kafka-topics.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --list \
  --exclude-internal
```

---

## 2 — Partition Management

> **Tool:** `kafka-reassign-partitions.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### Step 1 — Generate a reassignment plan

Create `topics-to-move.json`:

```json
{
  "version": 1,
  "topics": [
    { "topic": "my-topic" }
  ]
}
```

Generate the plan:

```bash
kafka-reassign-partitions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --topics-to-move-json-file topics-to-move.json \
  --broker-list "0,1,2" \
  --generate
```

> Save the **"Proposed partition reassignment"** JSON output to `reassignment.json`.

### Step 2 — Execute the reassignment (with throttle)

```bash
kafka-reassign-partitions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --reassignment-json-file reassignment.json \
  --throttle 50000000 \
  --execute
```

> `--throttle` is in **bytes/sec** (50 MB/s above). Prevents ISR shrinkage from replication storm.

### Step 3 — Verify reassignment progress

```bash
kafka-reassign-partitions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --reassignment-json-file reassignment.json \
  --verify
```

### Cancel an in-progress reassignment

```bash
kafka-reassign-partitions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --reassignment-json-file reassignment.json \
  --cancel
```

### Get partition offsets for a topic

```bash
kafka-get-offsets.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --topic my-topic
```

### Get earliest & latest offsets

```bash
# Earliest
kafka-get-offsets.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --topic my-topic \
  --time earliest

# Latest
kafka-get-offsets.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --topic my-topic \
  --time latest
```

### Delete records (truncate up to an offset)

Create `delete-records.json`:

```json
{
  "partitions": [
    { "topic": "my-topic", "partition": 0, "offset": 1000 },
    { "topic": "my-topic", "partition": 1, "offset": 500 }
  ],
  "version": 1
}
```

```bash
kafka-delete-records.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --offset-json-file delete-records.json
```

### Describe the preferred leader election status

```bash
kafka-leader-election.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --election-type PREFERRED \
  --all-topic-partitions
```

### Trigger an unclean leader election (data loss risk!)

```bash
kafka-leader-election.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --election-type UNCLEAN \
  --topic my-topic \
  --partition 0
```

---

## 3 — Consumer Group Management

> **Tool:** `kafka-consumer-groups.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### List all consumer groups

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --list
```

### Describe a consumer group (lag, offsets, members)

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --group my-consumer-group
```

### Describe with member details

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --group my-consumer-group \
  --members --verbose
```

### Describe group state only

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --group my-consumer-group \
  --state
```

### Delete a consumer group

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --delete \
  --group my-consumer-group
```

### Reset offsets — dry run first!

> ⚠️ **The consumer group must be INACTIVE (no running consumers) before resetting offsets.**

```bash
# Dry run (preview changes without applying)
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-earliest \
  --dry-run
```

### Reset offsets — to earliest

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-earliest \
  --execute
```

### Reset offsets — to latest

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-latest \
  --execute
```

### Reset offsets — to a specific offset

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-offset 42 \
  --execute
```

### Reset offsets — shift by N (positive = forward, negative = backward)

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --shift-by -100 \
  --execute
```

### Reset offsets — to a specific datetime

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-datetime "2025-01-15T00:00:00.000" \
  --execute
```

### Reset offsets — for all topics in the group

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --all-topics \
  --reset-offsets \
  --to-earliest \
  --execute
```

### Reset offsets — specific partition only

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --group my-consumer-group \
  --topic my-topic:2 \
  --reset-offsets \
  --to-offset 500 \
  --execute
```

---

## 4 — Console Producer & Consumer

### Console Producer

> **Auth flag:** `--producer.config client_sasl.properties`

```bash
kafka-console-producer.sh --bootstrap-server localhost:9093 \
  --producer.config client_sasl.properties \
  --topic my-topic
```

#### With key separator

```bash
kafka-console-producer.sh --bootstrap-server localhost:9093 \
  --producer.config client_sasl.properties \
  --topic my-topic \
  --property parse.key=true \
  --property key.separator=":"
```

> Type messages as `key:value` — e.g. `user123:{"event":"click"}`

### Console Consumer

> **Auth flag:** `--consumer.config client_sasl.properties`

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9093 \
  --consumer.config client_sasl.properties \
  --topic my-topic \
  --from-beginning
```

#### Read from latest (default, just omit `--from-beginning`)

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9093 \
  --consumer.config client_sasl.properties \
  --topic my-topic
```

#### With consumer group

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9093 \
  --consumer.config client_sasl.properties \
  --topic my-topic \
  --group my-consumer-group
```

#### Print key + value + timestamp

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9093 \
  --consumer.config client_sasl.properties \
  --topic my-topic \
  --from-beginning \
  --property print.key=true \
  --property print.timestamp=true \
  --property key.separator=" | "
```

#### Read exactly N messages then exit

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9093 \
  --consumer.config client_sasl.properties \
  --topic my-topic \
  --from-beginning \
  --max-messages 10
```

#### Read from a specific partition

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9093 \
  --consumer.config client_sasl.properties \
  --topic my-topic \
  --partition 0 \
  --offset 100
```

---

## 5 — Configuration Management

> **Tool:** `kafka-configs.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### Describe topic configuration

```bash
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type topics \
  --entity-name my-topic \
  --describe
```

### Alter topic configuration (add/update)

```bash
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type topics \
  --entity-name my-topic \
  --alter \
  --add-config retention.ms=86400000,max.message.bytes=2097152
```

### Delete (reset to default) a topic configuration override

```bash
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type topics \
  --entity-name my-topic \
  --alter \
  --delete-config retention.ms
```

### Describe broker configuration

```bash
# Specific broker (ID = 0)
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type brokers \
  --entity-name 0 \
  --describe

# All brokers (cluster-wide defaults)
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type brokers \
  --entity-default \
  --describe
```

### Alter broker configuration dynamically

```bash
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type brokers \
  --entity-name 0 \
  --alter \
  --add-config log.retention.hours=72
```

### Describe client quotas

```bash
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type users \
  --entity-name my-user \
  --describe
```

### Set client quotas (producer/consumer byte rate)

```bash
kafka-configs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --entity-type users \
  --entity-name my-user \
  --alter \
  --add-config producer_byte_rate=1048576,consumer_byte_rate=2097152
```

---

## 6 — ACL Management

> **Tool:** `kafka-acls.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### List all ACLs

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --list
```

### List ACLs for a specific topic

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --list \
  --topic my-topic
```

### Grant PRODUCE access to a topic

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --add \
  --allow-principal User:producer-app \
  --operation Write \
  --topic my-topic
```

### Grant CONSUME access to a topic + group

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --add \
  --allow-principal User:consumer-app \
  --operation Read \
  --topic my-topic \
  --group my-consumer-group
```

### Grant full access (Read, Write, Describe) on a topic

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --add \
  --allow-principal User:admin-user \
  --operation Read \
  --operation Write \
  --operation Describe \
  --topic my-topic
```

### Grant access using prefix-based matching

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --add \
  --allow-principal User:team-app \
  --operation All \
  --topic my-team- \
  --resource-pattern-type PREFIXED
```

### Deny access from a specific host

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --add \
  --deny-principal User:bad-actor \
  --deny-host 10.0.0.99 \
  --operation All \
  --topic my-topic
```

### Remove an ACL

```bash
kafka-acls.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --remove \
  --allow-principal User:producer-app \
  --operation Write \
  --topic my-topic \
  --force
```

---

## 7 — Cluster & Broker Info

### Describe the cluster (controller, brokers)

```bash
kafka-metadata.sh --snapshot /path/to/metadata-log/__cluster_metadata-0/00000000000000000000.log \
  --cluster-id
```

> For basic cluster info, use `kafka-broker-api-versions.sh`:

```bash
kafka-broker-api-versions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties
```

### Describe the metadata quorum (KRaft clusters)

```bash
kafka-metadata.sh --snapshot /path/to/metadata-log/__cluster_metadata-0/00000000000000000000.log \
  --overview
```

### Check broker API versions

```bash
kafka-broker-api-versions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties
```

---

## 8 — Log Directories

> **Tool:** `kafka-log-dirs.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### Describe log directories for all brokers

```bash
kafka-log-dirs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe
```

### Describe log directories for specific brokers

```bash
kafka-log-dirs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --broker-list 0,1,2
```

### Describe log directories for a specific topic

```bash
kafka-log-dirs.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe \
  --topic-list my-topic
```

---

## 9 — Delegation Tokens

> **Tool:** `kafka-delegation-tokens.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### Create a delegation token

```bash
kafka-delegation-tokens.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --create \
  --max-life-time-period -1
```

### Describe delegation tokens

```bash
kafka-delegation-tokens.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --describe
```

### Renew a delegation token

```bash
kafka-delegation-tokens.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --renew \
  --hmac <token-hmac> \
  --renew-time-period 86400000
```

### Expire (revoke) a delegation token

```bash
kafka-delegation-tokens.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  --expire \
  --hmac <token-hmac> \
  --expiry-time-period -1
```

---

## 10 — Transactions

> **Tool:** `kafka-transactions.sh`
> **Auth flag:** `--command-config client_sasl.properties`

### List active transactional IDs

```bash
kafka-transactions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  list
```

### Describe a transactional ID

```bash
kafka-transactions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  describe --transactional-id my-txn-id
```

### Abort a hanging transaction

```bash
kafka-transactions.sh --bootstrap-server localhost:9093 \
  --command-config client_sasl.properties \
  abort --transactional-id my-txn-id \
  --producer-id <pid> \
  --producer-epoch <epoch> \
  --coordinator-epoch <coord-epoch>
```

---

## 11 — Quick-Reference Flags

### Auth flag per tool

| Tool | Auth flag |
|------|-----------|
| `kafka-topics.sh` | `--command-config client_sasl.properties` |
| `kafka-configs.sh` | `--command-config client_sasl.properties` |
| `kafka-consumer-groups.sh` | `--command-config client_sasl.properties` |
| `kafka-acls.sh` | `--command-config client_sasl.properties` |
| `kafka-log-dirs.sh` | `--command-config client_sasl.properties` |
| `kafka-reassign-partitions.sh` | `--command-config client_sasl.properties` |
| `kafka-delegation-tokens.sh` | `--command-config client_sasl.properties` |
| `kafka-transactions.sh` | `--command-config client_sasl.properties` |
| `kafka-broker-api-versions.sh` | `--command-config client_sasl.properties` |
| `kafka-get-offsets.sh` | `--command-config client_sasl.properties` |
| `kafka-delete-records.sh` | `--command-config client_sasl.properties` |
| `kafka-leader-election.sh` | `--command-config client_sasl.properties` |
| `kafka-console-producer.sh` | `--producer.config client_sasl.properties` |
| `kafka-console-consumer.sh` | `--consumer.config client_sasl.properties` |

### Common reset-offsets strategies

| Strategy | Flag | Example |
|----------|------|---------|
| Earliest | `--to-earliest` | — |
| Latest | `--to-latest` | — |
| Specific offset | `--to-offset <n>` | `--to-offset 42` |
| Shift forward/back | `--shift-by <±n>` | `--shift-by -100` |
| By datetime | `--to-datetime <ts>` | `--to-datetime "2025-01-15T00:00:00.000"` |
| Specific partition | `--topic <t>:<p>` | `--topic my-topic:2` |
| All topics in group | `--all-topics` | — |

### Useful `--describe` sub-flags for topics

| Flag | Purpose |
|------|---------|
| `--under-replicated-partitions` | Show partitions where ISR < replicas |
| `--unavailable-partitions` | Show offline partitions (no leader) |
| `--at-min-isr-partitions` | Show partitions at `min.insync.replicas` |
| `--under-min-isr-partitions` | Show partitions below `min.insync.replicas` |
| `--exclude-internal` | Exclude `__consumer_offsets` etc. |

---

> **Last updated:** June 2026 · Kafka 3.x / 4.x · All commands use `--bootstrap-server` (ZooKeeper-free)
