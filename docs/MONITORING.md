# Monitoring with Prometheus

velocior answers health checks and reports metrics for Prometheus, both over HTTP.

## Start

The option `--metrics` sets the IP address and port for monitoring, for example `--metrics 127.0.0.1:9308`. Without it there is no monitoring. The address has
no authentication. Admit only Prometheus and the program that runs the health checks.

| Address | When all is well | When not |
| --- | --- | --- |
| `/live` | 200. The server runs. After a start it may still be reading its log. | No answer. The server does not run. |
| `/ready` | 200. Clients can connect and store records. | 503 while the server starts and while the disk is full. |
| `/metrics` | 200, with every metric in the text format of Prometheus. | 503 while the server starts. |

Settings in `prometheus.yml`:

```yaml
rule_files: [alerts.yml]
scrape_configs:
  - job_name: velocior
    scrape_interval: 15s
    static_configs:
      - targets: ["127.0.0.1:9308"]
```

The first line loads the [alert rules](alerts.yml). Copy that file into the folder of `prometheus.yml`, and keep the job name `velocior`, which the rules refer
to. Prometheus reads its settings again after the signal `SIGHUP`.

## What to watch

| Question | Metric or expression | Act when | First step |
| --- | --- | --- | --- |
| Does the server answer? | `up{job="velocior"}` | It is 0 for 1 minute. | Read the last lines the server printed. |
| Can producers store records? | `velocior_disk_full` | It is 1. | Lower the retention of the largest topics, or make the disk larger. See [Troubleshooting](TROUBLESHOOTING.md#the-disk-is-full). |
| Will the disk last a day? | `predict_linear(velocior_disk_free_bytes[6h], 24 * 3600)` | It is below 0. | Make the disk larger, or lower the retention of the largest topics. |
| Which topics receive the most? | `topk(5, sum by (topic) (rate(velocior_partition_bytes_in_total[1h])))` | The disk fills up. | Lower their retention before the disk is full. |
| Do consumers keep up? | `kafka_consumergroup_lag_sum` | It rises for 15 minutes. | Start more members, up to one for each partition. |
| Do consumers that are behind wait for the disk? | `rate(velocior_old_bytes_out_total{from="disk"}[5m])` | It stays high while a group should catch up. | Raise `--recent-memory`, if the machine has memory to spare. |
| Does every group have members? | `kafka_consumergroup_members` | It is 0 for a group in use. | Start the programs of this group. |
| Do records arrive? | `rate(velocior_records_in_total[5m])` | It is 0 while producers run. | Read the errors that the producers report. |
| Do clients keep their connections? | `velocior_connections` | It rises all the time. | Find the program that opens one for each request. |

The retention of a topic is set with `retention.ms` and `retention.bytes`. A lower value deletes the records beyond the new limit.

## Every metric

Metrics of a topic have the label `topic`, those of a partition also `partition`, and those of a consumer group `consumergroup`. Counters only rise while the
server runs. In Prometheus, `rate()` turns them into values per second.

### Of the server

| Name | Type | Meaning |
| --- | --- | --- |
| `velocior_partition_bytes_in_total` | counter | Bytes that were ever stored in a partition, with those that are deleted by now. |
| `velocior_records_in_total` | counter | Records stored since the start. |
| `velocior_records_out_total` | counter | Records sent to consumers since the start. |
| `velocior_bytes_in_total` | counter | Bytes of records stored since the start. |
| `velocior_bytes_out_total` | counter | Bytes of records sent to consumers since the start. |
| `velocior_old_bytes_out_total` | counter | Bytes sent to consumers that were behind. The label `from` is `memory` for records from the memory of `--recent-memory`, and `disk` for all others. |
| `velocior_recent_memory_bytes` | gauge | How much of that memory is in use. |
| `velocior_connections` | gauge | Open connections of clients. |
| `velocior_disk_full` | gauge | 1 while new records are refused because the disk is full, otherwise 0. |
| `velocior_log_bytes` | gauge | Bytes that the log takes on the disk. |
| `velocior_disk_free_bytes` | gauge | Bytes that are free on the disk with the log. |
| `process_start_time_seconds` | gauge | When the server started, in seconds since 1970. |
| `velocior_build_info` | gauge | Always 1. The label `version` gives the version of the server. |

### Named as in kafka_exporter

| Name | Type | Meaning |
| --- | --- | --- |
| `kafka_topic_partitions` | gauge | Partitions of a topic. |
| `kafka_topic_partition_current_offset` | gauge | The offset after the newest record of a partition. |
| `kafka_topic_partition_oldest_offset` | gauge | The offset of the oldest record of a partition. |
| `kafka_topic_partition_leader` | gauge | The number of the server that leads a partition. |
| `kafka_topic_partition_leader_is_preferred` | gauge | 1 if the first server of a partition leads it. |
| `kafka_topic_partition_replicas` | gauge | Servers that keep a partition. |
| `kafka_topic_partition_in_sync_replica` | gauge | Servers that have everything of a partition. |
| `kafka_topic_partition_under_replicated_partition` | gauge | 1 if a server lacks something of a partition. |
| `kafka_consumergroup_members` | gauge | Members of a consumer group. |
| `kafka_consumergroup_current_offset` | gauge | The committed offset of a consumer group in a partition, or -1 if there is none. |
| `kafka_consumergroup_current_offset_sum` | gauge | The committed offsets of a consumer group in all partitions of a topic, added up. |
| `kafka_consumergroup_lag` | gauge | Records after the committed offset of a consumer group in a partition, or -1 if there is none. |
| `kafka_consumergroup_lag_sum` | gauge | Records after the committed offsets of a consumer group in all partitions of a topic. |
| `kafka_brokers` | gauge | Servers that belong together. |
| `kafka_broker_info` | gauge | Always 1. The labels `id` and `address` name a server. Reported only with the option `--advertise`. |

## Alerts

`VelociorDown` and `VelociorDiskFull` have the severity `critical`, the other rules `warning`.

| Rule | Fires when | First step |
| --- | --- | --- |
| `VelociorDown` | Prometheus has had no metrics for 1 minute. | Read the last lines the server printed. If `/live` answers, it is still reading its log. |
| `VelociorDiskFull` | The disk has been full for 1 minute. | Lower the retention of the largest topics, or make the disk larger. See [Troubleshooting](TROUBLESHOOTING.md#the-disk-is-full). |
| `VelociorDiskFullWithinADay` | For 30 minutes, under 30% of the space for the log has been free, and will be used up within a day. | Make the disk larger, or lower the retention of the largest topics. |
| `VelociorRestarts` | The server has started more than twice within an hour. | Read what it printed before each start. Check whether memory ran out. |
| `ConsumerGroupStopped` | Records wait, but the group has committed nothing for 20 minutes. | If it has no members, start them. Otherwise read their errors. |
| `ConsumerGroupFallsBehind` | Over 1,000 records wait, and their number has risen for 15 minutes. | Start more members, up to one for each partition. |

While the disk is full, new records are refused, and nothing that was acknowledged is lost. The server continues by itself as soon as there is space.

## Dashboards

Topics, partitions and consumer groups have the names and labels of kafka_exporter, so dashboards made for kafka_exporter work with velocior.
