|                         | Hadoop01 | hadoop02 | hadoop03 | hadoop04 |
| ----------------------- | -------- | -------- | -------- | -------- |
| NameNode                | 1        | 1        |          | 1        |
| DataNode                | 1        | 1        | 1        | 1        |
| NodeManager             | 1        | 1        | 1        | 1        |
| JournalNode             | 1        | 1        |          | 1        |
| DFSZKFailoverController | 1        | 1        |          | 1        |
| ResourceManager         |          |          | 1        | 1        |
| Zookeeper               | 1        |          | 1        | 1        |
| JobHistoryServer        |          | 1        |          |          |
| Kafka Kraft controller  |          |          | 1        |          |
| Kafka Kraft broker      |          | 1        | 1        | 1        |
| Hive Metastore          | 1        |          |          |          |
| HiveServer2             | 1        |          |          |          |
| HBase RegionSeerver     |          | 1        | 1        | 1        |
| HBase Hmaster           | 1        |          |          |          |
| Dolphinscheduler work   |          | 1        | 1        | 1        |
| Dolphinscheduler master | 1        |          |          |          |
| Streamx                 | 1        |          |          |          |
| Redis                   |          |          | 1        |          |
| Spark History           | 1        |          |          |          |

