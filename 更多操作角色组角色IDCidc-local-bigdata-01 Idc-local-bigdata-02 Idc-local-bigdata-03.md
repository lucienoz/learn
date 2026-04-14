| 角色组    | 角色\IDC                | idc-local-bigdata-01 | Idc-local-bigdata-02 | Idc-local-bigdata-03 |
| --------- | ----------------------- | -------------------- | -------------------- | -------------------- |
| zookeeper | QuorumPeerMain          | 1                    | 1                    | 1                    |
| hadoop    | NameNode                | 1                    | 1                    | 1                    |
| hadoop    | DataNode                | 1                    | 1                    | 1                    |
| hadoop    | JournalNode             | 1                    | 1                    | 1                    |
| hadoop    | ResourceManager         | 1                    | 1                    | 0                    |
| hadoop    | NodeManager             | 1                    | 1                    | 1                    |
| hadoop    | DFSZKFailoverController | 1                    | 1                    | 1                    |
| hadoop    | JobHistoryServer        | 0                    | 0                    | 1                    |
| hbase     | HMaster                 | 1                    | 1                    | 1                    |
| hbase     | HRegionServer           | 1                    | 1                    | 1                    |
| Hive      | HiveMetaStore           | 0                    | 0                    | 1                    |
| Hive      | HiveServer2             | 0                    | 0                    | 1                    |
| Spark     | historyserver           | 0                    | 0                    | 1                    |
|           |                         |                      |                      |                      |

