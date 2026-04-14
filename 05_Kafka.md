# 1. Kafka端口号

| App            | 端口 |
| -------------- | ---- |
| QuorumPeerMain | 9092 |



# 2. Kafka基础架构

* Producer ：消息生产者，就是向kafka broker发消息的客户端；

* Consumer ：消息消费者，向kafka broker取消息的客户端；

* Consumer Group （CG）：消费者组，由多个consumer组成。消费者组内每个消费者负责消费不同分区的数据，同一个topic的一个分区只能由同一个组内消费者消费；消费者组之间互不影响。所有的消费者都属于某个消费者组，即消费者组是逻辑上的一个订阅者。比如组长 组员 大家共同干一件事，每个人干一件事，干了什么是由kafka记录组长也记录一份，这样大家在聚集在一起的时候，还是可以复原原文件 。

* Broker ：一台kafka服务器就是一个broker。一个集群由多个broker组成。一个broker可以容纳多个topic。
Topic ：可以理解为一个队列，生产者和消费者面向的都是一个topic；

* Partition：为了实现扩展性，一个非常大的topic可以分布到多个broker（即服务器）上，一个topic可以分为多个partition，每个partition是一个有序的队列；

* Replica：副本，为保证集群中的某个节点发生故障时，该节点上的partition数据不丢失，且kafka仍然能够继续工作，kafka提供了副本机制，一个topic的每个分区都有若干个副本，一个leader和若干个follower。

* leader：每个分区多个副本的“主”，生产者发送数据的对象，以及消费者消费数据的对象都是leader。

* follower：每个分区多个副本中的“从”，实时从leader中同步数据，保持和leader数据的同步。leader发生故障时，某个follower会成为新的leader

  ![image-20220309165912905](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/FHSbc1N5XuWKL6O.png)

# 3. Kafka生产者架构

## 3.1 kafka生产者发送流程

![Kafka_producer.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/QFRYfTpPbuXnGKx.png)

## 3.2 Kafka生产者配置

```java
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"hadoop130.local:9092,hadoop131.local:9092");    
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,"org.apache.kafka.common.serialization.StringSerializer");      
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,"org.apache.kafka.common.serialization.StringSerializer");
props.put(ProducerConfig.BATCH_SIZE_CONFIG,"128");
props.put(ProducerConfig.LINGER_MS_CONFIG,"1");
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,"true"); //幂等性
props.put(ProducerConfig.ACKS_CONFIG,"-1"); //At Least One
```

**幂等性 + at least one = exactly one**

## 3.3 Kafka发送数据保证分区内有序

* **Kafka1.x以前版本,只能确保单分区有序**

  ```properties
  max.in.flight.requests.per.connection = 1
  ```

* **Kafka1.x以上版本,只能确保分区内有序不能确保分区间有序**

  * 未开启幂等性

  ```properties
  max.in.flight.requests.per.connection = 1
  ```

  * 开启幂等性

  ```properties
  max.in.flight.requests.per.connection = 5
  ```
  
* **Kafka保证mysql-binlog数据存储有序性**

  ```markdown
  * 自定义kafkaProducerParitioner,按mysql主键key值进行分区
  ```

# 4. Kafka文件架构

* 每个Partition再磁盘中通过多个segment组成
* 每个segment由一个.log文件和.index文件构成
* .index由<offset,位置偏移量构成>,稀疏索引,offset会根据消息的大小每隔一定字节的数据建立一条索引
* segment默认大小1G

```properties
log.segment.bytes=1073741824
```

# 5. Kafka的Offset存储

* **Kafka 0.9版本之前，consumer默认将offset保存在Zookeeper中**
* **从0.9版本开始，consumer默认将offset保存在Kafka一个内置的topic中，该topic为__consumer_offsets**

* **读取Kafka的内置topic**

  * 修改配置文件consumer.properties

    ```properties
    exclude.internal.topics=false
    ```

  * 读取内部offset

    ```bash
    bin/kafka-console-consumer.sh --topic __consumer_offsets --zookeeper hadoop102:2181 --formatter "kafka.coordinator.group.GroupMetadataManager\$OffsetsMessageFormatter" --consumer.config config/consumer.properties --from-beginning
    ```

# 6. Kafka Broker工作机制

![image-20220309234914310](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/onGd78VxZDbzUcB.png)

# 7. Kafka 消费者

## 7.1 kafka消费者组的初始化规则

![image-20220309235229275](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/mB8n4YyWIMtNi51.png)

## 7.2 消费者组的消费流程

![image-20220309235347919](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/pNWL1XsbAa5YOUo.png)

## 7.3 消费者组消费策略

* Ranger

  ![image-20220310113619812](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/4buxnBXRIg6iqoK.png)

* RoundRobin

  ![image-20220310113656922](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/O63IuYwPFxClRDv.png)

* Sticky

  尽可能均衡的随机分配

# 8. Kafka日志清除策略

**日志清理的策略**只有**delete**和**compact**两种

* **delete**

  log.cleanup.policy = delete  所有数据启用删除策略

  1) **基于时间：默认打开。**以segment中所有记录中的最大时间戳作为该文件时间戳

     ```properties
     log.retention.hours=168
     ```

  2) **基于大小：默认关闭**。超过设置的所有日志总大小，删除最早的segment。

     ```properties
     #默认log.retention.bytes=-1
     #log.retention.bytes=1073741824
     ```

* **compact**

  log.cleanup.policy = compact  所有数据启用压缩策略

  ![image-20220310002044040](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/IZ3KQBX8c7aWNSM.png)

# 9. Kafka读写速度的高效性的原因

* **顺序写磁盘**

* **页缓存+零拷贝技术**

  ![image-20220310002348120](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/xJzNi7vAtp9uBKP.png)

# 10. Kafka问题优化

## 10.1 服役新节点退役旧节点

可以通过bin/kafka-reassign-partitions.sh脚本服役和退役节点。

## 10.2 指定位置消费

* **指定Offset消费**

```java
kafkaConsumer.seek(topic, 1000);
```

* **指定时间位置消费**

```java
HashMap<TopicPartition, Long> timestampToSearch = new HashMap<>();
timestampToSearch.put(topicPartition, System.currentTimeMillis() - 1 * 24 * 3600 * 1000);
kafkaConsumer.offsetsForTimes(timestampToSearch);
```

## 10.3 数据积压

* **消息生产效率过高**

  增加分区数.并增加消费者数,提高消息吞吐量

  ```shell
  #增加分区数
  bin/kafka-topics.sh --bootstrap-server hadoop102:9092 --alter --topic first --partitions 3
  ```

* **下游处理数据效率不够**

提高下游消费者每次消息拉取的大小和数量

| 参数名称         | 描述                                                         |
| ---------------- | ------------------------------------------------------------ |
| fetch.max.bytes  | 默认Default:	52428800（50 m）。消费者获取服务器端一批消息最大的字节数。如果服务器端一批次的数据大于该值（50m）仍然可以拉取回来这批数据，因此，这不是一个绝对最大值。一批次的大小受message.max.bytes （broker config）or max.message.bytes （topic config）影响。 |
| max.poll.records | 一次poll拉取数据返回消息的最大条数，默认是500条              |

## 10.4 单条日志传输大小限制

对Kafka的**server.properties**

| 参数名称                | 描述                                                         |
| ----------------------- | ------------------------------------------------------------ |
| message.max.bytes       | 默认1m，broker端接收每个批次消息最大值。                     |
| max.request.size        | 默认1m，生产者发往broker每个请求消息最大值。针对topic级别设置消息体的大小。 |
| replica.fetch.max.bytes | 默认1m，副本同步数据，每个批次消息最大值。                   |
| fetch.max.bytes         | 默认Default:	52428800（50 m）。消费者获取服务器端一批消息最大的字节数。如果服务器端一批次的数据大于该值（50m）仍然可以拉取回来这批数据，因此，这不是一个绝对最大值。一批次的大小受message.max.bytes （broker config）or max.message.bytes （topic config）影响。 |

## 10.5 Kafka参数优化

（1）buffer.memory 32m

（2）batch.size：16k

（3）linger.ms默认0 调整 5-100ms

（4）compression.type采用压缩 snappy

（5）消费者端调整fetch.max.bytes大小，默认是50m。

（6）消费者端调整max.poll.records大小，默认是500条。

（7）单条日志大小 message.max.bytes、max.request.size、replica.fetch.max.bytes适当调整2-10m

（8）Kafka堆内存建议每个节点：10g ~ 15g 

```shell
#修改kafka-server-start.sh
if [ "x$KAFKA_HEAP_OPTS" = "x" ]; then
    export KAFKA_HEAP_OPTS="-Xmx10G -Xms10G"
fi
```

（9）增加CPU核数

```properties
num.io.threads = 8  #负责写磁盘的线程数，整个参数值要占总核数的50%。  12
num.replica.fetchers = 1 #副本拉取线程数，这个参数占总核数的50%的1/3。  4 
num.network.threads = 3  #数据传输线程数，这个参数占总核数的50%的2/3。 8
```




（10）日志保存时间log.retention.hours 72 #3天

（11）副本数  调整为2

# 11. Kafka参数列表

## 11.1 生产者参数

| 参数名称                                | 描述                                                         |
| --------------------------------------- | ------------------------------------------------------------ |
| acks                                    | acks=0：生产者在写入消息之前不会等待任何来自服务器的响应，容易丢消息，但是吞吐量高。acks=1：只要集群的首领节点收到消息，生产者会收到来自服务器的成功响应。acks=all / -1：只有当所有参与复制的节点都收到消息，生产者才会收到一个来自服务器的成功响应。 |
| buffer.memory                           | 设置生产者内存缓冲区的大小，生产者用它缓冲要发送到服务器的消息。默认32M |
| max.block.ms                            | 当生产者的发送缓冲区已满，或者没有可用的元数据时，这些方法就会阻塞。在阻塞时间达到max.block.ms时，生产者会抛出超时异常。 |
| batch.size                              | 定义单个ProducerBatch的最大Bytes                             |
| retries                                 | 指定生产者可以重发消息的次数。                               |
| receive.buffer.bytes和send.buffer.bytes | receive.buffer.bytes和send.buffer.bytes:指定TCP socket接受和发送数据包的缓存区大小。如果它们被设置为-1，则使用操作系统的默认值。如果生产者或消费者处在不同的数据中心，那么可以适当增大这些值，因为跨数据中心的网络一般都有比较高的延迟和比较低的带宽。 |
| linger.ms                               | 指定了生产者在发送批次前等待更多消息加入批次的时间。         |

## 11.2 Broker参数

| 参数名称                                | 描述                                                         |
| --------------------------------------- | ------------------------------------------------------------ |
| replica.lag.time.max.ms                 | ISR中，如果Follower长时间未向Leader发送通信请求或同步数据，则该Follower将被踢出ISR。该时间阈值，默认30s。 |
| auto.leader.rebalance.enable            | 默认是true。 自动Leader Partition 平衡。                     |
| leader.imbalance.per.broker.percentage  | 默认是10%。每个broker允许的不平衡的leader的比率。如果每个broker超过了这个值，控制器会触发leader的平衡。 |
| leader.imbalance.check.interval.seconds | 默认值300秒。检查leader负载是否平衡的间隔时间。              |
| log.segment.bytes                       | Kafka中log日志是分成一块块存储的，此配置是指log日志划分 成块的大小，默认值1G。 |
| log.index.interval.bytes                | 默认4kb，kafka里面每当写入了4kb大小的日志（.log），然后就往index文件里面记录一个索引。 |
| log.retention.hours                     | Kafka中数据保存的时间，默认7天。                             |
| log.retention.minutes                   | Kafka中数据保存的时间，分钟级别，默认关闭。                  |
| log.retention.ms                        | Kafka中数据保存的时间，毫秒级别，默认关闭。                  |
| log.retention.check.interval.ms         | 检查数据是否保存超时的间隔，默认是5分钟。                    |
| log.retention.bytes                     | 默认等于-1，表示无穷大。超过设置的所有日志总大小，删除最早的segment。 |
| log.cleanup.policy                      | 默认是delete，表示所有数据启用删除策略；如果设置值为compact，表示所有数据启用压缩策略。 |
| num.io.threads                          | 默认是8。负责写磁盘的线程数。整个参数值要占总核数的50%。     |
| num.replica.fetchers                    | 副本拉取线程数，这个参数占总核数的50%的1/3                   |
| num.network.threads                     | 默认是3。数据传输线程数，这个参数占总核数的50%的2/3 。       |
| log.flush.interval.messages             | 强制页缓存刷写到磁盘的条数，默认是long的最大值，9223372036854775807。一般不建议修改，交给系统自己管理。 |
| log.flush.interval.ms                   | 每隔多久，刷数据到磁盘，默认是null。一般不建议修改，交给系统自己管理。 |

## 11.3 消费者参数

| 参数名称                             | 描述                                                         |
| ------------------------------------ | ------------------------------------------------------------ |
| bootstrap.servers                    | 向Kafka集群建立初始连接用到的host/port列表。                 |
| key.deserializer和value.deserializer | 指定接收消息的key和value的反序列化类型。一定要写全类名。     |
| group.id                             | 标记消费者所属的消费者组。                                   |
| enable.auto.commit                   | 默认值为true，消费者会自动周期性地向服务器提交偏移量。       |
| auto.commit.interval.ms              | 如果设置了 enable.auto.commit 的值为true， 则该值定义了消费者偏移量向Kafka提交的频率，默认5s。 |
| auto.offset.reset                    | 当Kafka中没有初始偏移量或当前偏移量在服务器中不存在（如，数据被删除了），该如何处理？ earliest：自动重置偏移量到最早的偏移量。 latest：默认，自动重置偏移量为最新的偏移量。 none：如果消费组原来的（previous）偏移量不存在，则向消费者抛异常。 anything：向消费者抛异常。 |
| offsets.topic.num.partitions         | __consumer_offsets的分区数，默认是50个分区。                 |
| heartbeat.interval.ms                | Kafka消费者和coordinator之间的心跳时间，默认3s。该条目的值必须小于 session.timeout.ms ，也不应该高于 session.timeout.ms 的1/3。 |
| session.timeout.ms                   | Kafka消费者和coordinator之间连接超时时间，默认45s。超过该值，该消费者被移除，消费者组执行再平衡。 |
| max.poll.interval.ms                 | 消费者处理消息的最大时长，默认是5分钟。超过该值，该消费者被移除，消费者组执行再平衡。 |
| fetch.min.bytes                      | 默认1个字节。消费者获取服务器端一批消息最小的字节数。        |
| fetch.max.wait.ms                    | 默认500ms。如果没有从服务器端获取到一批数据的最小字节数。该时间到，仍然会返回数据。 |
| fetch.max.bytes                      | 默认Default:	52428800（50 m）。消费者获取服务器端一批消息最大的字节数。如果服务器端一批次的数据大于该值（50m）仍然可以拉取回来这批数据，因此，这不是一个绝对最大值。一批次的大小受message.max.bytes （broker config）or max.message.bytes （topic config）影响。 |
| max.poll.records                     | 一次poll拉取数据返回消息的最大条数，默认是500条。            |

# 12.Kafka常用命令

## 12.1 查询kafka当前Offset值

```shell
kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list xxx:xxx --topic xxx --time -1
```

## 12.2 Kafka压测

```shell
# producer 压测
bin/kafka-producer-perf-test.sh --topic test --record-size 100 --num-records 100000 --throughput -1 --producer-props bootstrap.servers=hadoop100:9092,hadoop102:9092,hadoop101:9092
#record-size：一条信息有多大，单位字节
#num-records：总共发送多少条信息
#throughput：每秒多少条信息，设置成-1，表示不限流，可测生产者最大吞吐量

# consumer 压测
bin/kafka-consumer-perf-test.sh --broker-list hadoop100:9092 --topic test --fetch-size 10000 -messages 10000000 --threads 1
#broker-list：节点地址
#topic：指定topic名称
#fetch-size：指定每个fetch的数据大小
#messages：总共要消费的消息个数
```

