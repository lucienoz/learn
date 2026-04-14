# 1.Spark常用端口号

| App                      | 端口  |
| ------------------------ | ----- |
| Spark-shell              | 4040  |
| spark-master内部通信端口 | 7077  |
| spark master web         | 8080  |
| spark历史服务器          | 18080 |
| Hadoop Yarn              | 8088  |

# 2. Spark 核心模块

* Spark Core

  Spark Core中提供了Spark**最基础与最核心的功能**，Spark其他的功能如：Spark SQL，Spark Streaming，GraphX, MLlib都是在Spark Core的基础上进行扩展的
* Spark Sql

  Spark SQL是Spark用来操作结构化数据的组件。通过Spark SQL，用户可以使用SQL或者Apache Hive版本的SQL方言（HQL）来查询数据。SparkSql底层使用的是DataFrame,Hive  on Spark 使用的RDD
* Spark Streaming

  Spark Streaming是Spark平台上针对实时数据进行流式计算的组件，提供了丰富的处理数据流的API。

  micro-batch
* Spark MLlib

  及其学习扩展包
* Spark GraphX

  为spark图计算提供框架和算法库

![image-20220226122013880](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/JokyHUd2cv3Iu1L.png)

# 3. Spark运行模式

## 3.1 Local模式

   用于spark应用本地运行,主要用于本地演示、教学

```bash
  bin/spark-submit \
  --class org.apache.spark.examples.SparkPi \
  --master local[2] \
  ./examples/jars/spark-examples_2.12-3.0.0.jar \
  10
```

## 3.2 Standalone模式:在Hadoop1.x时yarn未分离出Hadoop,spark通过standalone进行应用调度

```bash
  bin/spark-submit \
  --class org.apache.spark.examples.SparkPi \
  --master spark://linux1:7077 \
  ./examples/jars/spark-examples_2.12-3.0.0.jar \
  10
```

* Standalone Cluster模式

  ![image-20220226124309923](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/VUcA7kSfPN3KR82.png)
* Standalone Client模式

  ![image-20220226124406790](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/NraitTBv8bnew6R.png)

## 3.3 Yarn模式

通过yarn模式进行调度

* cluster模式:spark-submit与Driver端不在同一节点,由Yarn进行分配

  ```shell
  bin/spark-submit \
  --class org.apache.spark.examples.SparkPi \
  --master yarn \
  --deploy-mode cluster \
  ./examples/jars/spark-examples_2.12-3.0.0.jar \
  10
  ```

  ![Spark on Yarn调度执行图.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/bLGClHQWyVEB7ao.png)
* Client模式:spark-submit与Driver端在统一节点

  ```shell
  bin/spark-submit \
  --class org.apache.spark.examples.SparkPi \
  --master yarn \
  --deploy-mode cluster \
  ./examples/jars/spark-examples_2.12-3.0.0.jar \
  10
  ```

![Spark on Yarn调度执行图.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/akKtfYX1SwjOvM2.png)

## 3.4 K8S

## 3.5 Mesos

## 3.6 提交参数说明

| 参数                     | 解释                                                                                                                                   | 可选值举例                                |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| --class                  | Spark程序中包含主函数的类                                                                                                              |                                           |
| --master                 | Spark程序运行的模式(环境)                                                                                                              | 模式：local[*]、spark://linux1:7077、Yarn |
| --executor-memory 1G     | 指定每个executor可用内存为1G                                                                                                           | 符合集群内存配置即可，具体情况具体分析。  |
| --total-executor-cores 2 | 指定所有executor使用的cpu核数为2个                                                                                                     |                                           |
| --executor-cores         | 指定每个executor使用的cpu核数                                                                                                          |                                           |
| application-jar          | 打包好的应用jar，包含依赖。这个URL在集群中全局可见。 比如hdfs:// 共享存储系统，如果是file:// path，那么所有的节点的path都包含同样的jar |                                           |
| application-arguments    | 传给main()方法的参数                                                                                                                   |                                           |

# 4. App、Job、Stage、Task的划分

* App = SparkContext个数
* Job = 行动算子的个数

**以下计算只考虑单Job的spark任务,多Job的要相应的乘于Job数 : **

* Stage=宽依赖 + 1
* Task = 将所有Stage最后一个的RDD的分区数相加

# 5. Spark 内存模型

![Spark内存模型.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/edzqIRtX5V3wmha.png)

# 6. SparkRDD算子

## 6.1 RDD转换算子

* map
* mapPartitions (按分区批量进行加工数据,效率高,但占用内存较高)
* mapPartitionsWithIndex (可以获得当前Partition的索引)
* flatMap (将数据转换成List,再将List进行扁平化)
* glom (将分区的数据转换成内存相同类型的内存数组)
* groupBy (将数据按照key进行分组得到RDD(K,Iterable[T])的RDD)
* filter (用作过滤)
* samlpe (从数据集中抽取数据)

  ```scala
  val dataRDD = sparkContext.makeRDD(List(1,2,3,4),1)
  // 抽取数据不放回（伯努利算法）
  // 伯努利算法：又叫0、1分布。例如扔硬币，要么正面，要么反面。
  // 具体实现：根据种子和随机算法算出一个数和第二个参数设置几率比较，小于第二个参数要，大于不要
  // 第一个参数：抽取的数据是否放回，false：不放回
  // 第二个参数：抽取的几率，范围在[0,1]之间,0：全不取；1：全取；
  // 第三个参数：随机数种子
  val dataRDD1 = dataRDD.sample(false, 0.5)
  // 抽取数据放回（泊松算法）
  // 第一个参数：抽取的数据是否放回，true：放回；false：不放回
  // 第二个参数：重复数据的几率，范围大于等于0.表示每一个元素被期望抽取到的次数
  // 第三个参数：随机数种子
  val dataRDD2 = dataRDD.sample(true, 2)
  ```
* distinct 将数据集中的数据进行去重
* coalesce 缩减分区
* repartition 扩大分区,有shuffle过程
* sortBy 排序,存在shuffle过程
* intersection 求交集
* union 并集
* subtract 减集 主RDD - 副RDD
* zip 两个RDD以键值对的形式进行组合
* partitionBy 按key进行重新分区. 默认使用HashPartitioner分区器
* reduceByKey 按照key进行聚合,**存在预聚合的功能,能减少shuffle文件的大小**
* groupByKey 按照Key对value进行分组
* aggregateByKey 根据不同规则,进行分区内计算,在进行分区间计算

```scala
val dataRDD1 =
    sparkContext.makeRDD(List(("a",1),("b",2),("c",3)))
val dataRDD2 =
    dataRDD1.aggregateByKey(0)(_+_,_+_)
```

```scala
// TODO : 取出每个分区内相同key的最大值然后分区间相加
// aggregateByKey算子是函数柯里化，存在两个参数列表
// 1. 第一个参数列表中的参数表示初始值
// 2. 第二个参数列表中含有两个参数
//    2.1 第一个参数表示分区内的计算规则
//    2.2 第二个参数表示分区间的计算规则
val rdd =
    sc.makeRDD(List(
        ("a",1),("a",2),("c",3),
        ("b",4),("c",5),("c",6)
    ),2)
// 0:("a",1),("a",2),("c",3) => (a,10)(c,10)
//                           => (a,10)(b,10)(c,20)
// 1:("b",4),("c",5),("c",6) => (b,10)(c,10)
val resultRDD =
    rdd.aggregateByKey(10)(
        (x, y) => math.max(x,y),
        (x, y) => x + y
    )
resultRDD.collect().foreach(println)
```

* foldByKey 当分区内的计算规则和分区间的计算规则相同时,aggregateByKey可以简化为foldByKey
* combineByKey 对key-value算子进行聚合,但允许用户输入类型与返回类型不一致
* sortByKey 按照key进行进行排序,key必须实现Ordered接口
* join 根据key进行关联
* leftOuterJoin 左外连接
* cogroup 输入key-value,key-word 返回 (key,iter[value],iter[word])

## 6.2 RDD行动算子

* reduce 先进行分区内聚合,在进行分区间聚合
* collect 将结果数据收集到Driver端
* count 返回RDD中元素的个数
* first 返回RDD第一个元素
* take 获取RDD前几个元素
* takeOrdered 对元素排序后取前几个元素
* aggregate 分区内的数据先跟初始值进行分区内聚合,分区间数据在跟初始值进行集合

  ```scala
  val rdd: RDD[Int] = sc.makeRDD(List(1, 2, 3, 4), 8)

  // 将该RDD所有元素相加得到结果
  //val result: Int = rdd.aggregate(0)(_ + _, _ + _)
  val result: Int = rdd.aggregate(10)(_ + _, _ + _)
  ```
* fold 当分区内和分区间的聚合逻辑相同时aggregate简化为fold
* countByKey 统计每个key的个数
* save相关算子 将结果保存到不同格式的文件中

  ```scala
  // 保存成Text文件
  rdd.saveAsTextFile("output")
  // 序列化成对象保存到文件
  rdd.saveAsObjectFile("output1")
  // 保存成Sequencefile文件
  rdd.map((_,1)).saveAsSequenceFile("output2")
  ```
* foreach 遍历RDD中的每一个元素,调用指定函数

## 6.3 Driver端执行的算子

* 转换算子

  transform
* 行动算子

  foreachRDD

# 7. Spark 分区个数计算

* SparkRDD内存分区

  默认使用TotalCores作为分区数量

  $分区数=字节个数/TotalCores$
* SparkRDD文件分区

    当使用textfile(文件),未指定最小分区数时,$默认最小分区数$$minPartitions=min(totalcores,2)$

    当使用textfile(文件,minPartition)时:

    计算goalsize,根据录入的minPartition计算目标切片的大小:$goalsize=\dfrac{文件totalsize}{minPartitions}$

    计算minsize,在默认情况下$minszie=1byte$

    计算realsize,$realsize=Max(minsize,Min(goalsize,blocksize))$

    计算切片数:

    $\dfrac{剩余文件大小}{realsize} > 1.1  \dashrightarrow$  继续切

    $\dfrac{剩余文件大小}{realsize}  \leq 1.1  \dashrightarrow$  切分完成

* SparkRDD分区策略

  * Hash分区,可能导致分区数据分布不均
  * Ranger分区,RDD中的key必须可排序
  * 自定义分区
* SparkSQL 的suffle时的分区数默认为200个,可由下面参数进行修改

  ```bash
  --conf spark.sql.shuffle.partitions 200
  ```

# 8. Spark Shuffle

* Spark最初版本HashShuffle
* Spark0.8.1版本以后优化后的HashShuffle
* Spark1.1版本加入SortShuffle，默认是HashShuffle
* Spark1.2版本默认是SortShuffle，但是可配置HashShuffle
* Spark2.0版本删除HashShuffle只有SortShuffle

  ## 8.1 HashShuffle


  * 未优化的HashShuffle

    Task $\dashrightarrow$ Buffer(分区并排序) $\dashrightarrow$ 本地(大量小文件) $\dashrightarrow$ 合并溢写HDFS $\dashrightarrow$ ReduceTask

    ![image-20220228120040612](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/dNa7SvF53ljGJXZ.png)
  * 优化的HashShuffle

    Task $\dashrightarrow$ Buffer(分区并排序,并合并部分数据) $\dashrightarrow$ HDFS $\dashrightarrow$ ReduceTask

    设置spark.shuffle.consolidateFiles=true开启,优化后的HashShuffle

    ![image-20220228120120373](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/luwsCV385kxpfFa.png)

  ## 8.2 SortShuffle

  Task $\dashrightarrow$ buffer(排序后,每10000条溢写一次,一次溢写一个文件) $\dashrightarrow$ 本地(大量小文件)$\dashrightarrow$ 本地合并小文件到一个文件中(排序,通过Index区别各个分区)$\dashrightarrow$HDFS(一个文件)$\dashrightarrow$ReduceTask

  ![image-20220228120142316](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/T537JGgajr8NqzK.png)

  ## 8.3 bypassShuffle

  Task $\dashrightarrow$ buffer(每10000条溢写一次,一次溢写一个文件) $\dashrightarrow$ 本地(大量小文件)$\dashrightarrow$ 本地合并小文件到一个文件中(通过Index区别各个分区)$\dashrightarrow$HDFS(一个文件)$\dashrightarrow$ReduceTask

  ![image-20220228120213308](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/5ke7IAiMPHE86GB.png)

# 9. Spark序列化

* Spark RDD 序列化,默认为Java序列化
* Spark DataFrame,默认为Kryo序列化
* Spark DataSet,默认为Kryo序列化

# 10. Spark作业提交

```shell
spark-submit \
  --master local[5]  \
  --driver-cores 2   \ #driver使用内核数，默认为1
  --driver-memory 8g \ # driver内存大小，默认512M
  --executor-cores 4 \ #每个executor使用的内核数，默认为1，官方建议2-5个，我们企业是4个
  --num-executors 10 \ #启动executors的数量，默认为2
  --executor-memory 8g \ #executor内存大小，默认1G
  --class PackageName.ClassName XXXX.jar \ 
  --name "Spark Job Name" \
  InputPath      \
  OutputPath
```

# 11. Spark缓存与检查点

## 11.1 cache的类型

DataFrame的cache默认采用 MEMORY_AND_DISK

RDD 的cache默认方式采用MEMORY_ONLY

## 11.2 释放缓存和缓存

缓存：(1)dataFrame.cache  (2)sparkSession.catalog.cacheTable(“tableName”)

释放缓存：(1)dataFrame.unpersist  (2)sparkSession.catalog.uncacheTable(“tableName”)

## 11.3 缓存与检查点的区别

1）Cache缓存只是将数据保存起来，不切断血缘依赖。Checkpoint检查点切断血缘依赖。

2）Cache缓存的数据通常存储在磁盘、内存等地方，可靠性低。**Checkpoint的数据通常存储在HDFS**等容错、高可用的文件系统，可靠性高。

3）建议对**checkpoint()的RDD**使用Cache缓存，这样**checkpoint的job**只需从Cache缓存中读取数据即可，否则需要再从头计算一次RDD。

# 12. Spark调优

## 12.1 Map个数多导致后续操作比较慢

这里举个例子。比如我们有几百个文件，会有几百个map出现，读取之后进行join操作，会非常的慢。这个时候我们可以进行coalesce操作，比如240个map，我们合成60个map，也就是窄依赖。这样再shuffle，过程产生的文件数会大大减少。提高join的时间性能。

## 12.2 调整Spark Sql Shuffle默认并行度

参数spark.sql.shuffle.partitions 决定 默认并行度200

## 12.3 控制Spark reduce缓存 调优shuffle

spark.reducer.maxSizeInFilght  此参数为reduce task能够拉取多少数据量的一个参数默认48MB，当集群资源足够时，增大此参数可减少reduce拉取数据量的次数，从而达到优化shuffle的效果，一般调大为96MB,，资源够大可继续往上调。

spark.shuffle.file.buffer  此参数为每个shuffle文件输出流的内存缓冲区大小，调大此参数可以减少在创建shuffle文件时进行磁盘搜索和系统调用的次数，默认参数为32k 一般调大为64k。

## 12.4 Spark Streaming精准一次消费

1. 手动维护偏移量
2. 处理完业务数据后，再进行提交偏移量操作

极端情况下，如在提交偏移量时断网或停电会造成spark程序第二次启动时重复消费问题，所以在涉及到金额或精确性非常高的场景会使用事务保证精准一次消费

## 12.5 Spark Streaming控制每秒消费数据的速度

通过spark.streaming.kafka.maxRatePerPartition参数来设置Spark Streaming从kafka分区每秒拉取的条数

## 12.6 Spark Streaming背压机制

把spark.streaming.backpressure.enabled 参数设置为ture，开启背压机制后Spark Streaming会根据延迟动态去kafka消费数据，上限由spark.streaming.kafka.maxRatePerPartition参数控制，所以两个参数一般会一起使用。

## 12.7 Spark Streaming一个stage耗时

Spark Streaming stage耗时由最慢的task决定，所以数据倾斜时某个task运行慢会导致整个Spark Streaming都运行非常慢。

## 12.8 Spark Streaming默认分区个数

Spark Streaming默认分区个数与所对接的kafka topic分区个数一致，Spark Streaming里一般不会使用repartition算子增大分区，因为repartition会进行shuffle增加耗时。

## 12.9 SparkStreaming有哪几种方式消费Kafka中的数据

* Receiver的方式

  Consumer API $\dashrightarrow$ Spark Executor内存,数据量暴增时大量的batch堆积,易造成OOM
* Direct的方式

  这种新的不基于Receiver的直接方式，是在Spark 1.3中引入的，从而能够确保更加健壮的机制。替代掉使用Receiver来接收数据后，这种方式会周期性地查询Kafka，来获得每个topic+partition的最新的offset，从而定义每个batch的offset的范围。当处理数据的job启动时，就会使用Kafka的简单consumer api来获取Kafka指定offset范围的数据。

# 13. Spark中的数据倾斜

## 13.1 Spark中的数据倾斜表现

Spark中的数据倾斜，包括Spark Streaming和Spark Sql，表现主要有下面几种：

* Executor lost(Executor失去连接)，OOM，Shuffle过程出错；
* Driver OOM；
* 单个Executor执行时间特别久，整体任务卡在某个阶段不能结束；

  查看Yarn Web UI:hadoop131:8088,找到集体任务,查看总执行状态图,如果Executor长时间未结束,则可能改Executor某些Task可能出现数据倾斜.

  ![image-20220301164654291](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/ajt4KiLAhQMr6Ou.png)

  具体Executor中的MapTask的shuffle写入数据量

  ![image-20220301172340180](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/mEQalTfXd3AkiUW.png)

  具体Executor中的ReduceTask的shuffle读取数据

  ![image-20220301172116968](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/xDU8iOKmSntbGZv.png)
* 正常运行的任务突然失败(之间跑的没问题,忽然出现问题)

## 13.2 Spark中的数据倾斜的原因

1. key分布不均
2. 表字段设置不对使用0或其他代替null
3. 业务数据激增

   比如订单场景，我们在某一天在北京和上海两个城市多了强力的推广，结果可能是这两个城市的订单量增长了10000%，其余城市的数据量不变。

   然后我们要统计不同城市的订单情况，这样，一做group操作，可能直接就数据倾斜了。

## 13.3 Spark中解决数据倾斜的方法

* 定位导致数据倾斜代码

Spark数据倾斜只会发生在shuffle过程中。

这里给大家罗列一些常用的并且可能会触发shuffle操作的算子：distinct、groupByKey、reduceByKey、aggregateByKey、join、cogroup、repartition等。

出现数据倾斜时，可能就是你的代码中使用了这些算子中的某一个所导致的。

* **两阶段聚合(局部聚合+全局聚合) 分步骤聚合**

  第一阶段:job1 将key进行打散,例如前端拼上随机数 1_key --> .keyBy(1_key)

      reduceByKey() 进行预聚合

  第二阶段:job2 将key的前缀去掉在进行keyBy(_.split("\_")(1))

      reduceByKey() 进行聚合

  * 优点: 能大范围解决数据倾斜的问题
  * 缺点: 不适用于join,导致的数据倾斜
* **想办法将Reduce Join 转换为Map Join**

  第一步:将小表数据进行读取再通过collect()将数据汇总到Driver端,在通过Broadcast将小表数据进行广播变量进行广播

  第二步:将大表数据通过map与广播变量进行关联,避免shuffle,从而避免数据倾斜

  * 优点: 能够避免数据倾斜,因根本没有shuffle,适用小表Join大表
  * 缺点:适用小表Join大表,但不适用于两张大表之间的Join
* **两张大表关联,数据倾斜,部分Key数据倾斜,将倾斜key固定范围随机打散Join上对应key的固定范围扩展**

  第一步: 对数据进行采样,使用sample算子,进行处理

  第二步: 将导致数据倾斜的key,按照一个范围进行随机数拼接打散 .keyBy(randInt(9)+“_”+key)

  第三步: 将另一张表的中那些数据倾斜key按照随机范围(1-9)进行扩展

  ```scala
  for (key <- iter){
      for (i <- 1 to 9) {
     	    i+"_"+key
  		}
  }  

  ```

  第四步: 将两张表的数据进行关联

  ![spark大表join大表数据倾斜.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/EV2Opz6hwQiL3Ke.png)

  * 优点:解决大表join大表数据倾斜问题,通过将某张表的数据倾斜key打散join扩容表从而将数据倾斜的key打散到多个Task进行处理.
  * 缺点:无法解决大表Join大表都存在数据倾斜的问题,并且扩大问题.
* **两张大表关联,多个key放入同一个Task中,通过每一个key拼上一个数字,再对另一张表进行n扩容/或者也拼上一个对应的数字,在进行关联**

  方案一: 第一张表key拼接随机数字,第二张表每一条进行n(随机数范围)扩容,再进行关联

  方案二: 根据数据倾斜key维护key和索引的广播变量,第一张表key拼接对应的数字索引,第二张表key拼接对应的数字索引,再进行关联

# 14. Spark-Streaming问题及解决

## 14.1.spark-streaming Kafka第一次运行不丢数据

设置kafka参数 auto.offset.reset 参数设置成earliest 从最初始偏移量开始消费数据

## 14.2 Spark Streaming精准一次消费

手动维护偏移量,sink实现幂等性或事务,等流程完成后提交偏移量

## 14.3 Spark Streaming控制每秒消费数据的速度

通过spark.streaming.kafka.maxRatePerPartition参数来设置Spark Streaming从kafka分区每秒拉取的条数

## 14.4 Spark Streaming背压机制

把spark.streaming.backpressure.enabled 参数设置为ture，

开启背压机制后Spark Streaming会根据延迟动态去kafka消费数据，

上限由spark.streaming.kafka.maxRatePerPartition参数控制，

所以两个参数一般会一起使用。

## 14.5 Spark Streaming一个stage耗时

Spark Streaming stage耗时由最慢的task决定，所以数据倾斜时某个task运行慢会导致整个Spark Streaming都运行非常慢。

### 14.6 Spark Streaming优雅关闭

把spark.streaming.stopGracefullyOnShutdown参数设置成ture，Spark会在JVM关闭时正常关闭StreamingContext，而不是立马关闭

```bash
yarn application -kill   后面跟 applicationid
```

## 14.7 Spark Streaming默认分区个数

Spark Streaming默认分区个数与所对接的kafka topic分区个数一致，

Spark Streaming里一般不会使用repartition算子增大分区，因为repartition会进行shuffle增加耗时。
