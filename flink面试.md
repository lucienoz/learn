一、Flink

# 基本原理、重点难点

## 1、基本架构

分布式计算引擎、流式、有状态、事件驱动的
Client：进程
JobManager：进程
TaskManager：进程

![image-20211210112809422](image-20211210112809422.png)

## 2、谈谈你对slot的理解？

1）资源的基本单位： 隔离内存， 不隔离CPU
2）可以共享的：
    slot共享组：
        不指定，默认都是"default"组下面的，所有可以共享
        某个算子计算较复杂，不想共享： 算子.slotSharingGroup("组名") =》 不同组不会共享同一个slot

spark的excutor中的core： task也是运行在上面，它是隔离的cpu资源，不隔离内存

## 3、并行度

配置文件 < 提交参数 < env全局指定 < 算子单独指定

## 4、Graph

​                    在哪里生成       传给谁
StreamGraph         Client           Client
JobGraph            Client           JobManager
ExecutionGraph      JobManager       
物理执行图

## 5、Flink与Spark Streaming的区别？

​                Flink               SparkStreaming
计算模型        流式                微批次
窗口            更多、更灵活        没那么多，没那么灵活
状态            有状态的             updatestatebykey
时间语义        三种                处理时间
watermark       有                  没有
流式SQL         支持                没有

## 6、谈谈你对watermark的理解？

来源：google的论文，《Streaming 102》、《超越批处理的世界-the dataflow model》
1）逻辑时钟-用来表示事件时间的进展
2）用来解决乱序的问题
3）单调不减的
4）特殊的时间戳，插入到流里面，向下游传播
5）触发窗口、定时器等计算
6）Flink认为，小于wm的应该都处理过了，如果还有，称为迟到数据

传递
    一对多：广播
    多对一：取最小
    多对多：复杂的问题简单化，拆分来看。
    
生成的分类：
    周期性：官方提供的API默认就是周期的，默认周期是200ms
    间歇性：
    
生成逻辑：
    watermark=maxTimestamp - outOfOrdernessMillis - 1ms
    升序的api，就是传了一个0ms的乱序时间，底层同一个

## 7、Flink怎么处理乱序、迟到的数据？

1）是用watermark，设定一个乱序程度
2）窗口允许迟到
3）侧输出流

## 8、flink的join有几种？ intervaljoin的底层实现是什么？ join不上的怎么办？

API：
    window join 
    interval join 
SQL： 
    regular join ：
    interval join 
    temporal join
    lookup join
    
interval join 的底层实现：
    底层还是调用的connect+keyby
    核心逻辑：
        两条流都初始化了一个Map类型的状态，key=时间戳，value=List（数据）
        判断当前来的数据是否迟到，如果迟到，直接return，不处理
        不管哪条流的数据来了，都会去对方的Map状态里遍历，看能不能匹配上
        如果匹配上，就会一起发送给join方法
        通过注册定时器的方式，超过作用范围，就会清理状态里对应的数据

join不上的数据也想要，怎么办？
    intervaljoin 只能取到join上的数据，类似sql里的inner join
    如果需要join不上的数据，就不要用interval join：
        api： coGroup+connect
        sql： left join  、 right join
        

## 9、keyby的实现原理

​    两次hash 
​        第一次hash =》 key.hashcode() => hash1 
​        第二次hash =>  murmurhash(hash1) => hash2
​        

计算数据如何发放下游的分区：
    hash2 * 下游算子的并行度 / 最大并行度(默认128)
    
分区、分组、分流？
    分区：物理资源，也就是算子的一个并行实例
    分组：逻辑上的划分
    分流：侧输出流来分流

## 10、为所有的operators去设置UID（偏门）

```
这个Uid的作用其实就是为检查点恢复数据的时候检查点保存的信息和operators的状态之间做的一映射，能后在检查点进行恢复的时候，通过uid快速定位到对应的的operators，默认情况下uid是通过遍历JobGraph并hash特定operators属性来生成运算符uid。尽管对于使用者来说很方便，但是他也非常的脆弱，因为对于JobGraph的更改会导致新的UUID，为了建立稳定的映射时，我们必须setUid提供稳定的uid。
```

Flink将operators state映射到operators时，使用的是uid，这对于savepoint至关重要。默认情况下，uid是通过遍历JobGraph并hash特定operators属性来生成运算符uid。尽管对于使用者来说很方便，但是他也非常的脆弱，因为对于JobGraph的更改会导致新的UUID，为了建立稳定的映射时，我们必须setUid提供稳定的uid。

# 生产问题

## 11、你们Flink是基于什么模式部署的？ flink的集群规模多大？

Standalone ： flink自己管资源
Yarn ： yarn管资源
    session 
    per-job ：主要用这个
    application
K8S
Mesos

yarn的per-job和session能不能同时存在？
    能，对于yarn，只是一个application
    
flink的集群规模多大？
    基于yarn部署的， 确定了并行度、每个TaskManager的slot数 
        =》 动态申请TaskManager
    理论上，只要是yarn的节点，都可以被使用，具体多少，指定2个参数后，由yarn决定
    

## 12、你们资源怎么给的？

内存
    JobManager：一般2G够了
    TaskManager： 
        确定单个TM的slot数 =》 单个TM的slot数：容器 = 1：1 或 2：1（没有很多计算逻辑，etl） 
        比如，4个slot ==》 建议每个slot能有1~2G内存 
                      ==》 单个TM给4~8G
        特定的任务 ===》 存储了很大的状态，比如20G、 单个TM可能要大于20G

并行度
    粗略设置：全局设置为 kafka的分区数
    精细设置：
        source： kafka，等于分区数 
        transform： 如果计算复杂，建议给 2的n次方 ==》 8、16
        sink： kafka，等于分区数
        
所以估算平均一个job需要占用的内存：
    老大2G
    小弟： 每个TM给4个slot，平均并行度是8，需要2小弟，每个小弟给4G ====》 8G 
    所以，平均需要10G
    

## 13、窗口

分类：
    时间： 滚动、滑动、会话 
    条数： 滚动、滑动
    
四个组成：
    窗口分配器
    触发器
    驱逐器
    计算函数
    
窗口是怎么划分的？
    start=ts - （ts - offset + windowsize）% windowsize =》 时间戳向下取整
    end= start + windowsize

offset，它如果我们没有设置就默认为0。它本身是用来指定时间的时区的。如何在代码中添加这个offset呢：.window() 方法中传入SlidingEventTimeWindows.of（）  第三个参数就是offset。
.window(SlidingEventTimeWindows.of(Time.seconds(15),Time.seconds(5),Time.hours(-8)))

窗口为什么是左闭右开？
    maxTs=end - 1ms

窗口是何时触发输出？
    时间进展 大于等于 窗口的最大时间戳
    时间进展 >= maxTs

窗口的生命周期？
    创建：属于本窗口的第一条数据来的时候，new的窗口对象，放到一个单例集合里
    销毁：时间进展 达到了 窗口的最大时间戳 + 允许迟到的时间
          时间进展 >= maxTs + allowedLateness
          

## 14、Flink是怎么保证端到端的一致性？（重点）

source端： 可重发
flink： 依赖于checkpoint机制 -》 Chandy-Lamport算法
sink端：幂等性、事务性（2pc）

介绍checkpoint原理、流程

barrier对齐： 等待上游所有实例，将同一编号的barrier都传递到了，才会触发自己的备份
    精准一次： 先到的barrier，后面的数据，缓存在缓冲区，不处理
    至少一次： 先到的barrier，后面的数据，不缓存，接着处理

企业怎么选：
    如果是准确性要求非常高的，比如与钱相关的，设置为精准一次
    如果是对准确性要求不高，对性能有要求，可以设置为 至少一次
    

## 15、savepoint与checkpoint区别，使用场景？

他们算法都一样
savepoint是手动的、checkpoint是自动的
升级代码、升级框架

命令：  
    触发savepoint： 
        flink savepoint 指定jobid hdfs路径
        flink cancel -s 指定jobid hdfs路径 =》手动取消作业的同时，进行保存点的执行
    从savepoint恢复：
        flink run -s HDFS路径
        

## 16、你们flink的checkpoint是怎么使用的？

ck间隔： 建议一般 3~10分钟，（注意，写入kafka用了2pc，导致延迟）
语义级别： 精准一次、至少一次
超时时间： 一般参考间隔，3分钟
失败次数： 一般5次
最小等待间隔：参考间隔，3分钟
保留checkpint：

重启策略：
    固定延迟重启：重启次数、重启的间隔
    故障率重启：在时间范围内的重启次数、重启间隔、重启的时间范围
    
企业怎么选？
    默认固定延迟重启，建议故障率更好

### 扩展：flink的Checkpoint和Spark的Checkpoint

## 17、有没有遇到反压？怎么发现的反压？怎么解决的？（重点，必问）

背压原理：算子的前后都有一个输入输出缓冲区，如果某个计算任务的计算能力不足，会导致缓冲区的任务来不及计算，

这个任务的输入缓冲区发生积压，这个会一步一步往上游影响，最终的现象是，数据流缓慢或静止。但是下游依然在计算。

1）现象
     ck失败，数据无法流动，超过了check设置的超时时间
     计算结果延迟，一直出不来
2）定位
    禁用操作链
    webui -> BackProssure：

​		看Backpressure status是不是high

​		先全局禁用掉操作链，然后找到第一个为ok的算子，一般就是性能瓶颈所在

​		或者是网络IO的问题，数据传不过去

​    metrics：
​        buffers.inPoolUsage 为1  输入缓冲区的使用率（可能就是罪魁祸首）
​        buffers.outPoolUsage 为0  输出缓冲区的使用率
3）可能的原因
​    资源不合理： 内存、并行度
​    代码逻辑问题：代码逻辑性能低下
​    sink的问题：写外部系统，外部系统扛不住
​    数据倾斜：
4）解决
​    增大资源
​    优化代码逻辑
​    sink端代码： 外部扛不住===》 攒批，几万条写一次（最常见）
​    数据倾斜：一般是有的task为high，有的是OK
​    

## 18、维表join方案

1）预加载维表：比如，在open里，定期查询mysql
2）热存储 ：  将维表数据放在外部数据库：mysql、hbase
        异步io
        缓存
3）广播维表 ：能保证拿到的是新的维度数据，但是维度数据都在中状态里
4）temporal join ：时态表

## 19、SQL的工作机制

Calcite：sql解析、字段和表的校验、转换成可执行的api

## 20、数据倾斜（重点）

```
现象：webUI的subtask的界面，看数据接受情况，如果个别接受很大，就是倾斜。

KeyBy之后的（不开窗）：
	不能用二次聚合，因为Flink是事件驱动的，数据是来一条处理一条，如果还是采用二次聚合
	就会出现你这个数据刚到，上一个数据已经传到下游了，根本没有减少数据量，此外还会出现结果不正确。
	
	这样的可以自定义API 实现localkeyby，在keyby之前进行类似预聚合的操作
	实现
		API：自己自定义
		SQL：
KeyBy之前的数据本身就有倾斜：从Kafka读数据的时候就不均衡，导致下游每个并行度的数据不均衡
	解决：rebalance、rescale、shuffle算子
	
KeyBy之后的（有开窗）：窗口的作用就是将无界流划分成一个个有界流，就形成了一个批的概念
				   窗口中的数据最终只输出一条
	解决：二次聚合
	API：取随机数 --> new Random
		拼接前缀（后）-->字符串的连接
		keyBy+sum
		去点前缀和后缀
		keyBy+sum
```

​    

## 21、FlinkSQL一些优化？

1）mini batch：
2）local global：类似mr的提前combiner
3）split distinct： 二次聚合

## 22、提交流程、通讯机制、调度、内存模型

1）提交流程： 可以记简单的、可以记复杂的

![image-20211205231034531](image-20211205231034531.png)

```
简单的：客户端提交应用到JobManager分发器，分发器启动JobMaster向资源管理器请求任务槽，
资源管理器向TaskManager发送提供任务槽的指令，TM接收到之后提供任务插槽并返回给JobMaster
JM收到后向TM发送执行任务。然后开始执行
```

2）内存模型（Flink1.10）： 
3）通讯机制：
    组件之间的通讯： akka 
    传输数据：  netty
    

对比spark： 早期用akka（不适合大数据传输），后期用netty

4）调度：几个Graph

什么时候去研究源码：有需要的时候 ===》 框架的二次开发（改源码）

==================================================================================

## 23，10s窗口和0秒乱序，与5秒窗口5秒乱序区别

```
十秒窗口0秒乱序：水位线一旦触发窗口关闭，就立马关闭，不会等待。
5秒窗口5秒乱序：水位线触发5秒窗口关闭时窗口会延迟5秒，在10秒窗口到达之前如果还有0-5秒的数据，还是会将其加到窗口进行运算。
```

## 24，实时修改黑名单

## 25，部署模式

```
Yarn
	Per-job:一个Job对应一个集群资源，每个作业提交，都会单独向Yarn
			申请资源。知道作业执行结束，适合大且长时间的作业
	Session-Cluster:Flink集群会常住Yarn，如果有大左右，会占用所有资源
					适合小job
	Applicatoon：和Per-job的区别时，用户的main函数是在集群中执行的
```



# 实时数仓

分层为什么主要在kafka？
    一般的数据库受不了实时读、实时写的场景
    实时场景的通用做法就是利用消息队列（kafka）
    
埋点格式：
1）启动日志
{
    "common":{},
    "ts":123123,
    "start":{},
    "err":{}      --不一定有
}
2）页面日志
{
    "common":{},
    "ts":123123,
    "page":{},
    "displays":[{},{},{},....],     --不一定有
    "actions":[{},{},{},....],      --不一定有
    "err":{}                        --不一定有
}
    

## ods层 

​    存kafka，2个Topic： 日志1个，业务1个
​    数据量：跟kafka复习时提到的数据量一致
​    1）日志采集流程：
​        web-》nginx -》 springboot落盘成log -》flume -》kafka
​        web-》nginx -》 springboot -》kafka
​        离线已经在kafka存了一份了，为什么实时还要采一份？
​            延迟低一点
​        建议：复用离线的采集系统，flume本身也是实时采集
​    2）业务数据采集流程（MySQL）
​        使用Maxwell
​            ①与Canal的区别？
​                支持同步历史数据
​                数据格式更轻量： 一条数据一个json； canal一个语句一个json，数据是[]
​                支持断点还原：保存元数据在mysql，，position
​                不支持HA（Canal支持HA），maxwell已经开始添加实验项支持HA了
​            ②maxwell同步历史数据的时候，表同时发生了变化，怎么保证数据的一致性？
​                只能保证至少一次，可能有重复
​                自己去重+判断：
​                    bootstrap同步过来的，type字段是 bootxxxx
​                    监听binlog拿到的数据，type字段：insert、update、delete
​            ③所有的业务表都放到一个topic，怎么保证有序性？
​                maxwell的配置文件，指定生产者的key：默认database
​                有序性：只需要保证同一张表的数据在同一个kafka分区=》指定key为table

## dwd层+dim层

​    dwd层存kafka、dim层存HBase
​    dim层为什么存HBase？
​        采用的是基于热存储加载的维表join方案
​        如果是kafka =》 不支持随机查询，所以要选用数据库
​        为什么不能是mysql  
​            长远考虑，虽然现在维表的数据量不多，但是架构考虑了未来数据量的增长
​            现有的业务数据，本身就在mysql里，是业务库，不建议直接去频繁查询
​            HBase熟悉、适合实时场景
​    1）对日志数据进行分流
​        侧输出流进行分流：启动、页面、曝光
​    2）对业务数据进行动态分流
​        mysql配置表 -》 flinkcdc -》 广播状态 -》 根据拿到的配置信息进行分流
​        ①配置表怎么设计的？
​            来源表、目标表、目标类型、操作类型、字段、主键。。。。
​        ②为什么用flinkcdc？为什么采集的时候不用flinkcdc？
​            一开始都用的maxwell，后来flinkcdc发布了，很受关注
​            我们调研了一下，我们这里仅仅用来同步一张数据量很小的配置表
​        ③使用flinkcdc有什么问题？1.x同步历史数据会锁表，你知道吗？怎么解决？
​            1.x的时候，同步历史数据的时候，保证一致性的方式：加锁
​            2.x改变了同步的逻辑，不用加锁
​            解决思路： 1.x的锁表问题
​                参数指定，禁止加锁，只能保证至少一次，  后续自己去重
​                我们加锁=》因为无所谓。
​                    仅仅用来同步一张数据量很小的配置表，不是业务表，无所谓
​                    同步历史数据只需要最开始一次
​                    这张表是我们手动配置的
​       

## dwm层

​    存Kafka，为什么要有这一层？
​        为了避免拉宽表的时候重复计算，做了一个过渡层
​    几个topic？ 4个：订单、支付、访客、跳出
​    1）事实表与事实表的join
​        双流join的实现： interval join  ---》 45分钟
​        order_info与order_detail事件事件应该是一致的
​    2）事实表与维度表的join
​        实现方式：采用的是 热存储维表的方案 =》 现查外部数据库
​            旁路缓存：使用redis缓存已经读取过的数据 === 》 加速查询
​            异步io： 提高并发效率 ==》 使用 连接池
​        怎么保证缓存的一致性？
​            拿到维表数据是update时，先删除redis里对应的缓存，再去更新hbase里的维度数据
​            redis设置了过期时间（ttl），24小时
​            

## dws层

​    存ClickHouse，4张表：访客、商品、地区、关键字
​    开5s的小窗口 =》 轻度聚合 =》 减轻写Clickhouse的压力
​    1）为什么存ClickHouse？
​        适合宽表、大数据量，擅长对宽表进行 查询分析 
​            =》180+字段、1亿行数据，毫秒级返回 =》 战斗民族，快！！
​        不擅长join，但是宽表是已经join过的，只需要单表查询
​    2）怎么保证clickhouse的写入一致性？
​        写入：开启了checkpoint，不会丢，可能重
​        使用了replacingMergeTree =》 会去重，但只保证最终一致性， 分片合并的时候才去重
​            ① 手动optimized ！！！！！！！！！！！生产环境不要用！！！！！！！！！
​            ② 查询的sql加上去重逻辑 ==》 删除的数据怎么办？添加标记字段
​            ③ 使用final关键字 =》 20.5以上版本，支持多线程，才考虑用
​            ④ 不管，重也是少量的
​    3）clickhouse默认并发多少？
​        默认100/s， 并发能力较弱 
​            =》往里写的时候，不要来一条就写一次 =》 攒批写，一般几万条一批
​            =》我们调整到了300/s
​    4）clickhouse部署几个节点
​        2节点（非分布式表，做了副本） 
​        3节点（分布式表，副本）
​        这些节点跟hadoop集群不共用 =》 服务器的资源clickhouse独享
​    5）clickhouse给多大内存？？？？？？？
​        没有固定内存，只有一个参数指定占用的内存上限
​       

## ads层

​    没有持久化
​        Sugar -》 springboot数据接口 -》 现查clickhouse
​        
监控： Prometheus+Grafana


发现结果数据少了，怎么定位？
    对数： 由于我们没有做持久化，对离线的数据 ，dwd明细层或dws层
    二分法的思想
    
怎么保证join的维表数据是最新的？
    由于网络延迟，维表数据更新到hbase不及时，导致join的还是之前的旧数据
    热存储加载的方案：本身 维度数据的更新旧存在延迟（因为还需要读写外部系统）
    

对比预加载维表的方案： 定时去更新

如果要严格join最新数据：广播维表，  内存够吗？？？？？？？？
日活100万，注册用户 10~30倍 ==》 3000万注册用户

你们checkpoint多大？
    看所有task合起来的状态有多大 
    最大： dwm层算uv的时候， 保存每个用户第一次来的数据
        =》 保存3000万条  ==》 约 30G
        

小的， 几百k


​    