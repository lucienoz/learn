# 1. Hadoop常用端口号

## 1. HDFS

| Daemon                  | App                           | Hadoop2     | Hadoop3 |
| ----------------------- | ----------------------------- | ----------- | ------- |
| NameNode Port           | Hadoop HDFS NameNode          | 8020 / 9000 | 9820    |
|                         | Hadoop HDFS  NameNode HTTP UI | 50070       | 9870    |
| Secondary NameNode Port | Secondary NameNode            | 50091       | 9869    |
|                         | Secondary  NameNode HTTP UI   | 50090       | 9868    |
| DataNode Port           | Hadoop HDFS DataNode IPC      | 50020       | 9867    |
|                         | Hadoop HDFS DataNode          | 50010       | 9866    |
|                         | Hadoop HDFS  DataNode HTTP UI | 50075       | 9864    |



## 2. YARN

| Daemon          | App                          | Hadoop2 | Hadoop3 |
| --------------- | ---------------------------- | ------- | ------- |
| ResourceManager | Yarn ResourceManager HTTP UI | 8088    | 8088    |
| Jobhistory      | mapreduce.jobhistory.address | 10020   | 10020   |
| Log聚集         | yarn.log.server.url          | 19888   | 19888   |
| Jobhistory      | jobhistory HTTP UI           | 19888   | 19888   |

# 2. Hadoop配置文件

| Hadoop2.x | core-site.xml                                                | hdfs-site.xml                                                | mapred-site.xml                                              | yarn-site.xml                                             | slavers                                                      |
| --------- | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ | --------------------------------------------------------- | :----------------------------------------------------------- |
| Hadoop3.x | core-site.xml                                                | hdfs-site.xml                                                | mapred-site.xml                                              | yarn-site.xml                                             | wokers                                                       |
| 作用      | 指定NameNode的地址**fs.defaultFS**,指定Hadoop临时目录地址**hadoop.tmp.dir**,配置HDFS网页登录使用的静态用户**hadoop.http.staticuser.user**,配置该用户允许通过代理访问的主机节点**hadoop.proxyuser.用户名.hosts** ...等 | 配置namenode web端访问地址**dfs.namenode.http-address**,2nn web端访问地址**dfs.namenode.secondary.http-address**,Datanode多目录配置**dfs.datanode.data.dir** | 指定MR走shuffle配置**yarn.nodemanager.aux-services**,指定ResourceManager的地址**yarn.resourcemanager.hostname**,环境变量的继承**yarn.nodemanager.env-whitelist**,yarn容器允许分配的最大最小内存**yarn.scheduler.minimum-allocation-mb**、**yarn.scheduler.maximum-allocation-mb**,yarn容器允许管理的物理内存大小**yarn.nodemanager.resource.memory-mb**,关闭yarn对物理内存和虚拟内存的限制检查**yarn.nodemanager.pmem-check-enabled**、**yarn.nodemanager.vmem-check-enabled** | 指定MapReduce程序运行在Yarn上**mapreduce.framework.name** | 配置datanode所在的机器,批启动,注意:该文件中添加的内容结尾不允许有空格,文件中不允许有空行。 |



# 3. HDFS

## 1. 写流程

![HDFS写流程.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/lxIsFaNdqnXwkQJ.png)

## 2. 读流程

![HDFS读流程.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/ozLuvWmt7TKBY6P.png)

## 3. Packet过程

![HDFS读写流程Packet传输原理.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/ic4h9gjNTqebDVK.png)



## 4. NN与2NN的工作机制



![HDFS NN与2NN工作机制.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/gVLD8Jr7ZWOlCvN.png)

## 5. DataNode的工作机制

![DataNode工作机制.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/udjifkZa96KR1n5.png)

## 6. 服役新数据节点

1. 配置hadoop配置文件
2. 配置环境变量
2. 启动Datanode进程
```bash
hdfs --daemon start datanode
```
4. 启动yarn实例
```bash
yarn --daemon start nodemanager
```
5. 将增加的新节点放入workers配置文件,使批量启动脚本可以启动该新节点的实例

6. hadoop集群数据再平衡

   ```bash
   ./start-balancer.sh
   ```

## 7. 退役旧节点

1. 配置黑白名单

   * 白名单:集群只允许白名单的机器连接NameNode,不在白名单的机器,会直接退出**不做数据迁移**

   * 黑名单:集群会将黑名单中的机器进行退役,会在**数据迁移后退出**

   * 黑白名单中不能出现相同的主机名

   * DataNode退役时的状态:

     | 状态                     | 含义     |
     | ------------------------ | -------- |
     | In Server                | 在线     |
     | Decommission in progress | 正在退役 |
     | Decommissioned           | 退役完成 |

2. 黑白名单配置hdfs-site.xml

   ```xml
   <!-- 白名单 -->
   <property>
   <name>dfs.hosts</name>
   <value>/opt/module/hadoop-3.1.3/etc/hadoop/whitelist</value>
   </property>
   <!-- 黑名单 -->
   <property>
   <name>dfs.hosts.exclude</name>
   <value>/opt/module/hadoop-3.1.3/etc/hadoop/blacklist</value>
   </property>
   ```

## 8. HDFS小文件处理

1. 小文件多,对HDFS的影响

   1. 存储方面:

      1个小文件在NameNode存储的元数据大小大约为150byte

      假设给NameNode管理的内存为128G,则这个Hadoop集群存储block的理论上限为:

      $128g*1024mb*1024kb*1024byte\over150byte$$=9.1亿block$

    2. 计算层面

      每个小文件都会起一个MapTask,每个MapTask默认占用1G内存,浪费资源

2. 如何解决

   1. 使用har归档,将小文件整合成一个大文件

   2. 采用CombineTextInputFormat,对小文件进行批量读取

   3. 开启JVM重用,减少因jvm频繁的开启关闭而带来的效率低下

      VM重用可以使得JVM实例在同一个job中重新使用N次，N的值可以在Hadoop的**mapred-site.xml**文件中进行配置。通常在10-20之间

      ```xml
      <property>
          <name>mapreduce.job.jvm.numtasks</name>
          <value>10</value>
          <description>How many tasks to run per jvm,if set to -1 ,there is  no limit</description>
      </property> 
      ```

      **注:如果没有小文件，不要开启JVM重用，因为会一直占用使用到的task卡槽，直到任务完成才释放。**

## 9. NameNode的内存

1. hadoop2.x时,NameNode内存默认大小为2000m

2. hadoop3.x时,NameNode的内存时动态分配的

   NameNode内存的最小值为1G,每增加100万个block,增加1G内存

## 10. NameNode心跳线程设置

DataNode发送心跳包给NameNode,NameNode需要一定的线程数进行接收,一般需要多少线程数来处理心跳消息呢?

企业经验:$dfs.namenode.handler.count=$ $20*log^{clusterSize}_e$

```python
import math
20 * math.log(clusterSize)
```

## 11. HDFS纠删码

1. 副本策略![HDFS副本及纠删码.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/icxo5AlXRun3DGZ.png)

2. 纠删码策略![HDFS副本及纠删码.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/XMx78TdNW6UmPeZ.png)

3. 使用纠删码会减少对存储的使用但在数据恢复时会提高对cpu的占用

## 12. 异构存储,冷热数据分离

1. 存储类型:

   | 存储类型 | 举例                                                         |
   | -------- | ------------------------------------------------------------ |
   | RAM_DISK | 内存镜像                                                     |
   | SSD      | SSD固态硬盘                                                  |
   | DISK     | 普通磁盘，在HDFS中，如果没有主动声明数据目录存储类型默认都是DISK |
   | ARCHIVE  | 没有特指哪种存储介质，主要的指的是计算能力比较弱而存储密度比较高的存储介质，用来解决数据量的容量扩增的问题，一般用于归档,光盘、磁带等 |

2. 存储策略

| 策略ID | **策略名称** | **副本分布**         | 副本分布解释                                       |
| ------ | ------------ | -------------------- | -------------------------------------------------- |
| **15** | Lazy_Persist | RAM_DISK:1，DISK:n-1 | 一个副本保存在内存RAM_DISK中，其余副本保存在磁盘中 |
| **12** | All_SSD      | SSD:n                | 所有副本都保存在SSD中                              |
| **10** | One_SSD      | SSD:1，DISK:n-1      | 一个副本保存在SSD中，其余副本保存在磁盘中          |
| **7**  | Hot(default) | DISK:n               | Hot：所有副本保存在磁盘中，这也是默认的存储策略    |
| **5**  | Warm         | DSIK:1，ARCHIVE:n-1  | 一个副本保存在磁盘上，其余副本保存在归档存储上     |
| **2**  | Cold         | ARCHIVE:n            | 所有副本都保存在归档存储上                         |

## 13. Hadoop启动Shell

```shell
#!/bin/bash
function help()
{
    echo "usage: myhadoop start|stop|status"
}
if [ $# -lt 1 ];then
    echo "Not enough arguments"
    help
    echo -e "\007"
    exit
fi
function getnodeIP(){
	namenode=$(hdfs getconf -namenodes)
	resourcemanager=$(hdfs getconf -confKey yarn.resourcemanager.hostname)
	jobhistory=$(echo "$(hdfs getconf -confKey mapreduce.jobhistory.webapp.address)" | cut -d ":" -f 1 )
}
function run()
{
    echo "=====================$1 hdfs============================"
    $1-dfs.sh
    echo "============namenode ${namenode} $1 done================"
    echo "=====================$1 yarn============================"
    ssh $resourcemanager $1-yarn.sh 
    echo "=====resourcemanager ${resourcemanager} $1 done========="
    echo "===================$1 jobhistory========================"
    ssh $jobhistory mapred --daemon $1 historyserver
    echo "=========jobhistory ${jobhistory} $1 done=========="
}
case "$*" in
    "start") 
    if [ -d "${HADOOP_HOME}/etc/hadoop" ];then
        xsync ${HADOOP_HOME}/etc/hadoop
    else
        echo '"${HADOOP_HOME}/etc/hadoop "' "No such directory"
        echo -e "\007"
        exit 
    fi
    getnodeIP
    run start
    jpsall
    ;;
    "stop") 
    getnodeIP
    run stop
    jpsall
    ;;
    "status")
	jpsall
    ;;
    *) help
    ;;
esac
echo -e "\007"
```

# 4. MapReduce

## 1. hadoop中常用的序列化类型

| java类型 | Hadoop Writable类型 |
| -------- | ------------------- |
| Boolean  | BooleanWritable     |
| Byte     | ByteWritable        |
| Int      | IntWritable         |
| Float    | FloatWritable       |
| Long     | LongWritable        |
| Double   | DoubleWritable      |
| String   | Text                |
| Map      | MapWritable         |
| Array    | ArrayWritable       |
| Null     | NullWritable        |

## 2. MapReduce进程

* MrAppMaster

* MapTask

* ReduceTask

## 3. Hadoop序列化的优点

* 紧凑

* 快速

* 可扩展 : 随通信协议升级

* 互操作 : 支持多语言交互

## 4. MapTask并行度及决定机制(InputFormat)

* 数据块: HDFS存储文件的基本单位,是HDFS实际存储文件到磁盘的文件 (HDFS block默认大小为128M)

* 数据切片:数据切片是逻辑上对文件的切片,物理上不会实际进行切片,MapReduce程序客户端计算文件切片时不会垮文件进行切片,只会对当前文件进行切片,$MapTask数=切片数$
* 数据切片与MapTask并行度决定机制
  1. 一个Job的map阶段的并行度由客户端提交job时的切片数决定
  2. 每一个split切片分配一个MapTask实例并行进行处理
  3. 默认情况下,$切片大小=blockSize$
  4. 对文件进行切片时,不能垮文件切片![HADOOP切片.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/9OSsj1BL3HoTR4l.png)

## 5. FileInputFormat数据输入

FileInputFormat常见的接口实现类包括：TextInputFormat、KeyValueTextInputFormat、NLineInputFormat、CombineTextInputFormat和**自定义InputFormat**等

1. TextInputFormat : 时FileInputFormat默认实现类,按行读取,键是存储为行在整个文件字节的偏移量,LongWritable类型,value为Text类型.

1. NLineInputFormat,TextInputFormat,一次读一条,NLineInputFormat一次读多条,提高效率

2. CombineTextInputFormat : 用于解决小文件多的场景中,它可以将多个小文件映射成一个大切片,交给一个Maptask读取从而减少MapTask的数量,提高效率

   * 使用CombineTextFormat的设置 : 

     ```java
     //Dirver驱动类中设置
     // 如果不设置InputFormat，它默认用的是TextInputFormat.class
     job.setInputFormatClass(CombineTextInputFormat.class);
     //虚拟存储切片最大值设置4m
     CombineTextInputFormat.setMaxInputSplitSize(job, 4194304);//4m
     ```
   
   * 使用CombineTextFormat的切片机制 : ![Mapreduce_CombineInputFormat切片机制.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/6LqTCrt4HWGjZEN.png)
   
     

## 6. MapTask工作流程

![MapTask工作机制.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/lv785CrzPxu4igZ.png)

**注:缓行缓冲区会计算数据的分区并将分区结果放在kvmeta中**

设置大的缓行缓冲区可以减少磁盘IO的次数,**执行速度变快**

设置参数为:

```properties
mapreduce.task.io.sort.mb默认100M
```



## 7. Partitioner的实现原理

1.MR默认的分区器为HashPartitioner,算法为:分区的个数与Reducer的个数有关

```java
public class HashPartitioner<K, V> extends Partitioner<K, V> {
  public int getPartition(K key, V value, int numReduceTasks) {
    return (key.hashCode() & Integer.MAX_VALUE) % numReduceTasks;
  }
}
```

reduce的个数设置代码如下:

```java
job.setNumReduceTasks(5);
```

## 8. ReduceTask的工作原理

![ReduceTask.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/6j4CyqvYbsPA5Kx.png)

## 9. ReduceTask个数设置的影响

```java
// 默认值是1，手动设置为4
job.setNumReduceTasks(4);
```

* **当ReduceTask设置为0**时没有Reduce阶段,生成文件个数与MapTask个数相同

* **ReduceTask设置为1**时MR不执行分区过程,只生成一个文件

* **当ReduceTask个数大于Partition的个数,且ReduceTask设置不为1**时reduce生成的文件可能为空文件

* **当ReduceTask小数大于Partition的个数**时MR抛异常

## 10. ReduceJoin

* Map端的主要工作：为来自不同表或文件的key/value对，打标签以区别不同来源的记录。然后用连接字段作为key，其余部分和新加的标志作为value，最后进行输出。数据输出结构:**key - value(value,source)**
* Reduce端的主要工作：在Reduce端以连接字段作为key的分组已经完成，我们只需要在每一个分组当中将那些来源于不同文件的记录(在Map阶段已经打标志)分开，最后进行合并就ok了。

## 11. MapJoin

* **使用场景**

  Map Join适用于一张表十分小、一张表很大的场景

* **优点**
	Join操作放在了Map端,减少了Reduce拉取数据在进行分区join的操作,没有了数据倾斜,每个Map能读到数据量时有限的
	
* **操作步骤**

  1. 将小表放入缓存中,并在Dirver端加载缓存

     ```java
     //缓存普通文件到Task运行节点。
     job.addCacheFile(new URI("file:///e:/cache/pd.txt"));
     //如果是集群运行,需要设置HDFS路径
     job.addCacheFile(new URI("hdfs://hadoop102:9820/cache/pd.txt"));
     ```
  
  2. 在Mappear的setup方法中将缓存数据取出并缓存到Mapper内存中

```java
		@Override
    protected void setup(Context context) throws IOException, InterruptedException {
        //通过缓存文件得到小表数据pd.txt
        URI[] cacheFiles = context.getCacheFiles();
        Path path = new Path(cacheFiles[0]);
        //获取文件系统对象,并开流
        FileSystem fs = FileSystem.get(context.getConfiguration());
        FSDataInputStream fis = fs.open(path);
        //通过包装流转换为reader,方便按行读取
        BufferedReader reader = new BufferedReader(new InputStreamReader(fis, "UTF-8"));
        //逐行读取，按行处理
        String line;
        while (StringUtils.isNotEmpty(line = reader.readLine())) {
            //切割一行
            String[] split = line.split("\t");
            pdMap.put(split[0], split[1]);
        }
        //关流
        IOUtils.closeStream(reader);
    }
```
3. 在Mapper的map方法读取大表数据并于小表的内存缓存数据进行join

# 5. Yarn

## 1. yarn的组成

* **ResourceManager**、**NodeManager**、**ApplicationMaster**和**Container**等组件构成。

  * ResourceManager的作用

    1. 处理客户端的请求

    2. 资源的申请和调度

    3. 监控启动ApplicationMaster

    4. 监控NodeManager
    
  * NodeManager的作用
    1. 管理单个节点的资源
    2. 处理来自ResourceManager的请求
    3. 处理来自ApplicationMaster的请求
    4. 启动Container
    
  * ApplicationMaster的作用
  
    1. 根据应用的执行计划向RM申请资源
    2. 发送job资源给Container,并通知container启动Task
    3. Task的监控及错误重试
  
  * Container的作用
  
    1. Container对cpu、内存、网络封装成了容器,用来执行具体应用
  
## 2. Yarn的工作机制



![Yarn工作机制.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/Yarn%E5%B7%A5%E4%BD%9C%E6%9C%BA%E5%88%B6.drawio.png)

## 3. 资源调度器

* FIFO(先进先出调度器)

  ![image-20220225130236732](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/XlUmpFyvWe6noMY.png)

  优点:先进先出便于理解

  缺点:只支持单队列,不支持多队列

* Capacity Scheduler(容量调度器)

  ![image-20220225130536432](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/LkF1GtbDpEizJZ9.png)

  **优点:**

  1. 支持多队列,每个队列都是FIFO
  2. 容量保证,可以对每个队列进行资源分配防止,个别任务资源占用导致其他队列任务无法正常执行
  3. 个队列之间资源共享更加灵活,各个队列可以将闲置资源共享给其他队列使用,当需要该资源时,该资源会被灵活释放,以主要满足资源管理队列的使用
  4. 多租户,支持多用户共享集群和多应用同时运行.可以做到对单个应用或用户进行资源添限制,防止资源被独占(每个应用或者用户同时运行的任务数)
  5. 安全保证,每个队列有严格的ACL列表规定它的访问用户,可以对每个用户进行权限管理,比如那些用户可以查看自己的应用程序是否稳定运行或者杀死应用程序,此外,管理员和可以设置队列管理员和集群系统管理员
  6. 动态更新配置文件.管理员可以动态的配置修改各种参数,以实现管理员的在线集群管理

* Fair Scheduler(公平调度器)

  **优点**:

  1. 支持多队列,每个队列可以单独配置

  2. 支持资源抢占,各个队列可以将闲置资源共享给其他队列使用,当需要该资源时,该资源会等待一段时间,若没有释放则强制释放,设置函数yarn.scheduler.fair.preemption=true

  3. 提高小程序的响应时间.采用最大最小公平算法,小作业可以快速获取资源并运行完成

  4. 资源公平共享,在每个队列中,Fair Scheduler可以设置FIFO、Fair或DRF策略做为资源的算法。

     1. 当改队列设置为FIFO时,其作用和容量调度器的队列策略相同

     2. Fair策略是通过最大最小算法来实现资源的公平分配

        最大最小算法;

        ```markdown
        1) 不加权
        有一条队列总资源12个, 有4个job，对资源的需求分别是: 
        job1->1,  job2->2 , job3->6,  job4->5
            第一次算:  12 / 4 = 3 
        		job1: 分3 --> 多2个 
        		job2: 分3 --> 多1个
        		job3: 分3 --> 差3个
        		job4: 分3 --> 差2个
           	第二次算: 3 / 2  = 1.5 
            job1: 分1 , 资源分配正好,执行
        		job2: 分2 , 资源分配正好,执行
        		job3: 分3 --> 差3个 --> 分1.5 --> 最终: 4.5 ,差1.5个
        		job4: 分3 --> 差2个 --> 分1.5 --> 最终: 4.5 ,差0.5个
        		第n次算: 一直算到没有空闲资源
        2) 加权
        有一条队列总资源16，有4个job 
        对资源的需求分别是: job1->4   job2->2  job3->10  job4->4 
        每个job的权重为:   job1->5   job2->8  job3->1   job4->2	
        	第一次算: 16 / (5+8+1+2) =  1,按照加权值进行资源分配
        	    job1:  分5 --> 多1
        	    job2:  分8 --> 多6
        	    job3:  分1 --> 少9
        	    job4:  分2 --> 少2            
        	第二次算: 7 / (1+2) = 7/3
        	    job1: 分4
        	    job2: 分2
        	    job3: 分1 --> 分7/3 --> 少
        	    job4: 分2 --> 分14/3(4.66) -->多2.66
            第三次算: 
        	    job1: 分4
        	    job2: 分2
        	    job3: 分1 --> 分7/3 --> 分2.66
        	    job4: 分4
            第n次算: 一直算到没有空闲资源



3. DRF策略(Dominant Resource Fairness):

   将多种资源按照任务的资源需求种类进行灵活调度(CPU、内存等)


## 4. yarn常用命令

```bash
# 查看yarn上执行的任务状态
yarn application -list -appStates ALL
# 查看yarn上的日志
yarn logs  -applicationId  application_id
# 杀死yarn上的具体任务
yarn application -kill application_id
```



```bash
yarn application
-list     #列出所有 application 信息
    #示例：yarn  application -list 
-appStates <States>          #跟 -list 一起使用，用来筛选不同状态的 application，多个用","分隔；
    #所有状态：ALL,NEW,NEW_SAVING,SUBMITTED,ACCEPTED,RUNNING,FINISHED,FAILED,KILLED
    #示例：yarn  application -list -appStates RUNNING
-appTypes <Types>  #跟 -list 一起使用，用来筛选不同类型的 application，多个用","分隔；
        #如 MAPREDUCE    示例：yarn  application -list -appTypes MAPREDUCE
-kill <Application ID>   #杀死一个 application，需要指定一个 Application ID
    #示例：yarn  application -kill application_1526100291229_206393
-status <Application ID>  #列出 某个application 的状态
    #示例：yarn  application -status application_1526100291229_206393
-movetoqueue <Application ID>  #移动 application 到其他的 queue，不能单独使用
-queue <Queue Name>    #与 movetoqueue 命令一起使用，指定移动到哪个 queue
     #示例：yarn  application -movetoqueue application_1526100291229_206393 -queue other
```





# 6. 常见问题

1. 导包容易出错。尤其Text和CombineTextInputFormat。

2. Mapper中第一个输入的参数必须是LongWritable或者NullWritable，不可以是IntWritable.  报的错误是类型转换异常。

3. java.lang.Exception: java.io.IOException: Illegal partition for 13926435656 (4)，说明Partition和ReduceTask个数没对上，调整ReduceTask个数。partition数小于Reduce数

4. 如果分区数不是1，但是reducetask为1，是否执行分区过程?

   答案是：不执行分区过程。因为在MapTask的源码中，执行分区的前提是先判断ReduceNum个数是否大于1。不大于1肯定不执行。

5. 通常都是在驱动函数中设置Map输出和最终输出时编写错误。

  Map输出的key如果没有排序，也会报类型转换异常。

6. 集群中运行wc.jar时出现了无法获得输入文件。

  原因：WordCount案例的输入文件不能放用HDFS集群的根目录。

7. window下报nativeIO报错:

  方案一:将hadoop.dll拷贝到system32目录中

  方案二:创建:org.apache.hadoop.io.nativeio,并将NativeIO.java文件拷贝到其中

8. 自定义Outputformat时,在RecordWirter中的close方法关闭流资源.否则输出的文件内容中数据为空.



# 7.优化及运用场景

## 1. Mapper与Reducer之间的压缩使用

- 运算密集型少用压缩、IO密集型多用压缩

- 压缩编码

  | 压缩格式 | hadoop自带？ | 算法    | 文件扩展名 | 是否可切分 | 换成压缩格式后，原来的程序是否需要修改 |
  | -------- | ------------ | ------- | ---------- | ---------- | -------------------------------------- |
  | DEFLATE  | 是，直接使用 | DEFLATE | .deflate   | 否         | 和文本处理一样，不需要修改             |
  | Gzip     | 是，直接使用 | DEFLATE | .gz        | 否         | 和文本处理一样，不需要修改             |
  | bzip2    | 是，直接使用 | bzip2   | .bz2       | 是         | 和文本处理一样，不需要修改             |
  | LZO      | 否，需要安装 | LZO     | .lzo       | 是         | 需要建索引，还需要指定输入格式         |
  | Snappy   | 是，直接使用 | Snappy  | .snappy    | 否         | 和文本处理一样，不需要修改             |

| 压缩格式 | 对应的编码/解码器                          |
| -------- | ------------------------------------------ |
| DEFLATE  | org.apache.hadoop.io.compress.DefaultCodec |
| gzip     | org.apache.hadoop.io.compress.GzipCodec    |
| bzip2    | org.apache.hadoop.io.compress.BZip2Codec   |
| LZO      | com.hadoop.compression.lzo.LzopCodec       |
| Snappy   | org.apache.hadoop.io.compress.SnappyCodec  |

| 压缩算法 | 原始文件大小 | 压缩文件大小 | 压缩速度 | 解压速度 |
| -------- | ------------ | ------------ | -------- | -------- |
| gzip     | 8.3GB        | 1.8GB        | 17.5MB/s | 58MB/s   |
| bzip2    | 8.3GB        | 1.1GB        | 2.4MB/s  | 9.5MB/s  |
| LZO      | 8.3GB        | 2.9GB        | 49.3MB/s | 74.6MB/s |

- 可以进行压缩的阶段

  ![image-20220225153224462](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/phHlmu13qIXA9ek.png)

* Hadoop个阶段启用压缩的参数设置

  | 参数                                                         | 默认值                                         | 阶段        | 建议                                          |
  | :----------------------------------------------------------- | ---------------------------------------------- | ----------- | --------------------------------------------- |
  | io.compression.codecs  （在core-site.xml中配置）             | 无，这个需要在命令行输入hadoop checknative查看 | 输入压缩    | Hadoop使用文件扩展名判断是否支持某种编解码器  |
  | mapreduce.map.output.compress（在mapred-site.xml中配置）     | false                                          | mapper输出  | 这个参数设为true启用压缩                      |
  | mapreduce.map.output.compress.codec（在mapred-site.xml中配置） | org.apache.hadoop.io.compress.DefaultCodec     | mapper输出  | 企业多使用LZO或Snappy编解码器在此阶段压缩数据 |
  | mapreduce.output.fileoutputformat.compress（在mapred-site.xml中配置） | false                                          | reducer输出 | 这个参数设为true启用压缩                      |
  | mapreduce.output.fileoutputformat.compress.codec（在mapred-site.xml中配置） | org.apache.hadoop.io.compress.DefaultCodec     | reducer输出 | 使用标准工具或者编解码器，如gzip和bzip2       |
  | mapreduce.output.fileoutputformat.compress.type（在mapred-site.xml中配置） | RECORD                                         | reducer输出 | SequenceFile输出使用的压缩类型：NONE和BLOCK   |

## 2. Hadoop企业级优化

### 1.  企业中MR跑的慢的原因综述:

- 计算机性能瓶颈

  CPU、内存、磁盘健康、网络

- I/O 操作瓶颈

  * 数据倾斜
  * Map和reduce个数设置不合理
  * Map运行过长,导致Reduce等待过久
  * 小文件过多
  * 大量不可切片的超大压缩文件
  * Spill次数过多
  * Merge次数过多

### 2. 问题及解决方法:

* #### 数据倾斜

  1. 对数据进行采样判断哪些key值导致数据倾斜,通过自定义分区器将数据较少的key合并放入少部分Reducer,将大量导致数据倾斜的key定义打散后交由部分Reducer进行处理,使每个Reduce处理的数据比较均衡
  2. 使用Combiner,可以大量减少数据倾斜,预聚合精简数据
  3. 尽量采用MapJoin,尽量不使用ReduceJoin

* #### Map和Reduce个数设置不合理

  1. 设置合理的Map和Reduce个数,设置数据太少,会导致Task的等待时间变长,处理时间也会变长,设置过多,会导致MapTask与ReduceTask之间的资源抢用

* #### Map运行过长,导致Reduce等待过久

  1. 提高Map端读取的并行度,设置切片的大小,提高每个block读取的mapTask数据提高读取能力
  2.  提高Map端的资源参数,提高Map端的CPU、内存使用上线,提高处理能力
  2.  设置Map与Reduce共存,通过调整参数:mapreduce.job.reduce.slowstart.completedmaps,使map执行到一定程度后Reduce也开始运行,减少Reduce的等待时间
  2.  规避使用Reduce,Reduce会带来大量的IO消耗

* #### 小文件过多

  1. 合并小文件,可以通过MR的方式将大量小文件整合成一个大文件(使用har归档进行小文件合并,har(Hadoop Archive)归档也是执行了一个MR)
  1. 数据采集的时候避免小文件
  2. 开启uber模式,实现JVM复用,设置JVM复用次数10-20次,减少MapTask-JVM创建销毁带来的时间消耗(MapTask创建和销毁的时间大于处理的时间)
  3. 在MR程序中,使用CombineTextInputFormat实现类作为InputFormat实现类,进行小文件合并读取          

* #### 大量不可切片的超大压缩文件

  1. 尽量使用可切片的压缩方式进行管理文件bzip2,lzo

* #### Spill次数过多

  1. 调整缓行缓冲区大小,具体参数:mapreduce.task.io.sort.mb;增大触发spill的内存上限,具体参数:mapreduce.task.io.sort.spill.precent;通过提高上述参数来减少spill的次数

* #### Merge次数过多

  1. 通过提高参数:mapreduce.task.io.sort.factor参数,增大merge的文件数,从而减少merge的次数,减少MR的时间

* #### I/O传输资源消耗

  1. 采用压缩的方式传输数据减少IO资源的消耗
  2. 提高Map阶段的shuffle缓冲区大小及达到溢写的百分比,从而减少溢写的次数
  3. 开启Reduce端的buffer数据可以直接输送到Reduce进行处理(减少磁盘IO),默认Reduce处理的数据都为buffer写到磁盘的文件
  
### 3. 常见优化参数

**MR配置:**

| 配置参数                                      | 参数说明                                                     |
| --------------------------------------------- | ------------------------------------------------------------ |
| mapreduce.map.memory.mb                       | 一个MapTask可使用的资源上限（单位:MB），默认为1024。如果MapTask实际使用的资源量超过该值，则会被强制杀死。 |
| mapreduce.reduce.memory.mb                    | 一个ReduceTask可使用的资源上限（单位:MB），默认为1024。如果ReduceTask实际使用的资源量超过该值，则会被强制杀死。 |
| mapreduce.map.cpu.vcores                      | 每个MapTask可使用的最多cpu core数目，默认值: 1               |
| mapreduce.reduce.cpu.vcores                   | 每个ReduceTask可使用的最多cpu core数目，默认值: 1            |
| mapreduce.reduce.shuffle.parallelcopies       | 每个Reduce去Map中取数据的并行数。默认值是5                   |
| mapreduce.reduce.shuffle.merge.percent        | Buffer中的数据达到多少比例开始写入磁盘。默认值0.66           |
| mapreduce.reduce.shuffle.input.buffer.percent | Buffer大小占Reduce可用内存的比例。默认值0.7                  |
| mapreduce.reduce.input.buffer.percent         | 指定多少比例的内存用来存放Buffer中的数据，默认值是0.0        |

**YARN参数:**

| 配置参数                                 | 参数说明                                        |
| ---------------------------------------- | ----------------------------------------------- |
| yarn.scheduler.minimum-allocation-mb     | 给应用程序Container分配的最小内存，默认值：1024 |
| yarn.scheduler.maximum-allocation-mb     | 给应用程序Container分配的最大内存，默认值：8192 |
| yarn.scheduler.minimum-allocation-vcores | 每个Container申请的最小CPU核数，默认值：1       |
| yarn.scheduler.maximum-allocation-vcores | 每个Container申请的最大CPU核数，默认值：32      |
| yarn.nodemanager.resource.memory-mb      | 给Containers分配的最大物理内存，默认值：8192    |

**Shuffle参数:**

| 配置参数                         | 参数说明                          |
| -------------------------------- | --------------------------------- |
| mapreduce.task.io.sort.mb        | Shuffle的环形缓冲区大小，默认100m |
| mapreduce.map.sort.spill.percent | 环形缓冲区溢出的阈值，默认80%     |

**容错相关参数:**

| 配置参数                     | 参数说明                                                     |
| ---------------------------- | ------------------------------------------------------------ |
| mapreduce.map.maxattempts    | 每个Map Task最大重试次数，一旦重试次数超过该值，则认为Map Task运行失败，默认值：4。 |
| mapreduce.reduce.maxattempts | 每个Reduce Task最大重试次数，一旦重试次数超过该值，则认为Map Task运行失败，默认值：4。 |
| mapreduce.task.timeout       | Task超时时间，经常需要设置的一个参数，该参数表达的意思为：如果一个Task在一定时间内没有任何进入，即不会读取新的数据，也没有输出数据，则认为该Task处于Block状态，可能是卡住了，也许永远会卡住，为了防止因为用户程序永远Block住不退出，则强制设置了一个该超时时间（单位毫秒），默认是600000（10分钟）。如果你的程序对每条输入数据的处理时间过长（比如会访问数据库，通过网络拉取数据等），建议将该参数调大，该参数过小常出现的错误提示是：“AttemptID:attempt_14267829456721_123456_m_000224_0 Timed out after 300 secsContainer killed by the ApplicationMaster.”。 |