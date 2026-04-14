# 1. Flink常用端口号

| Flink App    | 作用       | 端口 |
| ------------ | ---------- | ---- |
| Flink Web UI | 提供Web UI | 8081 |

# 2. Flink部署模式

## 2.1 Standalone

**session启动:**

```bash
bin/start-cluster.sh
```

**Application启动:**

```bash
 ./bin/standalone-job.sh start --job-classname com.raylu.wc.StreamWordCount #启动JobManager
 ./bin/taskmanager.sh start #启动TaskManager
```

* **Master(JobManager)**

  Jobmanager是调度和任务管理的核心,组件主要包括;分发器(dispatcher)、资源管理器、JobMaster

* **分发器(Dispatcher)**

  提供Rest Web UI接口,负责为每一个Job启动一个JobMaster

* **资源管理器**

  管理TaskManager中的slot插槽

* **JobMaster**

  JobMaster与具体Job是一一对应的,JobMaster会将JobGrap转化为ExecutorGrap,Jobmaster向资源管理器申请资源,负责检查点（checkpoints）的协调,作业的调度

* **TaskManager**

  启动后向Jobmanager的资源管理器注册slot,并提供slot

* **Standalone Flink-Session集群架构**

  ![Flink_standalone_架构.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/OjIcdvHrbfzw3MP.png)

  

* **Standalone Flink-Session任务提交流程**
  
  ![Flink-standalone-任务提交过程.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/zO9q5IQGPik6woU.png)
  
  
  
  
  

## 2.2 Yarn

* **会话(Yarn-Session)模式**

  * **启动Flink-Session集群**

    ```bash
    bin/yarn-session.sh -nm test \ #session任务名称
    -d \  #分离模式，如果你不想让Flink YARN客户端一直前台运行，可以使用这个参数，即使关掉当前对话窗口，YARN session也可以后台运行。
    -jm \ #(--jobManagerMemory)：配置JobManager所需内存，默认单位MB。
    -nm \ #(--name)：配置在YARN UI界面上显示的任务名。
    -qu \ #(--queue)：指定YARN队列名。
    -tm  #(--taskManager)：配置每个TaskManager所使用内存。
    ```

    ```bash
    #任务提交
    bin/flink run -c [ClassName] [name.jar] #任务提交
    ```

  * **集群架构**

  ![Flink-Yarn-Session.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/3DSeAp9wNHomEf6.png)

  * **Job提交过程**

    ![Flink-Yarn-Session任务提交.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/SoAj5MIr4vUwkGZ.png)

* **单作业(Yarn-Per-Job)模式**

  * **提交应用**

    ```bash
    $ bin/flink run -d -t yarn-per-job -c com.raylu.wc.StreamWordCount FlinkTutorial-1.0-SNAPSHOT.jar
    #或
    $ bin/flink run -m yarn-cluster -c com.atguigu.wc.StreamWordCount FlinkTutorial-1.0-SNAPSHOT.jar
    ```

  * **Job提交流程**

    ![Flink-Yarn-Per-Job任务提价流程.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/PN8gwRy9Lxc6voW.png)

* **应用(Yarn-Application)模式**

  * **提交应用**

    ```bash
    #提交应用
    $ bin/flink run-application -t yarn-application -c com.raylu.wc.StreamWordCount FlinkTutorial-1.0-SNAPSHOT.jar 
    #查看Flink部署的应用
    $ ./bin/flink list -t yarn-application -Dyarn.application.id=application_XXXX_YY
    #取消具体Flink应用
    $ ./bin/flink cancel -t yarn-application -Dyarn.application.id=application_XXXX_YY <jobId>
    #将Jar包上传到HDFS上再启动Flink应用
    $ ./bin/flink run-application -t yarn-application	-Dyarn.provided.lib.dirs="hdfs://myhdfs/my-remote-flink-dist-dir"	hdfs://myhdfs/jars/my-application.jar
    ```

  * **任务提交流程**
  
    ![Flink-Yarn-Application任务发布流程.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/Y6eaW9Zsgm1DwX5.png)

## 2.3 K8S

略

# 3. Flink系统组成

![image-20220306160256057](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/dEAW2j8TynQYkv6.png)

## 3.1 Flink通信基础架构

* 组件通信: Akka
* 数据传输: netty

# 4. Flink图计算

* **逻辑流图（StreamGraph）**

  StreamGraph,这个图为DataStream API编写而生成的DAG图,这一步图生成在客户端(**应用模式中在JobManager中完成**)中完成

  * **StreamWorldCount的StreamGraph如下图所示:**

  ![FlinkStreamGraph.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/SGvL1FfKnoROByq.png)

* **作业图（JobGraph）**

  StreamGraph优化后生成JobGraph,在此图上会将flink应用分割成一个个的任务节点(TaskNode)类似Spark中的阶段划分,一般通过StreamGraph各个节点是否存在suffle、再分区、重分区而进行分割,这一步也在Flink客户端中完成,并在作业提交中传递给JobMaster

  * **StreamWorldCount的JobGraph如下图所示:**

    ![FlinkStreamGraph.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/6kpF1sG8BEnWZjS.png)

* **执行图（ExecutionGraph）**

  JobMaster会将收到的JobGraph加工成ExecutorGraph,ExecutorGraph会将JobGraph按照并行度进行拆分,并明确任务间的数据传输方式

  * **ExecutorGraph示例:**

    ![FlinkStreamGraph.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/AM618QIjJHS4lGk.png)

* **物理图（Physical Graph）**

JobMaster按照ExcutorGraph将资源需求提交到资源管理器等待资源足够再将各个slot分配给TaskManager生成具体的物理执行图

* * 物理执行图**可能**如下:

![FlinkStreamGraph.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/JWZOLVkAPyiBzx6.png)



# 5. Flink任务插槽Slot

配置TaskManager中slot的个数:

```yaml
# flink-1.13.1/conf/flink-conf.yaml
taskmanager.numberOfTaskSlots: 2 #默认为2个
```

## 5.1 Flink中Taskmanager与slot的关系

* TaskManager是JVM进程

* slot是JVM线程

* 同一个TaskManager中的slot存在内存共享,但也存在线程级别隔离

* 同一个slot可以放置多个同一并行度编号相同的任务

  ![image-20220306214743437](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/zDuRPNwfdVTAjxL.png)

* slot算子独占,**Flink默认是允许slot共享的**，**如果希望某个算子或某组算子对应的任务完全独占一个slot**，我们也可以通过设置“**slot共享组**”（SlotSharingGroup）手动指定：

  ```scala
  .map(word -> Tuple2.of(word, 1L)).slotSharingGroup("1");
  ```

  

## 5.2 FlinkApp需要的slot个数

在默认情况下(未设置slot共享组),slot所需要的数量为流处理中**算子中最大的并行度**

设置共享组后 $slot个数 = 算子中最大的并行度 + 所有共享组并行度$



# 6. Flink中的source

## 6.1 Flink读kafka中的数据

Flink官方提供了Flink-connector-kafka连接工具,目前最新版本只支持0.10.0版本以上的kafka



# 7. Flink算子

## 7.1 转化算子

* map() : MapFunction/RichMapFunction
* filter(): FilterFunction/RichFilterFunction
* flatMap(): FlatMapFunction/RichFlatMapFunction

## 7.2 聚合算子

使用聚合算子时应**首先**使用**keyBy进行按键分区**,如果按key进行分区时,**key为POJO类,应重写hashCode()方法**.

### 7.2.1 简单聚合算子

* sum()

* min()

* max()

* minBy()

* maxBy()

* reduce()

## 7.2.2 分组算子keyBy

keyBy的算法 $key \rightarrow  hash(key) \rightarrow murmurhash(hash(key)) \% 并行度$



# 8. Flink中的Sink



# 9.Flink中的水位线

* **生成watermark的DataStreamAPI:**

```java
public SingleOutputStreamOperator<T> assignTimestampsAndWatermarks(
        WatermarkStrategy<T> watermarkStrategy)
/*
*有序流
*/  
stream.assignTimestampsAndWatermarks(
        WatermarkStrategy.<Event>forMonotonousTimestamps()
                .withTimestampAssigner(new SerializableTimestampAssigner<Event>() {
                    @Override
                    public long extractTimestamp(Event element, long recordTimestamp) {
                        return element.timestamp;
                    }
                })
);
/*
*乱序流
*/
stream.assignTimestampsAndWatermarks(
        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5)) //水位线延迟5秒
                .withTimestampAssigner(new SerializableTimestampAssigner<Event>() {
                    @Override
                    public long extractTimestamp(Event element, long recordTimestamp) {
                        return element.timestamp;
                    }
                })
);
```

* **设置水位线发出的间隔:**

  ```java
  env.getConfig().setAutoWatermarkInterval(60 * 1000L); //单位毫秒
  ```

* **水位线传递**

  ![image-20220307121507105](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/fzTs4Vx9rkABunQ.png)

# 10. Flink中的窗口类型

  

# 11.Flink状态类型

* **算子状态**

  * 算子状态分类

    * 列表状态（List state）：将状态表示为一组数据的列表。

      ​	**带有算子列表状态的算子在扩缩容时会对列表中的条目进行重新分配。理论上，所有并行算子任务的列表条目会被统一收集起来，随后均匀分配到更少或更多的任务之上。如果列表条目的数量小于算子新设置的并行度，部分任务在启动时的状态就可能为空.**

      ![image-20220412144347608](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/VJRv2zEqcLGjkHo.png)

      ```java
      class MyRichMapFunction extends RichMapFunction<MetaBean, String> implements CheckpointedFunction, CheckpointListener {
          private List<String> src_ips; //用于存储数据
          private ListState<String> src_ips_state; //用于将数据存储到StateBackend
      
          @Override
          public void open(Configuration parameters) throws Exception {
              super.open(parameters);
              src_ips = new ArrayList<String>();
          }
      
          @Override
          public String map(MetaBean value) throws Exception {
              String srcIp = value.getSrc_ip();
      //        src_ips_state.add(srcIp);//不能直接将数据装入后端，此时可能后端还没有初始化完毕
              if (src_ips_state == null) {
                  src_ips.add(srcIp);
              }else{
                  src_ips_state.add(srcIp);
              }
              System.out.println("listState=" + src_ips_state.get().spliterator().getExactSizeIfKnown());
              return value.getDest_ip();
          }
      
          @Override
          public void close() throws Exception {
              super.close();
          }
      
          /**
           * 方法来自：CheckpointedFunction
           * Checkpoint进行提交时，进行执行
           * @param context
           * @throws Exception
           */
          @Override
          public void snapshotState(FunctionSnapshotContext context) throws Exception {
              System.out.println("context.getCheckpointId() + context.getCheckpointTimestamp() = " + context.getCheckpointId() + context.getCheckpointTimestamp());
      //        src_ips_state.update(src_ips);
              Iterator<String> iterator = src_ips.iterator();
              while (iterator.hasNext()) {
                  src_ips_state.add(iterator.next());
                  iterator.remove();
              }
              System.out.println("src_ips.size() = " + src_ips.size());
              System.out.println("src_ips_state.size():" + src_ips_state.get().spliterator().getExactSizeIfKnown());
      //        src_ips = Lists.newArrayList(src_ips_state.get());
          }
      
          /**
           * 方法来自：CheckpointedFunction
           * Checkpoint进行初始化时进行执行
           * @param context
           * @throws Exception
           */
          @Override
          public void initializeState(FunctionInitializationContext context) throws Exception {
              src_ips_state = context.getOperatorStateStore().getListState(new ListStateDescriptor<String>("src_ip", Types.STRING));//ListState
      
          }
          
          /**
           * 方法来自：CheckpointListener
           * 当Checkpoint完成时执行
           * @param checkpointId
           * @throws Exception
           */
          @Override
          public void notifyCheckpointComplete(long checkpointId) throws Exception {
              System.out.println("notifyCheckpointComplete");
          }
          
          /**
           * 方法来自：CheckpointListener
           * 当Checkpoint被弃用时执行
           * @param checkpointId
           * @throws Exception
           */
          @Override
          public void notifyCheckpointAborted(long checkpointId) throws Exception {
              CheckpointListener.super.notifyCheckpointAborted(checkpointId);
              System.out.println("notifyCheckpointAborted");
          }
      }
      ```

      

    * 联合列表状态（Union list state）: 也将状态表示为数据的列表。

      ​	**它与常规列表状态的区别在于，在发生故障从保存点（savepoint）启动应用程序时进行恢复，如果并行度发生改变，带有算子联合列表状态的算子会在扩缩容时把状态列表的全部条目广播到全部任务上，随后由任务自己决定哪些条目应该保留，哪些应该丢弃**

      ​	**对于同一个算子来说，假如之前的并行度为2，那么就会有两个子任务，也就是两个状态，假如改变其并行度为3，那么就把之前的两个状态，给每个并行子任务都发一份，这样每个并行子任务上都有所有的状态，然后由并行子任务去决定使用哪个状态。**

      ![image-20220412144719458](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/oRdKUb8ZFskBzpu.png)

      ```java
      class MyRichMapFunction extends RichMapFunction<MetaBean, String> implements CheckpointedFunction, CheckpointListener {
          private List<String> src_ips; //用于存储数据
          private ListState<String> src_ips_state; //用于将数据存储到StateBackend
      
          @Override
          public void open(Configuration parameters) throws Exception {
              super.open(parameters);
              src_ips = new ArrayList<String>();
          }
      
          @Override
          public String map(MetaBean value) throws Exception {
              String srcIp = value.getSrc_ip();
      //        src_ips_state.add(srcIp);//不能直接将数据装入后端，此时可能后端还没有初始化完毕
              if (src_ips_state == null) {
                  src_ips.add(srcIp);
              }else{
                  src_ips_state.add(srcIp);
              }
              System.out.println("listState=" + src_ips_state.get().spliterator().getExactSizeIfKnown());
              return value.getDest_ip();
          }
      
          @Override
          public void close() throws Exception {
              super.close();
          }
      
          /**
           * 方法来自：CheckpointedFunction
           * Checkpoint进行提交时，进行执行
           * @param context
           * @throws Exception
           */
          @Override
          public void snapshotState(FunctionSnapshotContext context) throws Exception {
              System.out.println("context.getCheckpointId() + context.getCheckpointTimestamp() = " + context.getCheckpointId() + context.getCheckpointTimestamp());
      //        src_ips_state.update(src_ips);
              Iterator<String> iterator = src_ips.iterator();
              while (iterator.hasNext()) {
                  src_ips_state.add(iterator.next());
                  iterator.remove();
              }
              System.out.println("src_ips.size() = " + src_ips.size());
              System.out.println("src_ips_state.size():" + src_ips_state.get().spliterator().getExactSizeIfKnown());
      //        src_ips = Lists.newArrayList(src_ips_state.get());
          }
      
          /**
           * 方法来自：CheckpointedFunction
           * Checkpoint进行初始化时进行执行
           * @param context
           * @throws Exception
           */
          @Override
          public void initializeState(FunctionInitializationContext context) throws Exception {
              src_ips_state = context.getOperatorStateStore().getUnionListState(new ListStateDescriptor<String>("src_ip2", Types.STRING)); //UnionListState
      
          }
          
          /**
           * 方法来自：CheckpointListener
           * 当Checkpoint完成时执行
           * @param checkpointId
           * @throws Exception
           */
          @Override
          public void notifyCheckpointComplete(long checkpointId) throws Exception {
              System.out.println("notifyCheckpointComplete");
          }
          
          /**
           * 方法来自：CheckpointListener
           * 当Checkpoint被弃用时执行
           * @param checkpointId
           * @throws Exception
           */
          @Override
          public void notifyCheckpointAborted(long checkpointId) throws Exception {
              CheckpointListener.super.notifyCheckpointAborted(checkpointId);
              System.out.println("notifyCheckpointAborted");
          }
      }
      ```

      

    * 广播状态（Broadcast state）：不同于普通的算子状态，每个并行子任务的状态相同。

      ​	**但是仍然是每个并行子任务访问自己的状态，但是状态都是一样的。 如果一个算子有多项任务，而它的每个并行子任务状态又都相同，那么这种特殊情况最适合应用广播状态。**

      ​	**带有算子广播状态的算子在扩缩容时会把状态拷贝到全部新任务上，这样做的原因是广播状态能确保所有任务的状态相同。在缩容的情况下，由于状态经过复制不会丢失，我们可以简单的停掉多出的任务。**

      ```java
      //TODO 4.1. 配置流进行广播
              BroadcastStream<String> broadcastStream = propStream.broadcast(new MapStateDescriptor<String, TableProcessBean>("table-process", Types.STRING, Types.POJO(TableProcessBean.class)));
              //TODO 4.2. 主流与广播流进行关联
              SingleOutputStreamOperator<JSONObject> processStream = mainStream.connect(broadcastStream)
                      .process(new BroadcastProcessFunction<MaxwellBean, String, JSONObject>() {
                          private Connection connection;
      
                          //TODO 4.3. 广播流将流数据映射到广播流状态变量中
                          @Override
                          public void processBroadcastElement(String value, BroadcastProcessFunction<MaxwellBean, String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                              BroadcastState<String, TableProcessBean> tableProcessBeanBroadcastState = ctx.getBroadcastState(new MapStateDescriptor<String, TableProcessBean>("table-process", Types.STRING, Types.POJO(TableProcessBean.class)));
                              MaxwellBean maxwellBean = JSON.parseObject(value, MaxwellBean.class);
                              TableProcessBean tableProcessBean = JSON.parseObject(maxwellBean.data, TableProcessBean.class);
                              String operateType = tableProcessBean.operateType; //insert update delete
                              String sourceTable = tableProcessBean.sourceTable;
                              if (!"delete".equals(operateType)) {
                                  //TODO 4.3.1. 广播流将insert和update的配置表信息更新到广播流变量中
                                  tableProcessBeanBroadcastState.put(sourceTable, tableProcessBean);
                              } else {
                                  //TODO 4.3.2. 广播流将配置表中delete数据进行移除
                                  tableProcessBeanBroadcastState.remove(sourceTable);
                              }
      
                              //TODO 4.3.3. 判断广播流sink_type为hbase数据在hbase中是否建立，若未建立则建立
                              if ("hbase".equals(tableProcessBean.getSinkType())) {
                                  StringBuilder stringBuilder = new StringBuilder();
                                  stringBuilder.append("create table if not exists " + prop.getProperty("base.db.app.cdc.phoenix.schem") + "." + tableProcessBean.getSinkTable() + " (\n");
                                  //判断PK是联合主键还是单键
                                  String[] pKs = tableProcessBean.getSinkPk().split(",");
                                  String[] columns = tableProcessBean.getSinkColumns().split(",");
                                  if (pKs.length > 1) {
      
                                      for (String column : columns) {
                                          stringBuilder.append(column + " varchar, \n");
                                      }
                                      stringBuilder.append("CONSTRAINT " + tableProcessBean.getSinkTable() + "_PK PRIMARY KEY (" + tableProcessBean.getSinkPk() + ")\n");
                                  } else {
                                      for (int i = 0; i < columns.length - 1; i++) {
                                          stringBuilder.append(columns[i] + " varchar");
                                          if (columns[i].equals(tableProcessBean.getSinkPk())) {
                                              stringBuilder.append(" primary key,\n");
                                          } else {
                                              stringBuilder.append(",\n");
                                          }
                                      }
                                      stringBuilder.append(columns[columns.length - 1] + " varchar");
                                      if (columns[columns.length - 1].equals(tableProcessBean.getSinkPk())) {
                                          stringBuilder.append(" primary key \n");
                                      } else {
                                          stringBuilder.append("\n");
                                      }
                                  }
                                  stringBuilder.append(")" + (tableProcessBean.getSinkExtend() == null ? "" : tableProcessBean.getSinkExtend()));
      
                                  System.out.println(stringBuilder.toString());
                                  try (PreparedStatement preparedStatement = connection.prepareStatement(stringBuilder.toString())) {
      
                                      preparedStatement.execute();
      //                                connection.commit();
                                  } catch (SQLException e) {
                                      e.printStackTrace();
                                      throw new RuntimeException("建表语句出错");
                                  }
                              }
      
      
                          }
      
                          @Override
                          public void open(Configuration parameters) throws Exception {
                              super.open(parameters);
                              connection = DriverManager.getConnection(prop.getProperty("base.db.app.cdc.phoenix.url"));
                          }
      
                          @Override
                          public void close() throws Exception {
                              super.close();
                              connection.close();
                          }
      
                          //TODO 4.4. 将主流中的数据按照配置表的中信息进行分流，具体分为Kafk(事实)\hbase(维度)
                          @Override
                          public void processElement(MaxwellBean value, BroadcastProcessFunction<MaxwellBean, String, JSONObject>.ReadOnlyContext ctx, Collector<JSONObject> out) throws Exception {
                              //TODO 4.4.1. 将广播流状态变量取出
                              ReadOnlyBroadcastState<String, TableProcessBean> broadcastState = ctx.getBroadcastState(new MapStateDescriptor<String, TableProcessBean>("table-process", Types.STRING, Types.POJO(TableProcessBean.class)));
                              String tableName = value.getTable();
                              TableProcessBean tableProcessBean = broadcastState.get(tableName);
                              //TODO 4.4.2. Kafka数据从主流中输出
                              if (tableProcessBean != null && "kafka".equals(tableProcessBean.getSinkType()) && !"delete".equals(value.getType())) {
                                  JSONObject jsonObject = new JSONObject();
                                  if ("update".equals(value.getType())) {
                                      jsonObject.put("table_name", tableProcessBean.getSinkTable()+"_UPDATE");
                                  }else {
                                      jsonObject.put("table_name", tableProcessBean.getSinkTable());
                                  }
                                  String[] fields = tableProcessBean.getSinkColumns().split(",");
                                  List<String> fieldList = Arrays.asList(fields);
                                  JSONObject dataJSON = JSON.parseObject(value.getData());
                                  Set<Map.Entry<String, Object>> entries = dataJSON.entrySet();
                                  entries.removeIf(r -> !fieldList.contains(r.getKey()));
                                  jsonObject.put("data", value.getData());
                                  out.collect(jsonObject);
                              }
      
                              //TODO 4.4.3. hbase维度数据从侧流中输出
      
                              if (tableProcessBean != null && "hbase".equals(tableProcessBean.getSinkType())) {
                                  JSONObject jsonObject = new JSONObject();
                                  JSONObject dataJSONObject = JSON.parseObject(value.getData());
                                  String[] fields = tableProcessBean.getSinkColumns().split(",");
                                  List<String> fieldList = Arrays.asList(fields);
                                  Set<Map.Entry<String, Object>> entries = dataJSONObject.entrySet();
                                  //将不满足的字段数据剔除
                                  entries.removeIf(f -> !fieldList.contains(f.getKey()));
      
                                  System.out.println(fieldList);
                                  System.out.println(dataJSONObject.toJSONString());
                                  jsonObject.put("data", dataJSONObject);
                                  jsonObject.put("type", value.getType());
                                  jsonObject.put("table_name", tableProcessBean.getSinkTable());
                                  jsonObject.put("pks", tableProcessBean.getSinkPk());
                                  //maxwell bootstrap 会发送bootstrap-start 和 bootstrap-complete 标志数据传输的完成和结束
                                  if (dataJSONObject != null && dataJSONObject.size() > 0)
                                      ctx.output(new OutputTag<JSONObject>("hbase_dim") {
                                      }, jsonObject);
                              }
      
                          }
                      });
      
      ```

      

      

* **键控状态**



# 12. Flink状态后端

* MemoryStateBackend

  ```java
  env.setStateBackend(new MemoryStateBackend());
  ```

* FsStateBackend

  ```java
  env.setStateBackend(new FsStateBackend(prop.getProperty("base.db.app.fsstatebackend.url")));
  ```

* RocksDBStateBackend

  ```java
  env.setStateBackend(new EmbeddedRocksDBStateBackend());
  ```

#  13. Flink检查点设置

```java
//TODO 2.检查点设置
//TODO 2.1. 开启检查点
env.enableCheckpointing(5000L, CheckpointingMode.EXACTLY_ONCE); //设置检查点模式,使用精确一次模式
//TODO 2.2. 设置检查点超时时间
env.getCheckpointConfig().setCheckpointTimeout(60 * 1000L);
//TODO 2.3. job取消后，检查点是否保留
env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION); 
//TODO 2.4. 设置状态后端
env.setStateBackend(new FsStateBackend(prop.getProperty("base.log.app.fsstatebackend.url")));
//TODO 2.5. 设置hadoop使用的用户
System.setProperty("HADOOP_USER_NAME", "raylu");
//TODO 3.设置重启策略
env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Time.seconds(3)));
```



# 14. Flink保存点

* **保存点的用途**

  * checkpoint检查点一般用来提供容错机制或者一次性机制,也能用作恢复

  * savepoint一般用来手动备份升级优化运行环境和状态恢复

  * 保存点的具体用途

    * **版本管理和归档存储**: 对重要的节点进行手动备份,设置为某一版本,归档存储应用程序的状态

    * **更新Flink版本**: 目前Flink的底层架构已经非常稳定，所以当Flink版本升级时，**程序本身一般是兼容的**。这时不需要重新执行所有的计算，**只要创建一个保存点，停掉应用、升级Flink后，从保存点重启就可以继续处理了。**

    * **更新应用程序**: 在**状态的拓扑结构和数据类型**都是**不变**的情况下,可以通过保存点的状态更新Flink应用程序

    * **调整并行度**:  通过从保存点重启的方式，将应用程序的并行度增大或减小。

    * **暂停优化应用程序**: 状态的**拓扑结构**和**数据类型**不变情况下,通过保存点以继续计算优化后的流处理应用程序

* **保存点使用时的注意点**

  * **保存点的数据结构**: 保存点的状态是以key-value结构进行保存的:**规则类似于** $算子ID+状态名称:状态变量$ 

    算子ID默认是由Flink自动进行设置的,在Flink应用重启后该ID可能会发生变化导致保存点不在可用,所以可以通过.uid()对算子的ID进行设置

    ```java
    DataStream<String> stream = env
      .addSource()
      .uid("source-id") //source算子Id设置
      .map()
      .uid("mapper-id")//map算子Id设置
      .print();
    ```
  
  * 使用保存点更新应用程序时,应注意状态的拓扑结构和状态的数据类型应一致.

* **设置保存点与使用保存点**

  * **创建保存点**

    ```bash
    #在运行中的Flink应用中保存保存点
    bin/flink savepoint :jobId [:targetDirectory]
    #对正在运行的Flink应用保存savepoint,保存完成后停止应用
    bin/flink stop --savepointPath [:targetDirectory] :jobId
    #对正在运行的Flink应用保存savepoint,保存完成后取消应用
    bin/flink cancel --savepointPath [:targetDirectory] :jobId
    ```

  * **保存点默认路径设置**
  
    ```yaml
    #修改flink-conf.yaml
    state.savepoints.dir: hdfs:///flink/savepoints
    ```
  
    ```java
    //在代码中设置
    env.setDefaultSavepointDir("hdfs:///flink/savepoints");
    ```

  * **从保存点重启应用**
  
    ```bash
    bin/flink run -s :savepointPath [:runArgs]
    ```
  
    

# 15. Flink一致性设置

* Source支持按偏移量重复消费
* Flink中设置检查点的模式为EXACTLY_ONCE
* Sink端支持幂等写入或者TwoPhaseCommit(二阶段写入)

# 16. Flink生产资源配给(建议)

## 16.1 Flink应用yarn-per-job提交示例

```bash
bin/flink run \
-t yarn-per-job \
-d \
-p 5 \ 指定并行度
-Dyarn.application.queue=test \ #指定yarn队列
-Djobmanager.memory.process.size=2048mb \ #JM2~4G足够
-Dtaskmanager.memory.process.size=6144mb \ #单个TM2~8G足够
-Dtaskmanager.numberOfTaskSlots=2 \ #与容器核数1core：1slot或1core：2slot
-c className \
name.jar
```

## 16.2 Flink应用并行度计算与设置

* 一般并行度设置由Kafka的partitions决定,一般并行度与paritions做到1:1 
* $并行度或者partitions = QPS / TPS$



# 17. Flink生产问题汇总

## 17.1 定位反压原因方法

* 通过Flink Web UI 的BackPressure页面查看具体subtask的运行state,出现High意味着可能出现反压,下游算子处理时间无法消费来自上游的数据

  ![image-20220307223613006](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/ShWgQ3ck5P7dDa6-20220724214247297.png)

* 通过Metrics页面定位反压

  Flink 1.9 及以上版本inPoolUsage 表示 inputFloatingBuffersUsage 和inputExclusiveBuffersUsage 的总和

  当反压出现时,该瓶颈Task的inPoolUsage为1

  ![image-20220307223947024](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/mlW6RBZ5IAGEOVQ.png)

## 17.2 Flink出现反压的原因

* **系统分配的资源不足**,通过JVM Profiler+ FlameGraph生成火焰图查看具体函数占用CPU的时间,出现平顶可能就是函数占用CPU过高

  ```yaml
  ##flink-conf.yaml
  rest.flamegraph.enabled: true
  rest.flamegraph.cleanup-interval: 10min
  rest.flamegraph.delay-between-samples: 50ms
  rest.flamegraph.num-samples: 100
  rest.flamegraph.refresh-interval: 1min
  rest.flamegraph.stack-depth: 100
  ```

  

  ![image-20220307231422274](/Users/lucienoz/Library/Application%20Support/typora-user-images/image-20220307231422274.png)

* **GC(长时间GC)导致性能降低**

  通过GC Viewer查看GClog文件

  ```bash
  bin/flink run \
  -t yarn-per-job \
  -d \
  -p 5 \ 指定并行度
  -Dyarn.application.queue=test \ 指定yarn队列
  -Djobmanager.memory.process.size=1024mb \ 指定JM的总进程大小
  -Dtaskmanager.memory.process.size=1024mb \ 指定每个TM的总进程大小
  -Dtaskmanager.numberOfTaskSlots=2 \ 指定每个TM的slot数
  -Denv.java.opts="-XX:+PrintGCDetails -XX:+PrintGCDateStamps"
  -c ClassName \
  文件名.jar
  ```

* **线程竞争**

  在程序中出现线程竞争导致资源热点出现,且出现资源悲观锁

# 18. 数据倾斜

## 18.1 keyBy前的数据倾斜

* **原因** 

  Kafka 的 topic 中某些 partition 的数据量较大，某些 partition 的数据量较少,导致部分平行度处理数据过大不均衡,出现数据倾斜

* **解决方案**

  通过使用suffle、rescale、rebalance,将数据再一次均匀分配.

## 18.2 keyBy后出现数据倾斜

**keyBy的分区方法:**   key->hashcode(key)->murmurhash(hashcode(key)) % 并行度

* **原因**

  部分key数据hash后到聚集到某个并行度中导致

* **解决方案**

  两步聚合:

  * **第一步**:keyBy(key拼接固定长度随机数) -> 开窗 -> 聚合
  * **第二步**:keyBy(去掉固定长度随机数的key) -> 开窗 -> 聚合
  

# 19. FlinkCDC



# 20. Flink Sql

## 20.1 Flink Sql Source

* **DataGen**

  | 参数            | 是否必选 | 默认值                  | 数据类型        | 描述                                                     |
  | --------------- | -------- | ----------------------- | --------------- | -------------------------------------------------------- |
  | connector       | 必须     | (none)                  | String          | 指定要使用的连接器，这里是 ‘datagen’。                   |
  | rows-per-second | 可选     | 10000                   | Long            | 每秒生成的行数，用以控制数据发出速率。                   |
  | fields.#.kind   | 可选     | random                  | String          | 指定 ‘#’ 字段的生成器。可以是 ‘sequence’ 或 ‘random’。   |
  | fields.#.min    | 可选     | (Minimum value of type) | (Type of field) | 随机生成器的最小值，适用于数字类型。                     |
  | fields.#.max    | 可选     | (Maximum value of type) | (Type of field) | 随机生成器的最大值，适用于数字类型。                     |
  | fields.#.length | 可选     | 100                     | Integer         | 随机生成器生成字符的长度，适用于 char、varchar、string。 |
  | fields.#.start  | 可选     | (none)                  | (Type of field) | 序列生成器的起始值。                                     |
  | fields.#.end    | 可选     | (none)                  | (Type of field) | 序列生成器的结束值。                                     |

```sql
CREATE TABLE datagen (
 f_sequence INT,
 f_random INT,
 f_random_str STRING,
 ts AS localtimestamp,
 WATERMARK FOR ts AS ts
) WITH (
 'connector' = 'datagen',
 -- optional options --
 'rows-per-second'='5',
 'fields.f_sequence.kind'='sequence',
 'fields.f_sequence.start'='1',
 'fields.f_sequence.end'='1000',
 'fields.f_random.min'='1',
 'fields.f_random.max'='1000',
 'fields.f_random_str.length'='10'
)
```

* **Upsert Kafka**

  ```sql
  CREATE TABLE pageviews_per_region (
    user_region STRING,
    pv BIGINT,
    uv BIGINT,
    PRIMARY KEY (user_region) NOT ENFORCED
  ) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'pageviews_per_region',
    'properties.bootstrap.servers' = '...',
    'key.format' = 'avro',
    'value.format' = 'avro'
  );
  ```

  

## 20.2 Flink Sql Sink

```sql
create table sink_print ( 
 sales BIGINT, 
 r_num BIGINT 
) with ('connector' = 'print' )
```



