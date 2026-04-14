# 1. ZooKeeper概述

Zookeeper = 文件系统 + 监控通知机制

## 1.1 Zookeeper端口号

| App              | 端口号 |
| ---------------- | ------ |
| clientPort       | 2181   |
| 集群内部通信端口 | 2888   |
| Leader选举端口   | 3888   |

# 2. Paxos算法和ZAB协议

## 2.1 Paxos算法

在Paxos算法中，有三种角色：

* **Proposer(提案者)**
* **Acceptor(议员)**
* **Learners(执行者)**
* **Proposal(提案)**

**在具体的实现中，一个进程可能 同时充当多种角色** 。比如一个进程可能 既是Proposer又是Acceptor又是Learner 。Proposer负责提出提案，Acceptor负责对提案作出裁决（accept与否），learner负责学习提案结果。 

  还有一个很重要的概念叫提案（Proposal）。最终要达成一致的value就在提案里。只要Proposer发的提案被Acceptor接受（**半数以上的Acceptor同意才行**），Proposer就认为该提案里的value被选定了。Acceptor告诉Learner哪个value被选定，Learner就认为那个value被选定。只要Acceptor接受了某个提案，Acceptor就认为该提案里的value被选定了。

  为了避免单点故障，会有一个Acceptor集合，Proposer想Acceptor集合发送提案，Acceptor集合中的每个成员都有可能同意该提案且每个Acceptor只能批准一个提案，只有当一半以上的成员同意了一个提案，就认为该提案被选定了。

## 2.2 ZAB协议

**Zab协议 的全称是 Zookeeper Atomic Broadcast （Zookeeper原子广播）。**
**Zookeeper 是通过 Zab 协议来保证分布式事务的最终一致性**。

* **Zab 协议的特性**：

  1）Zab 协议需要确保那些**已经在 Leader 服务器上提交（Commit）的事务最终被所有的服务器提交**。

  2）Zab 协议需要确保**丢弃那些只在 Leader 上被提出(Proposal)而没有被提交(not Commit)的事务**。

* **Zab 协议实现的作用:**

  1）**使用一个单一的主进程（Leader）来接收并处理客户端的事务请求**（也就是写请求），并采用了Zab的原子广播协议，将服务器数据的状态变更以 **事务proposal** （事务提议）的形式广播到所有的副本（Follower）进程上去。

  2）**保证一个全局的变更序列被顺序引用**。
  Zookeeper是一个树形结构，很多操作都要先检查才能确定是否可以执行，比如P1的事务t1可能是创建节点"/a"，t2可能是创建节点"/a/b"，只有先创建了父节点"/a"，才能创建子节点"/a/b"。

  * 为了保证这一点，Zab要保证同一个Leader发起的事务要按顺序被apply，同时还要保证只有先前Leader的事务被apply之后，新选举出来的Leader才能再次发起事务。

  3）**当主进程出现异常的时候，整个zk集群依旧能正常工作(选举新Leader)**。

* **Zab协议原理**

  Zab协议要求每个 Leader 都要经历三个阶段：**发现，同步，广播**

  * **发现**：要求zookeeper集群必须选举出一个 Leader 进程，同时 Leader 会维护一个 Follower 可用客户端列表。将来客户端可以和这些 Follower节点进行通信。

  * **同步**：Leader 要负责将本身的数据与 Follower 完成同步，做到多副本存储。这样也是提现了CAP中的高可用和分区容错。Follower将队列中未处理完的请求消费完成后，写入本地事务日志中。

  * **广播**：Leader 可以接受客户端新的事务Proposal请求，将新的Proposal请求广播给所有的 Follower。

* **Zab事务处理方式**

  Zab协议的核心：**定义了事务请求的处理方式**

  1）所有的事务请求必须由一个全局唯一的服务器来协调处理，这样的服务器被叫做 **Leader服务器**。其他剩余的服务器则是 **Follower服务器**。

  2）Leader服务器 负责将一个客户端事务请求，转换成一个 **事务Proposal**，并将该 Proposal 分发给集群中所有的 Follower 服务器，也就是向所有 Follower 节点发送数据广播请求（或数据复制）

  3）分发之后Leader服务器需要等待所有Follower服务器的反馈（Ack请求），**在Zab协议中，只要超过半数的Follower服务器进行了正确的反馈**后（也就是收到半数以上的Follower的Ack请求），那么 Leader 就会再次向所有的 Follower服务器发送 Commit 消息，要求其将上一个 事务proposal 进行提交。

  ![image-20220308235923634](https://s2.loli.net/2022/03/08/tyDgYizO5LdMmQX.png)
  
* **Zab 的四个阶段**
  
  **1、选举阶段（Leader Election)**(使用Fast Leader Election方法进行选举)
  
  **2、发现阶段（Discovery）**
  
  * 这个阶段的主要目的是发现当前大多数节点接收的最新 Proposal，并且准 Leader 生成新的 epoch ，让 Followers 接收，更新它们的 acceptedEpoch.
  

​	   **3、同步阶段(Synchronization)**

​		这一阶段 Follower 发送他们的 lastZxid 给 Leader，Leader 根据 lastZxid 决定如何同步数据。Follower 收到 TRUNC 指令会终止 Leader.lastCommitedZxid 之后的 Proposal ，收到 DIFF 指令会接收新的 Proposal。

新节点会通过snap的指令进行同步

​       **4、广播阶段（Broadcast）**

​		到了这个阶段，Zookeeper 集群才能正式对外提供事务服务，并且 Leader 可以进行消息广播。同时，如果有新的节点加入，还需要对新节点进行同步。





# 3. CAP法则

* **一致性 (C:Consistency)**
* **可用性 (A:Available)**
* **分区容错性 (P:Partition Tolerance)**

# 4. 选举机制

* **SID** : 服务ID,和设置的myid相同,同一集群中的每台机器的SID不能相同

* **ZXID** : 事务ID,用来标记一次节点状态的变更,在某一时下

* **Epoch** : 每个Leader的任期代号

* **Zookeeper启动时的Leader选举**

  1. 当Zookeeper中的节点启动时会处在Looking状态
  2. A节点启动后,会进行广播寻找Leader,找到时会将状态由Looking切换到Leader,未发现leader时,会将自己的SID进行广播,并接受来自其他节点的SID参加选举,并投票给最大的SID节点
  3. 拿到最多票数的节点会判断**票数是否达到半数以上**,达到时该节点将状态由Looking切换成Leader,其他节点也会将状态切换成Follower,当达不到时会继续参与投票,直到能够选出Leader

  ![Zookeeper启动时的选举规则.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/jl42FpRZU6Q1NmW.png)

* **已有Leader死掉时的选举机制**

  1. 当Leader死掉时,其他Follower节点会进行选举
  2. 首先比较Epoch大小选择最大的
  3. 当Epoch选择最大的为一组节点,在比较ZXID,选择最大的ZXID
  4. 当ZXID选出也是一组时,选择最大的SID

  ![ZookeeperLeader选举二.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/Io6cwJrnVQ9Wt4l.png)

# 5. Follower与Leader的同步

​	![image-20220309001528806](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/N16D3Ssu9FERQmP.png)

# 6. 监听器原理

![Zookeeper监听器原理.drawio](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/kLsmafBin9Z1zYy.png)

# 7. Zookeeper读写操作原理

Zookeeper 客户端会随机的链接到 zookeeper 集群中的一个节点，如果是**读请求**，就**直接从当前节点中读取数据**；如果是**写请求**，那么节点就会向 Leader 提交事务，Leader 接收到事务提交，会广播该事务，**只要超过半数节点写入成功，该事务就会被提交。**

![zk5uG8Ds1iWQcyA](https://cdn.jsdelivr.net/gh/lucienoz/image_repo@main/img/zk5uG8Ds1iWQcyA.png)

# 8. Zookeeper节点类型

* 临时(Ephemeral) 客户端与服务端断开后,建立的节点**删除**
* 持久(Persistent) 客户端与服务端断开后,建立的节点**不删除**

# 9. Zookeeper zkCli命令

```bash
ZooKeeper -server host:port cmd args
        addauth scheme auth
        close 
        config [-c] [-w] [-s]
        connect host:port
        create [-s] [-e] [-c] [-t ttl] path [data] [acl]
        delete [-v version] path
        deleteall path
        delquota [-n|-b] path
        get [-s] [-w] path
        getAcl [-s] path
        history 
        listquota path
        ls [-s] [-w] [-R] path
        ls2 path [watch]
        printwatches on|off
        quit 
        reconfig [-s] [-v version] [[-file path] | [-members serverID=host:port1:port2;port3[,...]*]] | [-add serverId=host:port1:port2;port3[,...]]* [-remove serverId[,...]*]
        redo cmdno
        removewatches path [-c|-d|-a] [-l]
        rmr path
        set [-s] [-v version] path data
        setAcl [-s] [-v version] [-R] path acl
        setquota -n|-b val path
        stat [-w] path
        sync path
```

# 10. Zookeeper的目录架构

```bash
apache-zookeeper-3.5.7-bin/
├── bin
│   ├── zkCleanup.sh
│   ├── zkCli.cmd
│   ├── zkCli.sh
│   ├── zkEnv.cmd
│   ├── zkEnv.sh
│   ├── zkServer-initialize.sh
│   ├── zkServer.sh
│   └── zkTxnLogToolkit.sh
├── conf
│   ├── zoo.cfg
├── data
│   ├── myid
│   ├── version-2
│   │   ├── acceptedEpoch
│   │   ├── currentEpoch
│   │   ├── log.1000000001
│   │   └── snapshot.0
│   └── zookeeper_server.pid
```

