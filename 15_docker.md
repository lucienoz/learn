# 1.docker组成

## 1. docker 镜像

* UnionFS（联合文件系统）

  UnionFS（联合文件系统）：Union文件系统（UnionFS）是一种分层、轻量级并且高性能的文件系统，它支持对文件系统的修改作为一次提交来一层层的叠加，同时可以将不同目录挂载到同一个虚拟文件系统下(unite several directories into a single virtual filesystem)。Union 文件系统是 Docker 镜像的基础。镜像可以通过分层来进行继承，基于基础镜像（没有父镜像），可以制作各种具体的应用镜像。

  特性：一次同时加载多个文件系统，但从外面看起来，只能看到一个文件系统，联合加载会把各层文件系统叠加起来，这样最终的文件系统会包含所有底层的文件和目录

  docker的镜像实际上由一层一层的文件系统组成，这种层级的文件系统UnionFS。

* Docker镜像加载原理

  1. bootfs加载内核到内存,加载完成后卸载bootfs

​		bootfs(boot file system)主要包含bootloader和kernel, bootloader主要是引导加载kernel, Linux刚启动时会加载bootfs文件系统，在Docker镜像的最底层是bootfs。这一层与我们典型的Linux/Unix系统是一样的，包含boot加载器和内核。当boot加载完成之后整个内核就都在内存中了，此时内存的使用权已由bootfs转交给内核，此时系统也会卸载bootfs。  

​		2. 挂载rootfs,提供linux额外工具包

​		rootfs (root file system) ，在bootfs之上。包含的就是典型 Linux 系统中的 /dev, /proc, /bin, /etc 等标准目录和文件。rootfs就是各种不同的操作系统发行版，比如Ubuntu，Centos等等。



## 2. Docker 容器

## 3. Docker 仓库



# 2.docker基础架构

* Registry
* Image
* Container

# 3.docker相关命令

- docker:

  ```shell
  attach    Attach to a running container                 # 当前 shell 下 attach 连接指定运行镜像  
  build     Build an image from a Dockerfile              # 通过 Dockerfile 定制镜像  
  commit    Create a new image from a container changes   # 提交当前容器为新的镜像  
  cp        Copy files/folders from the containers filesystem to the host path   #从容器中拷贝指定文件或者目录到宿主机中  
  create    Create a new container                        # 创建一个新的容器，同 run，但不启动容器  
  diff      Inspect changes on a container's filesystem   # 查看 docker 容器变化  
  events    Get real time events from the server          # 从 docker 服务获取容器实时事件  
  exec      Run a command in an existing container        # 在已存在的容器上运行命令  
  export    Stream the contents of a container as a tar archive   # 导出容器的内容流作为一个 tar 归档文件[对应 import ]  
  history   Show the history of an image                  # 展示一个镜像形成历史  
  images    List images                                   # 列出系统当前镜像  
  import    Create a new filesystem image from the contents of a tarball # 从tar包中的内容创建一个新的文件系统映像[对应export]  
  info      Display system-wide information               # 显示系统相关信息  
  inspect   Return low-level information on a container   # 查看容器详细信息  
  kill      Kill a running container                      # kill 指定 docker 容器  
  load      Load an image from a tar archive              # 从一个 tar 包中加载一个镜像[对应 save]  
  login     Register or Login to the docker registry server    # 注册或者登陆一个 docker 源服务器  
  logout    Log out from a Docker registry server          # 从当前 Docker registry 退出  
  logs      Fetch the logs of a container                 # 输出当前容器日志信息  
  port      Lookup the public-facing port which is NAT-ed to PRIVATE_PORT    # 查看映射端口对应的容器内部源端口  
  pause     Pause all processes within a container        # 暂停容器  
  ps        List containers                               # 列出容器列表  
  pull      Pull an image or a repository from the docker registry server   # 从docker镜像源服务器拉取指定镜像或者库镜像  
  push      Push an image or a repository to the docker registry server    # 推送指定镜像或者库镜像至docker源服务器  
  restart   Restart a running container                   # 重启运行的容器  
  rm        Remove one or more containers                 # 移除一个或者多个容器  
  rmi       Remove one or more images             # 移除一个或多个镜像[无容器使用该镜像才可删除，否则需删除相关容器才可继续或 -f 强制删除]  
  run       Run a command in a new container              # 创建一个新的容器并运行一个命令  
  save      Save an image to a tar archive                # 保存一个镜像为一个 tar 包[对应 load]  
  search    Search for an image on the Docker Hub         # 在 docker hub 中搜索镜像  
  start     Start a stopped containers                    # 启动容器  
  stop      Stop a running containers                     # 停止容器  
  tag       Tag an image into a repository                # 给源中镜像打标签  
  top       Lookup the running processes of a container   # 查看容器中运行的进程信息  
  unpause   Unpause a paused container                    # 取消暂停容器  
  version   Show the docker version information           # 查看 docker 版本号  
  wait      Block until a container stops, then print its exit code   # 截取容器停止时的退出状态值
  ```

  

# 4.docker Centos部署

* 更换安装源为国内

   ```shell
yum-config-manager \
--add-repo \
  http://mirrors.aliyun.com/docker-ce/linux/centos/docker-ce.repo
  ```

* 安装docker-ce版本

   ```shell
  yum install -y docker-ce
  ```

* 启动docker

  ```shell
  systemctl start docker && systemctl enable docker
  ```

* 配置docker

  ```shell
  cat > /etc/docker/daemon.json <<EOF
  {
    "registry-mirrors": ["http://hub-mirror.c.163.com"], ##网易云
    "exec-opts": ["native.cgroupdriver=systemd"],
    "log-driver": "json-file",
    "log-opts": {
      "max-size": "100m"
    }
  }
  EOF
  ```

  参数解析：

  exec-opts：配置cgroup组为systemd

  log-driver：将日志存储为json类型

  max-size：日志大小

* 重启docker服务

  ```shell
  systemctl daemon-reload && systemctl restart docker && systemctl enable docker
  ```

* 解决依赖冲突[参考]

  ```shell
  yum erase buildah #清理
  yum install -y yum-utils device-mapper-persistent-data lvm2 #安装依赖
  ```

* docker镜像加速

  ```shell
  cat /etc/sysconfig/docker
  other_args="--registry-mirror=http://hub-mirror.c.163.com"
  ```