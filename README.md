# 社区生活服务平台（Community Life Service Platform）

基于 Spring Boot + MyBatis-Plus + MySQL + Redis 的本地生活服务平台后端，配套前端静态页面，覆盖商铺缓存、优惠券秒杀、探店笔记、点赞排行榜、好友关注等核心业务场景，重点实践 Redis 在高并发场景下的应用。

## 技术栈

- **后端**：Java、Spring Boot 2.3、MyBatis-Plus、Maven
- **数据库**：MySQL
- **缓存 / 中间件**：Redis、Redisson、Lua、Redis Stream
- **前端**：Vue 2、Axios、Element UI（静态页面位于 `frontend/`）
- **部署与压测**：Nginx、JMeter

## 功能模块

- **短信登录与会话共享**：Redis 存储登录 token，ThreadLocal 保存用户上下文，双拦截器完成 token 续期与登录校验。
- **商铺缓存优化**：封装通用 `CacheClient`，使用空值缓存解决缓存穿透，互斥锁 / 逻辑过期 + 线程池异步重建解决缓存击穿，更新采用先更新数据库再删除缓存策略。
- **优惠券秒杀**：
  - Redis 预热库存，Lua 脚本原子完成库存与一人一单校验、扣减库存并写入订单消息；
  - Redis Stream 消费者组异步消费订单消息落库，异常从 `pending-list` 重试并通过 `XACK` 确认；
  - 数据库 `stock > 0` 乐观锁兜底防止超卖；
  - 对比实现 `synchronized`、基于 Redis 的 `SimpleRedisLock`（UUID + Lua 释放）与 Redisson 可重入锁。
- **探店笔记与点赞**：Redis ZSet 实现点赞 / 取消点赞、点赞数同步与按点赞时间排序的 Top5 点赞榜。
- **好友关注**：Redis Set 存储关注列表，`SINTER` 实现共同关注查询。
- **周边与统计（扩展）**：GEO 附近商户、BitMap 签到统计、HyperLogLog UV 统计。

## 目录结构

```
hm-dianping
├─ src/main/java/com/hmdp       # 后端源码（controller / service / mapper / config / utils）
├─ src/main/resources
│  ├─ application.yaml          # 公共配置（敏感信息通过环境变量注入）
│  ├─ seckill.lua               # 秒杀资格校验 + 发送订单消息脚本
│  ├─ unlock.lua                # 分布式锁安全释放脚本
│  ├─ db/hmdp.sql               # 数据库初始化脚本
│  └─ mapper                    # MyBatis XML
├─ frontend                     # 前端静态页面
├─ deploy/nginx.conf            # Nginx 反向代理示例配置
└─ pom.xml
```

## 本地运行

### 1. 环境准备

- JDK 8+、Maven 3.6+
- MySQL 5.7 / 8.0
- Redis 5.0+（需支持 Stream，建议 Redis 5+）
- Nginx（运行前端页面）

### 2. 初始化数据库

创建数据库 `hm_dianping`，并导入 `src/main/resources/db/hmdp.sql`：

```bash
mysql -uroot -p -e "CREATE DATABASE IF NOT EXISTS hm_dianping DEFAULT CHARSET utf8mb4;"
mysql -uroot -p hm_dianping < src/main/resources/db/hmdp.sql
```

### 3. 配置 MySQL 与 Redis

公共配置位于 `src/main/resources/application.yaml`，敏感信息通过环境变量注入：

| 环境变量 | 说明 | 默认值 |
| --- | --- | --- |
| `MYSQL_HOST` | MySQL 主机 | `localhost` |
| `MYSQL_PORT` | MySQL 端口 | `3306` |
| `MYSQL_USER` | MySQL 用户名 | `root` |
| `MYSQL_PASSWORD` | MySQL 密码 | 空 |
| `REDIS_HOST` | Redis 主机 | `localhost` |
| `REDIS_PORT` | Redis 端口 | `6379` |
| `REDIS_PASSWORD` | Redis 密码 | 空 |

也可以在项目本地新建 `src/main/resources/application-local.yaml`（已在 `.gitignore` 中忽略）填写本地连接信息：

```yaml
spring:
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/hm_dianping?useSSL=false&serverTimezone=UTC
    username: root
    password: your_password
  redis:
    host: 127.0.0.1
    port: 6379
    password: your_password
```

### 4. 初始化 Redis 数据

秒杀功能依赖 Redis 库存 key 和 Stream 消费者组，首次启动前执行：

```bash
redis-cli -h <redis-host> -p 6379 -a <redis-password>
```

```redis
# 以优惠券 10 为例，库存数量与数据库保持一致
SET seckill:stock:10 100

# 创建 Stream 消费者组（消费者组名 g1）
XGROUP CREATE stream.orders g1 0 MKSTREAM
```

### 5. 启动后端

```bash
mvn spring-boot:run
```

默认启动在 `http://localhost:8081`。

### 6. 启动前端

将 `frontend/` 目录复制到 Nginx 的 `html/hmdp` 下，参考 `deploy/nginx.conf` 配置：

- 前端页面：`http://localhost:8080`
- `/api` 请求由 Nginx 转发至后端 `http://127.0.0.1:8081`（并去掉 `/api` 前缀）

修改 Nginx 配置后重载：

```bash
nginx -t
nginx -s reload
```

## 说明

- 项目为学习实践项目，配置中不包含任何生产环境密钥；请通过环境变量或本地忽略的 `application-local.yaml` 管理自己的连接信息。
- 前端静态资源仅用于页面展示，接口均由后端提供。
