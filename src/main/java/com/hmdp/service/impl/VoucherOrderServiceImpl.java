package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.aop.framework.AopContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * <p>
 *  服务实现类
 * </p>
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    RedissonClient redissonClient;

    /**
     * 秒杀资格判断的 Lua 脚本：原子校验库存、一人一单并扣减库存
     */
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;
    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    @PostConstruct
    private void init(){
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
    }

    private class VoucherOrderHandler implements Runnable {

        private final String queueName = "stream.orders";

        @Override
        public void run() {
            while (true) {
                try {
                    // 1.获取消息队列中的订单信息
                    // XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1", "c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );
                    // 2.判断消息获取是否成功
                    // 2.1.如果获取失败，说明没有消息，继续下一次循环
                    if (list == null || list.isEmpty()) {
                        continue;
                    }
                    // 3.如果获取成功，可以下单
                    // 3.1.解析消息中的订单信息
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    // 3.2.异步下单
                    handleVoucherOrder(voucherOrder);
                    // 4.ACK确认  XACK stream.orders g1 id
                    stringRedisTemplate.opsForStream().acknowledge(queueName, "g1", record.getId());
                } catch (Exception e) {
                    // 处理异常时，可能消息已读取但未 ACK，进入 pending-list 重试
                    log.error("处理秒杀订单失败:{}", e.getMessage());
                    handlePendingList();
                }
            }
        }

        /**
         * 处理 pending-list 中已读取但未确认的消息，避免下单失败丢单
         */
        private void handlePendingList() {
            while (true) {
                try {
                    // 1.获取 pending-list 中的订单信息
                    // XREADGROUP GROUP g1 c1 COUNT 1 STREAMS stream.orders 0
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1", "c1"),
                            StreamReadOptions.empty().count(1),
                            StreamOffset.create(queueName, ReadOffset.from("0"))
                    );
                    // 2.判断消息获取是否成功，没有 pending 消息则结束循环
                    if (list == null || list.isEmpty()) {
                        break;
                    }
                    // 3.解析消息中的订单信息并下单
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    handleVoucherOrder(voucherOrder);
                    // 4.ACK确认
                    stringRedisTemplate.opsForStream().acknowledge(queueName, "g1", record.getId());
                } catch (Exception e) {
                    log.error("处理pending-list订单失败:{}", e.getMessage());
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }
    }


//    private BlockingQueue<VoucherOrder> orderTasks = new ArrayBlockingQueue<>(1024 * 1024);
//
//    private class VoucherOrderHandler implements Runnable{
//
//        @Override
//        public void run() {
//            while (true) {
//                try {
//                    VoucherOrder voucherOrder = orderTasks.take();
//                    handleVoucherOrder(voucherOrder);
//                }catch (Exception e){
//                    log.error("处理秒杀订单失败:{}", e.getMessage());
//                }
//
//            }
//        }
//    }

    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        //获取用户
        Long userId = voucherOrder.getUserId();
        // 创建锁对象
        //SimpleRedisLock lock = new SimpleRedisLock("order:" + userId, stringRedisTemplate);
        RLock lock = redissonClient.getLock("lock:order:" + userId);

        // 获取锁失败，说明该用户已有请求正在下单
        if (!lock.tryLock()) {
            log.error("用户已有请求正在下单");
            return ;
        }
        try {
            proxy.createVoucherOrder(voucherOrder);
        } finally {
            // 释放锁
            lock.unlock();
        }
    }

    private volatile IVoucherOrderService proxy;

    @Override
    public Result seckillVoucher(Long voucherId) {

        // 获取用户
        Long userId = UserHolder.getUser().getId();
        // 订单id
        long orderId = redisIdWorker.nextId("order");
        // 获取代理对象（异步线程中无法通过 AopContext 获取，必须提前准备好）
        proxy = (IVoucherOrderService) AopContext.currentProxy();
        // 1.执行lua脚本：原子校验库存/一人一单，扣库存并向 stream.orders 发送订单消息
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        // 2.判断结果是否为0
        int r = result.intValue();
        if (r != 0) {
            // 2.1.不为0，代表没有购买资格
            return Result.fail(r == 1 ? "库存不足" : "不允许重复下单");
        }
        // 3.返回订单id（订单信息已由 Lua 写入 Redis Stream，由后台线程异步落库）
        return Result.ok(orderId);
    }

    /*
     * 【方案一：Redis + Lua + 阻塞队列，异步下单】
     * 流程：
     * 1. 请求线程执行 seckill.lua，在 Redis 中原子完成“库存判断、一人一单判断、扣库存、记录下单用户”；
     * 2. 脚本返回 1 表示库存不足，返回 2 表示重复下单，直接返回失败；
     * 3. 返回 0 表示有购买资格：生成订单 id，组装 VoucherOrder 放入阻塞队列，立即返回订单 id；
     * 4. 后台线程 VoucherOrderHandler 从队列取出订单，获取代理对象后异步调用 createVoucherOrder 入库。
     * 优点：Redis 原子校验，性能高、不超卖、不重复下单；缺点：内存队列重启会丢任务，所以后面改用 Redis Stream。
     */
//    @Override
//    public Result seckillVoucher(Long voucherId) {
//
//        // 获取用户
//        Long userId = UserHolder.getUser().getId();
//        // 1.执行lua脚本
//        Long result = stringRedisTemplate.execute(
//                SECKILL_SCRIPT,
//                Collections.emptyList(),
//                voucherId.toString(), userId.toString()
//        );
//        // 2.判断结果是否为0
//        int r = result.intValue();
//        if(r != 0) {
//            // 2.1.不为0，代表没有购买资格
//            return Result.fail(r == 1 ? "库存不足" : "不允许重复下单");
//        }
//        // 2.2.为0，有购买资格，把下单信息保存到阻塞队列
//        VoucherOrder voucherOrder = new VoucherOrder();
//          2.3.订单id
//        long orderId = redisIdWorker.nextId("order");
//        voucherOrder.setId(orderId);
//          2.4.用户id
//        voucherOrder.setUserId(userId);
//        // 2.5.代金券id
//        voucherOrder.setVoucherId(voucherId);
//        // 2.6.获取代理对象（异步线程中无法再通过 AopContext 获取，必须在放入队列前准备好）
//        proxy = (IVoucherOrderService) AopContext.currentProxy();
//        // 2.7.放入阻塞队列，等待异步线程处理
//        orderTasks.add(voucherOrder);
//        // 3.返回订单id
//        return Result.ok(orderId);
//
//
//    }

    /*
     * 【方案二：Redisson 分布式锁 + 事务，同步下单】
     * 流程：
     * 1. 先查秒杀券，校验券存在、秒杀开始/结束时间、库存；
     * 2. 以 userId 为维度用 Redisson 获取分布式锁，抢锁失败说明该用户有请求正在下单，直接返回；
     * 3. 在锁内通过 Spring 代理调用 createVoucherOrder（@Transactional），完成一人一单校验、
     *    乐观锁扣库存（stock > 0）和保存订单，事务提交完成后才释放锁；
     * 4. 注意：类上不能加 @Transactional，否则锁会比事务先释放，并发下仍会重复下单。
     * 缺点：数据库和锁交互多，性能不如方案一；锁只作用于当前业务线程，适合并发量较小的场景。
     */
//    @Override
//    public Result seckillVoucher(Long voucherId) {
//        //查询优惠券
//        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
//        //优惠券不存在（id 错误，或该优惠券不是秒杀券）
//        if (voucher == null) {
//            return Result.fail("秒杀券不存在");
//        }
//        //判断秒杀是否开始
//        if (voucher.getBeginTime().isAfter(LocalDateTime.now())) {
//            return Result.fail("秒杀尚未开始");
//        }
//        //判断秒杀是否结束
//        if (voucher.getEndTime().isBefore(LocalDateTime.now())) {
//            return Result.fail("秒杀已结束");
//        }
//        //判断库存是否足够
//        if (voucher.getStock() <= 0) {
//            return Result.fail("库存不足");
//        }
//
//        Long userId = UserHolder.getUser().getId();
//
//        // 创建锁对象
//        //SimpleRedisLock lock = new SimpleRedisLock("order:" + userId, stringRedisTemplate);
//        RLock lock = redissonClient.getLock("lock:order:" + userId);
//
//        // 获取锁失败，说明该用户已有请求正在下单
//        if (!lock.tryLock()) {
//            return Result.fail("不允许重复下单");
//        }
//        try {
//            // 获取代理对象（事务），锁要包住代理调用，保证事务提交后才释放锁
//            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
//            return proxy.createVoucherOrder(voucherId);
//        } finally {
//            // 释放锁
//            lock.unlock();
//        }
//    }

    @Override
    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        // 一人一单
        Long userId = voucherOrder.getUserId();
        int count = query().eq("user_id", userId).eq("voucher_id", voucherOrder.getVoucherId()).count();
        if (count > 0) {
            log.error("不允许重复下单");
            return;
        }

        // 扣减库存（乐观锁：stock > 0 才扣）
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherOrder.getVoucherId()).gt("stock", 0)
                .update();
        if (!success) {
            log.error("库存不足");
            return;
        }

        // 生成订单（订单 id、用户 id、优惠券 id 已在 seckillVoucher 中设置好）
        save(voucherOrder);
    }

}
