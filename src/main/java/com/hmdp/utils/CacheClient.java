package com.hmdp.utils;


import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.RedisConstants.*;

@Slf4j
@Component
public class CacheClient {
    private final StringRedisTemplate stringRedisTemplate;

    public CacheClient(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    public void set(String key, Object value, long time, TimeUnit unit) {
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value), time, unit);
    }

    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        // 设置逻辑过期
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        // 写入Redis
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));
    }

    /**
     * 解决缓存穿透：数据库查不到时缓存空字符串，避免同一不存在的数据反复打数据库
     */
    public <R,ID> R queryWithPassThrough(
            String keyPrefix, ID id, Class<R> type, Function<ID,R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        // 1.从 Redis 查询商铺缓存
        String json = stringRedisTemplate.opsForValue().get(key);
        // 2.判断是否存在（null、空字符串、空白串都算未命中）
        if (StrUtil.isNotBlank(json)) {
            // 3.存在，反序列化后直接返回
            return JSONUtil.toBean(json, type);
        }
        // 缓存不为 null 但为空字符串，说明之前查过数据库且确认店铺不存在（空值缓存）
        if (json != null) {
            return null;
        }
        // 4.不存在，根据 id 查询数据库
        R r = dbFallback.apply(id);
        // 5.数据库也不存在：把空字符串写入 Redis，设置较短过期时间，防止缓存穿透
        if (r == null) {
            stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
            return null;
        }
        // 6.存在，写入 Redis 并设置过期时间
        this.set(key, r, time, unit);
        // 7.返回
        return r;
    }


    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);

    /**
     * 解决缓存击穿：互斥锁重建缓存
     * @param keyPrefix  缓存 key 前缀
     * @param id         数据 id（主键，类型任意）
     * @param type       返回结果类型（如 Shop.class）
     * @param dbFallback 回源查数据库的函数（如 this::getById）
     * @param time       缓存过期时间
     * @param unit       时间单位
     */
    public <R, ID> R queryWithMutexLock(
            String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        // 1.从 Redis 查询缓存
        String json = stringRedisTemplate.opsForValue().get(key);
        // 2.判断是否存在
        if (StrUtil.isNotBlank(json)) {
            // 3.存在，反序列化后直接返回
            return JSONUtil.toBean(json, type);
        }
        // 命中的是空字符串（空值缓存），说明数据不存在，直接返回 null
        if (json != null) {
            return null;
        }

        // 4.缓存未命中，准备重建缓存
        // 4.1.获取互斥锁（只有锁不存在时才能设置成功，保证并发下只有一个线程抢到）
        String lockKey = LOCK_SHOP_KEY + id;
        boolean isLock = tryLock(lockKey);
        // 4.2.判断是否获取成功
        if (!isLock) {
            // 4.3.获取锁失败：其他线程正在重建缓存，休眠 50ms 后重试（递归会重新先查缓存）
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
            return queryWithMutexLock(keyPrefix, id, type, dbFallback, time, unit);
        }

        // 抢到锁后再用 try/finally，确保只释放自己持有的锁，且异常时也能释放
        R r = null;
        try {
            // DoubleCheck：等锁期间其他线程可能已经重建完缓存，再查一次缓存
            json = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(json)) {
                return JSONUtil.toBean(json, type);
            }
            if (json != null) {
                return null;
            }

            // 4.4.获取锁成功，调用调用方传入的函数查询数据库
            r = dbFallback.apply(id);
            // 5.数据库不存在：缓存空值并返回 null
            if (r == null) {
                stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
                return null;
            }
            // 6.数据库存在：写入 Redis 并设置过期时间
            this.set(key, r, time, unit);
        } finally {
            // 7.释放互斥锁
            unlock(lockKey);
        }
        // 8.返回查询结果
        return r;
    }

    /**
     * 尝试获取互斥锁：利用 Redis setIfAbsent（SET key value NX EX）的原子性
     * 返回 true 表示抢到锁，false 表示锁已被其他线程占用
     */
    private boolean tryLock(String key) {
        Boolean flag = stringRedisTemplate.opsForValue().setIfAbsent(key, "1", LOCK_SHOP_TTL, TimeUnit.SECONDS);
        return flag != null && flag;
    }

    /**
     * 释放互斥锁
     */
    private void unlock(String key) {
        stringRedisTemplate.delete(key);
    }

    /**
     * 解决缓存击穿：逻辑过期 + 异步重建缓存
     * 注意：使用该方案前，热点数据需要通过 setWithLogicalExpire 提前预热到 Redis
     * @param keyPrefix  缓存 key 前缀
     * @param id         数据 id（主键，类型任意）
     * @param type       返回结果类型（如 Shop.class）
     * @param dbFallback 回源查数据库的函数（如 this::getById）
     * @param time       逻辑过期时间数值
     * @param unit       时间单位
     */
    public <R, ID> R queryWithLogicalExpire(
            String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        // 1.从 Redis 查询缓存
        String json = stringRedisTemplate.opsForValue().get(key);
        // 2.判断是否存在
        if (StrUtil.isBlank(json)) {
            // 3.缓存不存在（逻辑过期方案默认热点数据已提前预热），直接返回 null
            return null;
        }
        // 4. 命中，先把 json 反序列化为 RedisData，再把 data 转成目标类型 R
        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        // data 字段在 RedisData 中是 Object 类型，反序列化后实际是 JSONObject，需要再转成目标类型
        R r = JSONUtil.toBean((JSONObject) redisData.getData(), type);
        LocalDateTime expireTime = redisData.getExpireTime();
        // 5. 判断是否过期
        if (expireTime.isAfter(LocalDateTime.now())) {
            // 5.1. 未过期，直接返回数据
            return r;
        }
        // 5.2. 已过期，需要缓存重建
        // 6. 缓存重建
        // 6.1. 获取互斥锁
        String lockKey = LOCK_SHOP_KEY + id;
        boolean isLock = tryLock(lockKey);
        // 6.2. 判断是否获取锁成功
        if (isLock) {
            // 6.3. 成功，开启独立线程，异步实现缓存重建（不阻塞当前请求）
            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    // 查询数据库
                    R newR = dbFallback.apply(id);
                    // 重建缓存（写入带逻辑过期时间的 RedisData）
                    this.setWithLogicalExpire(key, newR, time, unit);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    // 释放锁
                    unlock(lockKey);
                }
            });
        }
        // 6.4. 返回过期的数据（无论是否抢到锁，都直接返回旧数据，保证高可用）
        return r;
    }







}
