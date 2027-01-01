package com.hmdp.service.impl;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisData;
import com.hmdp.utils.SystemConstants;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.*;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * <p>
 *  服务实现类
 * </p>
 */
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private CacheClient cacheClient;

    /**
     * 缓存重建线程池：逻辑过期方案中，抢到锁的线程用独立线程异步重建缓存
     */
    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);

    @Override
    public Result queryById(Long id) {
        // 缓存穿透方案：缓存空对象
//         Shop shop = cacheClient.
//                 queryWithPassThrough(CACHE_SHOP_KEY,id,Shop.class,this::getById,CACHE_SHOP_TTL,MILLISECONDS);

        // 缓存击穿方案：互斥锁重建缓存（当前启用）
//        Shop shop = cacheClient.
//                queryWithMutexLock(CACHE_SHOP_KEY,id,Shop.class,this::getById,CACHE_SHOP_TTL,MILLISECONDS);

        // 缓存击穿方案：加逻辑过期时间重建缓存（当前启用）
        Shop shop = cacheClient.
                queryWithLogicalExpire(CACHE_SHOP_KEY,id,Shop.class,this::getById,CACHE_SHOP_TTL,MILLISECONDS);


        if (shop == null) {
            return Result.fail("店铺不存在！");
        }
        return Result.ok(shop);
    }

    @Override
    public Result queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        // 1.判断是否需要根据坐标查询
        if (x == null || y == null) {
            // 不需要坐标查询，按数据库分页查询
            Page<Shop> page = query()
                    .eq("type_id", typeId)
                    .page(new Page<>(current, SystemConstants.DEFAULT_PAGE_SIZE));
            return Result.ok(page.getRecords());
        }
        // 2.计算分页参数
        int from = (current - 1) * SystemConstants.DEFAULT_PAGE_SIZE;
        int end = current * SystemConstants.DEFAULT_PAGE_SIZE;
        // 3.查询 Redis GEO，按距离排序并分页（半径 5000 米）
        String key = SHOP_GEO_KEY + typeId;
        GeoResults<RedisGeoCommands.GeoLocation<String>> results = stringRedisTemplate.opsForGeo()
                .search(
                        key,
                        GeoReference.fromCoordinate(x, y),
                        new Distance(5000),
                        RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs()
                                .includeDistance()
                                .limit(end)
                );
        // 4.解析结果
        if (results == null) {
            return Result.ok(Collections.emptyList());
        }
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> list = results.getContent();
        if (list.size() <= from) {
            // 没有下一页数据
            return Result.ok(Collections.emptyList());
        }
        // 4.1 截取 from ~ end 的部分，记录店铺 id 和距离
        List<Long> ids = new ArrayList<>(list.size());
        Map<String, Distance> distanceMap = new HashMap<>(list.size());
        list.stream().skip(from).forEach(result -> {
            String shopIdStr = result.getContent().getName();
            ids.add(Long.valueOf(shopIdStr));
            distanceMap.put(shopIdStr, result.getDistance());
        });
        // 5.根据 id 查询店铺，并保持 GEO 查询的距离顺序
        String idStr = StrUtil.join(",", ids);
        List<Shop> shops = query()
                .in("id", ids)
                .last("ORDER BY FIELD(id," + idStr + ")")
                .list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        return Result.ok(shops);
    }

    /**
     * 缓存击穿方案：加逻辑过期时间重建缓存
     * @param id
     */

//    public Shop queryWithLogicalExpire(Long id) {
//        String key = CACHE_SHOP_KEY + id;
//        // 1.从 Redis 查询商铺缓存
//        String shopJson = stringRedisTemplate.opsForValue().get(key);
//        // 2.判断是否存在
//        if (StrUtil.isBlank(shopJson)) {
//            // 3.缓存不存在（逻辑过期方案默认热点数据已提前预热），直接返回 null
//            return null;
//        }
//        // 4. 命中，需要先把 json 反序列化为 RedisData 和 Shop 对象
//        RedisData redisData = JSONUtil.toBean(shopJson, RedisData.class);
//        // data 字段在 RedisData 中是 Object 类型，反序列化后实际是 JSONObject，需要再转成 Shop
//        Shop shop = JSONUtil.toBean((JSONObject) redisData.getData(), Shop.class);
//        LocalDateTime expireTime = redisData.getExpireTime();
//        // 5. 判断是否过期
//        if (expireTime.isAfter(LocalDateTime.now())) {
//            // 5.1. 未过期，直接返回店铺信息
//            return shop;
//        }
//        // 5.2. 已过期，需要缓存重建
//        // 6. 缓存重建
//        // 6.1. 获取互斥锁
//        String lockKey = LOCK_SHOP_KEY + id;
//        boolean isLock = tryLock(lockKey);
//        // 6.2. 判断是否获取锁成功
//        if (isLock) {
//            // 6.3. 成功，开启独立线程，异步实现缓存重建（不阻塞当前请求）
//            CACHE_REBUILD_EXECUTOR.submit(() -> {
//                try {
//                    // 重建缓存
//                    this.saveShop2Redis(id, 20L);
//                } catch (Exception e) {
//                    throw new RuntimeException(e);
//                } finally {
//                    // 释放锁
//                    unlock(lockKey);
//                }
//            });
//        }
//        // 6.4. 返回过期的商铺信息（无论是否抢到锁，都直接返回旧数据，保证高可用）
//        return shop;
//    }

    /**
     * 解决缓存穿透：数据库查不到时缓存空字符串，避免同一不存在的数据反复打数据库
     */
//    public Shop queryWithPassThrough(Long id) {
//        String key = CACHE_SHOP_KEY + id;
//        // 1.从 Redis 查询商铺缓存
//        String shopJson = stringRedisTemplate.opsForValue().get(key);
//        // 2.判断是否存在（null、空字符串、空白串都算未命中）
//        if (StrUtil.isNotBlank(shopJson)) {
//            // 3.存在，反序列化后直接返回
//            return JSONUtil.toBean(shopJson, Shop.class);
//        }
//        // 缓存不为 null 但为空字符串，说明之前查过数据库且确认店铺不存在（空值缓存）
//        if (shopJson != null) {
//            return null;
//        }
//        // 4.不存在，根据 id 查询数据库
//        Shop shop = getById(id);
//        // 5.数据库也不存在：把空字符串写入 Redis，设置较短过期时间，防止缓存穿透
//        if (shop == null) {
//            stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
//            return null;
//        }
//        // 6.存在，写入 Redis 并设置过期时间
//        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(shop), CACHE_SHOP_TTL, TimeUnit.MINUTES);
//        // 7.返回
//        return shop;
//    }
    /**
     * 解决缓存击穿：热点 key 过期时只让一个线程查库重建缓存，其他线程等待后重试
     */
//    public Shop queryWithMutexLock(Long id) {
//        String key = CACHE_SHOP_KEY + id;
//        // 1.从 Redis 查询商铺缓存
//        String shopJson = stringRedisTemplate.opsForValue().get(key);
//        // 2.判断是否存在
//        if (StrUtil.isNotBlank(shopJson)) {
//            // 3.存在，反序列化后直接返回
//            return JSONUtil.toBean(shopJson, Shop.class);
//        }
//        // 命中的是空字符串（空值缓存），说明店铺不存在，直接返回 null
//        if (shopJson != null) {
//            return null;
//        }
//
//        // 4.缓存未命中，准备重建缓存
//        // 4.1.获取互斥锁（只有锁不存在时才能设置成功，保证并发下只有一个线程抢到）
//        String lockKey = LOCK_SHOP_KEY + id;
//        boolean isLock = tryLock(lockKey);
//        // 4.2.判断是否获取成功
//        if (!isLock) {
//            // 4.3.获取锁失败：其他线程正在重建缓存，休眠 50ms 后重试（递归会重新先查缓存）
//            try {
//                Thread.sleep(50);
//            } catch (InterruptedException e) {
//                Thread.currentThread().interrupt();
//                return null;
//            }
//            return queryWithMutexLock(id);
//        }
//
//        // 抢到锁后，无论成功失败都要释放锁，避免死锁
//        Shop shop = null;
//        try {
//            // DoubleCheck：等锁期间其他线程可能已经重建完缓存，再查一次缓存
//            shopJson = stringRedisTemplate.opsForValue().get(key);
//            if (StrUtil.isNotBlank(shopJson)) {
//                return JSONUtil.toBean(shopJson, Shop.class);
//            }
//            if (shopJson != null) {
//                return null;
//            }
//
//            // 4.4.获取锁成功，根据 id 查询数据库
//            shop = getById(id);
//            // 5.数据库不存在：缓存空值并返回 null
//            if (shop == null) {
//                stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
//                return null;
//            }
//            // 6.数据库存在：写入 Redis 并设置过期时间
//            stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(shop), CACHE_SHOP_TTL, TimeUnit.MINUTES);
//        } finally {
//            // 7.释放互斥锁
//            unlock(lockKey);
//        }
//        // 8.返回查询结果
//        return shop;
//    }

    public void saveShop2Redis(Long id, Long expireSeconds) {
        // 1.查询店铺数据
        Shop shop = getById(id);
        // 2.封装逻辑过期时间
        RedisData redisData = new RedisData();
        redisData.setData(shop);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(expireSeconds));
        // 3.写入Redis
        stringRedisTemplate.opsForValue().set(CACHE_SHOP_KEY + id, JSONUtil.toJsonStr(redisData));
    }




    /**
     * 尝试获取互斥锁：利用 Redis setIfAbsent（SET key value NX EX）的原子性
     * 返回 true 表示抢到锁，false 表示锁已被其他线程占用
     */
//    private boolean tryLock(String key) {
//        Boolean flag = stringRedisTemplate.opsForValue().setIfAbsent(key, "1", LOCK_SHOP_TTL, TimeUnit.SECONDS);
//        return flag != null && flag;
//    }
//
//    /**
//     * 释放互斥锁
//     */
//    private void unlock(String key) {
//        stringRedisTemplate.delete(key);
//    }

    @Override
    public Result update(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空");
        }
        // 1.更新数据库
        updateById(shop);
        // 2.删除缓存（等下次查询时再重新加载最新数据，避免缓存与数据库不一致）
        stringRedisTemplate.delete(CACHE_SHOP_KEY + id);
        // 3.返回
        return Result.ok();
    }
}
