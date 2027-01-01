package com.hmdp.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisConstants;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 *  服务实现类
 * </p>
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryShopTypeList() {
        String key = RedisConstants.CACHE_SHOP_TYPE_KEY;
        // 1.从Redis查询店铺类型缓存
        String shopTypeJson = stringRedisTemplate.opsForValue().get(key);
        // 2.判断缓存是否存在
        if (StrUtil.isNotBlank(shopTypeJson)) {
            // 3.存在，反序列化后直接返回
            List<ShopType> shopTypes = JSONUtil.toList(shopTypeJson, ShopType.class);
            return Result.ok(shopTypes);
        }
        // 4.不存在，按 sort 升序查询数据库
        List<ShopType> shopTypes = query().orderByAsc("sort").list();
        // 5.数据库也没有，返回空列表
        if (CollUtil.isEmpty(shopTypes)) {
            return Result.ok(Collections.emptyList());
        }
        // 6.存在，写入Redis并设置过期时间
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(shopTypes),
                RedisConstants.CACHE_SHOP_TYPE_TTL, TimeUnit.MINUTES);
        // 7.返回
        return Result.ok(shopTypes);
    }
}
