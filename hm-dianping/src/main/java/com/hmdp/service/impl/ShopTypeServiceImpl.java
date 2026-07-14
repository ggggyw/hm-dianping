package com.hmdp.service.impl;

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
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryByTypeList() {
        // 1. 先从Redis中查询缓存
        String cacheKey = RedisConstants.CACHE_SHOP_TYPE_KEY;
        List<String> jsonList = stringRedisTemplate.opsForList().range(cacheKey, 0, -1);
        
        // 2. 判断缓存是否存在
        if (jsonList != null && !jsonList.isEmpty()) {
            // 3. 缓存存在，直接返回
            List<ShopType> typeList = jsonList.stream()
                .map(json -> JSONUtil.toBean(json, ShopType.class))
                .collect(java.util.stream.Collectors.toList());
            return Result.ok(typeList);
        }
        
        // 4. 缓存不存在，查询数据库
        List<ShopType> typeList = query().orderByAsc("sort").list();
        
        // 5. 判断数据库查询结果
        if (typeList == null || typeList.isEmpty()) {
            return Result.ok(null);
        }
        
        // 6. 将数据写入Redis缓存（存储为JSON列表）
        for (ShopType type : typeList) {
            stringRedisTemplate.opsForList().rightPush(cacheKey, JSONUtil.toJsonStr(type));
        }
        
        // 7. 返回结果
        return Result.ok(typeList);
    }
}
