-- claim_interaction_usage.lua
-- 原子抢占 Gemini Interaction 用量结算资格（仅首次成功）。
-- KEYS[1] = interaction binding Redis Hash key
-- ARGV[1] = 兜底过期时间（毫秒，仅当原 key 无有效 TTL 时使用）
-- 返回: 1 (首次抢占成功) / 0 (记录不存在或已结算)

local key = KEYS[1]
local ttl_ms = tonumber(ARGV[1]) or 0

if redis.call('EXISTS', key) == 0 then
    return 0
end

if redis.call('HGET', key, 'usage_settled') == '1' then
    return 0
end

redis.call('HSET', key, 'usage_settled', '1')
if redis.call('PTTL', key) <= 0 and ttl_ms > 0 then
    redis.call('PEXPIRE', key, ttl_ms)
end

return 1
