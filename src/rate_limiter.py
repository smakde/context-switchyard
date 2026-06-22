import time
import logging
from typing import Tuple
from redis.asyncio import Redis

logger = logging.getLogger(__name__)

class RedisTokenBucketRateLimiter:
    """Redis-backed atomic token-bucket rate limiter and session budget manager."""
    
    def __init__(self, redis_client: Redis):
        self.redis = redis_client

    async def check_rate_limit(
        self, 
        client_id: str, 
        capacity: int, 
        refill_rate: float, 
        cost: int = 1
    ) -> Tuple[bool, int]:
        """
        Validates requests against a rolling token-bucket rate limiter using an atomic Lua script.
        
        Args:
            client_id: Unique identifier for the client bucket.
            capacity: Maximum number of tokens in the bucket.
            refill_rate: Token refill rate per second.
            cost: Virtual token cost of the request.
            
        Returns:
            A tuple of (allowed, remaining_tokens).
        """
        now = time.time()
        bucket_key = f"rate_limit:{client_id}"
        
        lua_script = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local refill_rate = tonumber(ARGV[2])
        local cost = tonumber(ARGV[3])
        local now = tonumber(ARGV[4])

        local data = redis.call("HMGET", key, "tokens", "last_updated")
        local tokens = tonumber(data[1])
        local last_updated = tonumber(data[2])

        if not tokens then
            tokens = capacity - cost
            redis.call("HSET", key, "tokens", tokens, "last_updated", now)
            redis.call("EXPIRE", key, 3600)
            return {1, math.floor(tokens)}
        else
            local elapsed = now - last_updated
            local refill = elapsed * refill_rate
            tokens = math.min(capacity, tokens + refill)

            if tokens >= cost then
                tokens = tokens - cost
                redis.call("HSET", key, "tokens", tokens, "last_updated", now)
                redis.call("EXPIRE", key, 3600)
                return {1, math.floor(tokens)}
            else
                redis.call("HSET", key, "tokens", tokens, "last_updated", now)
                redis.call("EXPIRE", key, 3600)
                return {0, math.floor(tokens)}
            end
        end
        """
        try:
            allowed, remaining = await self.redis.eval(lua_script, 1, bucket_key, capacity, refill_rate, cost, now)
            return bool(allowed), remaining
        except Exception as e:
            logger.error(f"Redis rate_limit execution failed: {e}. Falling back to open state.")
            return True, capacity

    async def consume_budget(self, client_id: str, budget_limit: int, cost: int) -> Tuple[bool, int]:
        """
        Consumes virtual tokens from a non-refilling session/daily budget.
        
        Args:
            client_id: Unique identifier for the client session budget.
            budget_limit: Hard token limit for the session.
            cost: Tokens to consume.
            
        Returns:
            A tuple of (allowed, remaining_budget).
        """
        budget_key = f"budget:{client_id}"
        
        lua_script = """
        local key = KEYS[1]
        local budget_limit = tonumber(ARGV[1])
        local cost = tonumber(ARGV[2])

        local remaining = redis.call("GET", key)
        if not remaining then
            remaining = budget_limit
        else
            remaining = tonumber(remaining)
        end

        if remaining >= cost then
            remaining = remaining - cost
            redis.call("SET", key, remaining)
            redis.call("EXPIRE", key, 86400)
            return {1, remaining}
        else
            return {0, remaining}
        end
        """
        try:
            allowed, remaining = await self.redis.eval(lua_script, 1, budget_key, budget_limit, cost)
            return bool(allowed), remaining
        except Exception as e:
            logger.error(f"Redis budget execution failed: {e}. Falling back to open state.")
            return True, budget_limit
            
    async def reset_budget(self, client_id: str, budget_limit: int) -> None:
        """Resets the non-refilling session budget to the designated limit."""
        budget_key = f"budget:{client_id}"
        await self.redis.set(budget_key, budget_limit)
        await self.redis.expire(budget_key, 86400)
