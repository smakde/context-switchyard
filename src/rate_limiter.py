import time
import logging
from typing import Tuple
from redis.asyncio import Redis

logger = logging.getLogger(__name__)

class RedisTokenBucketRateLimiter:
    """
    A Redis-backed token bucket rate limiter and budget tracker.
    
    This class manages:
    1. Request-rate limit: Refilled continuously using token bucket algorithm.
    2. Session token/cost budget: A hard budget consumed on each tool invocation,
       with no automatic refill (must be explicitly reset or has a TTL).
    """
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
        Check if the client has enough tokens for the rate limit.
        Returns:
            Tuple[bool, int]: (is_allowed, remaining_tokens)
            
        - `capacity`: Maximum bucket size (e.g., 60 tokens).
        - `refill_rate`: How many tokens are added per second (e.g., 1.0 token/sec = 60/min).
        - `cost`: Tokens consumed per request (default 1).
        """
        now = time.time()
        bucket_key = f"rate_limit:{client_id}"
        
        # We store bucket values as hash fields: "tokens" and "last_updated"
        # Since we want atomic execution, we can use a Redis transaction/pipeline or a Lua script.
        # Lua script ensures atomicity and avoids race conditions.
        lua_script = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local refill_rate = tonumber(ARGV[2])
        local cost = tonumber(ARGV[3])
        local now = tonumber(ARGV[4])

        -- Get existing values
        local data = redis.call("HMGET", key, "tokens", "last_updated")
        local tokens = tonumber(data[1])
        local last_updated = tonumber(data[2])

        if not tokens then
            -- First request
            tokens = capacity - cost
            redis.call("HMSET", key, "tokens", tokens, "last_updated", now)
            redis.call("EXPIRE", key, 3600) -- expire in 1 hour if idle
            return {1, math.floor(tokens)}
        else
            -- Calculate refill
            local elapsed = now - last_updated
            local refill = elapsed * refill_rate
            tokens = math.min(capacity, tokens + refill)

            if tokens >= cost then
                tokens = tokens - cost
                redis.call("HMSET", key, "tokens", tokens, "last_updated", now)
                redis.call("EXPIRE", key, 3600)
                return {1, math.floor(tokens)}
            else
                -- Not enough tokens, save current state with refilled (but not decremented) tokens
                redis.call("HMSET", key, "tokens", tokens, "last_updated", now)
                redis.call("EXPIRE", key, 3600)
                return {0, math.floor(tokens)}
            end
        end
        """
        try:
            allowed, remaining = await self.redis.eval(lua_script, 1, bucket_key, capacity, refill_rate, cost, now)
            return bool(allowed), remaining
        except Exception as e:
            logger.error(f"Error checking rate limit in Redis: {e}. Falling back to allowing request.")
            # Fail-open if Redis is down
            return True, capacity

    async def consume_budget(self, client_id: str, budget_limit: int, cost: int) -> Tuple[bool, int]:
        """
        Tracks a session token budget. Unlike request rate-limiting, the budget does not refill.
        This prevents runaway loops consuming expensive resources/tokens.
        Returns:
            Tuple[bool, int]: (is_allowed, remaining_budget)
        """
        budget_key = f"budget:{client_id}"
        
        lua_script = """
        local key = KEYS[1]
        local budget_limit = tonumber(ARGV[1])
        local cost = tonumber(ARGV[2])

        local remaining = redis.call("GET", key)
        if not remaining then
            -- Initialize budget
            remaining = budget_limit
        else
            remaining = tonumber(remaining)
        end

        if remaining >= cost then
            remaining = remaining - cost
            redis.call("SET", key, remaining)
            redis.call("EXPIRE", key, 86400) -- expire after 1 day
            return {1, remaining}
        else
            return {0, remaining}
        end
        """
        try:
            allowed, remaining = await self.redis.eval(lua_script, 1, budget_key, budget_limit, cost)
            return bool(allowed), remaining
        except Exception as e:
            logger.error(f"Error checking budget in Redis: {e}. Falling back to allowing request.")
            return True, budget_limit
            
    async def reset_budget(self, client_id: str, budget_limit: int) -> None:
        """Manually reset budget for a client."""
        budget_key = f"budget:{client_id}"
        await self.redis.set(budget_key, budget_limit)
        await self.redis.expire(budget_key, 86400)
