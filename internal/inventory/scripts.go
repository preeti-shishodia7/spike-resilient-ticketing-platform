package inventory

import "github.com/redis/go-redis/v9"

// Every script is one atomic step in Redis (docs/02 §2.4): check and change in one
// round trip, so concurrent buyers can never take the same unit.

// KEYS: stock, held, userUnits, idemKey, holdKey, expiry
// ARGV: qty, perUserLimit, holdID, userID, itemID, ttlMs, nowMs
// → {1, holdID} held | {2, priorHoldID} replay | {3, ”} limit | {0, ”} sold out
var reserveLua = redis.NewScript(`
local prior = redis.call('GET', KEYS[4])
if prior then return {2, prior} end
local qty, limit = tonumber(ARGV[1]), tonumber(ARGV[2])
if tonumber(redis.call('GET', KEYS[3]) or '0') + qty > limit then return {3, ''} end
if tonumber(redis.call('GET', KEYS[1]) or '0') < qty then return {0, ''} end
redis.call('DECRBY', KEYS[1], qty)
redis.call('INCRBY', KEYS[2], qty)
redis.call('INCRBY', KEYS[3], qty)
local exp = tonumber(ARGV[7]) + tonumber(ARGV[6])
redis.call('HSET', KEYS[5], 'user', ARGV[4], 'item', ARGV[5], 'qty', qty, 'state', 'HELD', 'expires', exp)
redis.call('ZADD', KEYS[6], exp, ARGV[3])
redis.call('SET', KEYS[4], ARGV[3], 'PX', 600000)
return {1, ARGV[3]}`)

// HELD → IN_PAYMENT. An IN_PAYMENT hold is never released by time, only by the order outcome.
// KEYS: holdKey, expiry   ARGV: holdID, userID
// → {code, qty}: 0 gone/expired, 1 ok, 2 already in payment, 4 not yours.
var checkoutLua = redis.NewScript(`
local h = redis.call('HMGET', KEYS[1], 'user', 'state', 'qty')
if not h[1] then return {0, 0} end
if h[1] ~= ARGV[2] then return {4, 0} end
if h[2] == 'IN_PAYMENT' then return {2, 0} end
redis.call('HSET', KEYS[1], 'state', 'IN_PAYMENT')
redis.call('ZREM', KEYS[2], ARGV[1])
return {1, tonumber(h[3])}`)

// Undo checkoutLua when the Kafka write failed, so the hold can still expire.
// KEYS: holdKey, expiry   ARGV: holdID
var uncheckoutLua = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'state') ~= 'IN_PAYMENT' then return 0 end
redis.call('HSET', KEYS[1], 'state', 'HELD')
redis.call('ZADD', KEYS[2], redis.call('HGET', KEYS[1], 'expires'), ARGV[1])
return 1`)

// Held → sold. Idempotent: a second call finds no hold and returns 0.
// KEYS: holdKey, expiry   ARGV: holdID
var confirmLua = redis.NewScript(`
local h = redis.call('HMGET', KEYS[1], 'item', 'qty')
if not h[1] then return 0 end
redis.call('DECRBY', 'inv:' .. h[1] .. ':held', h[2])
redis.call('INCRBY', 'inv:' .. h[1] .. ':sold', h[2])
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return tonumber(h[2])`)

// Units go back to the pool (hold expired, cancelled, or order failed). Idempotent.
// KEYS: holdKey, expiry   ARGV: holdID, requiredState (” = any)
var releaseLua = redis.NewScript(`
local h = redis.call('HMGET', KEYS[1], 'item', 'user', 'qty', 'state')
if not h[1] then redis.call('ZREM', KEYS[2], ARGV[1]) return 0 end
if ARGV[2] ~= '' and h[4] ~= ARGV[2] then return 0 end
redis.call('INCRBY', 'inv:' .. h[1] .. ':stock', h[3])
redis.call('DECRBY', 'inv:' .. h[1] .. ':held', h[3])
redis.call('DECRBY', 'user:' .. h[1] .. ':' .. h[2], h[3])
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return tonumber(h[3])`)
