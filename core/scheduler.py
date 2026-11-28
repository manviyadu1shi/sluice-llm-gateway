"""Fair dispatch of batch chunks across teams, using Redis Streams.

Each team has its own stream (`sluice:batch:stream:<team>`) read through one
consumer group, so a delivered-but-unacknowledged message stays in the group's
pending list until a worker acknowledges it, or the reaper reclaims it.

Fairness follows the Virtual Token Counter idea. Every team has a counter of
tokens served, divided by its scheduling weight. A worker always takes the next
chunk from the backlogged team with the LOWEST counter, so a team that has had
less than its share goes first. A team with weight 2 is charged half per token,
so it gets about twice the throughput. When an idle team becomes backlogged
again, its counter is lifted to the current minimum: being idle does not bank
credit that would later let it monopolise the workers.

Picking (choose a team, then read one message from its stream) is a single Lua
script, so two workers can never both decide from the same stale counters.
`mode="fifo"` picks the team whose next message is oldest instead. It exists
only as a baseline to show what fairness buys.

The scripts build stream key names themselves, which is fine on a single Redis
but would need hash tags on Redis Cluster.
"""

from dataclasses import dataclass

from redis.asyncio import Redis

STREAM_PREFIX = "sluice:batch:stream:"
QUEUED_KEY = "sluice:batch:queued"  # hash: team -> messages waiting to be delivered
VTC_KEY = "sluice:batch:vtc"  # hash: team -> tokens served / weight
TEAMS_KEY = "sluice:batch:teams"  # set of teams that have a stream
SEQ_KEY = "sluice:batch:seq"  # global arrival counter, used by fifo mode
GROUP = "workers"

# KEYS: stream, queued, vtc, teams, seq. ARGV: team, group, lift(1/0), then job_id, idx pairs.
ENQUEUE_LUA = """
local team, group = ARGV[1], ARGV[2]
redis.pcall('XGROUP', 'CREATE', KEYS[1], group, '0', 'MKSTREAM')
redis.call('SADD', KEYS[4], team)
local lifted = 0
if ARGV[3] == '1' then
  local queued = tonumber(redis.call('HGET', KEYS[2], team) or '0')
  local inflight = redis.call('XPENDING', KEYS[1], group)[1]
  if queued <= 0 and inflight == 0 then
    local all = redis.call('HGETALL', KEYS[2])
    local min = nil
    for i = 1, #all, 2 do
      if all[i] ~= team and tonumber(all[i + 1]) > 0 then
        local v = tonumber(redis.call('HGET', KEYS[3], all[i]) or '0')
        if min == nil or v < min then min = v end
      end
    end
    local own = tonumber(redis.call('HGET', KEYS[3], team) or '0')
    if min ~= nil and min > own then
      redis.call('HSET', KEYS[3], team, tostring(min))
      lifted = 1
    end
  end
end
local n = 0
for i = 4, #ARGV, 2 do
  local seq = redis.call('INCR', KEYS[5])
  redis.call('XADD', KEYS[1], '*', 'job_id', ARGV[i], 'idx', ARGV[i + 1], 'seq', seq)
  n = n + 1
end
redis.call('HINCRBY', KEYS[2], team, n)
return lifted
"""

# KEYS: queued, vtc. ARGV: stream prefix, group, consumer, mode.
# Returns false, {team} (count had drifted, repaired) or {team, entry_id, fields}.
PICK_LUA = """
-- Stream ids are only ordered within one stream, so fifo compares the global
-- arrival number stored in each message instead.
local function next_seq(stream, group)
  for _, g in ipairs(redis.call('XINFO', 'GROUPS', stream)) do
    local name, last
    for j = 1, #g, 2 do
      if g[j] == 'name' then name = g[j + 1] end
      if g[j] == 'last-delivered-id' then last = g[j + 1] end
    end
    if name == group then
      local nxt = redis.call('XRANGE', stream, '(' .. last, '+', 'COUNT', 1)
      if #nxt > 0 then
        local f = nxt[1][2]
        for k = 1, #f, 2 do
          if f[k] == 'seq' then return tonumber(f[k + 1]) end
        end
      end
    end
  end
  return nil
end

local all = redis.call('HGETALL', KEYS[1])
local best, best_key = nil, nil
for i = 1, #all, 2 do
  local team = all[i]
  if tonumber(all[i + 1]) > 0 then
    local key
    if ARGV[4] == 'fifo' then
      key = next_seq(ARGV[1] .. team, ARGV[2])
    else
      key = tonumber(redis.call('HGET', KEYS[2], team) or '0')
    end
    if key ~= nil and (best_key == nil or key < best_key) then
      best, best_key = team, key
    end
  end
end
if best == nil then return false end
local res = redis.call('XREADGROUP', 'GROUP', ARGV[2], ARGV[3], 'COUNT', 1,
                       'STREAMS', ARGV[1] .. best, '>')
if not res then
  redis.call('HSET', KEYS[1], best, 0)
  return {best}
end
redis.call('HINCRBY', KEYS[1], best, -1)
local entry = res[1][2][1]
return {best, entry[1], entry[2]}
"""


@dataclass(frozen=True)
class Picked:
    team_id: str
    entry_id: str
    job_id: str
    idx: int


def _s(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


def stream_key(team_id: str) -> str:
    return STREAM_PREFIX + team_id


class FairScheduler:
    def __init__(self, redis: Redis, mode: str = "fair") -> None:
        if mode not in ("fair", "fifo"):
            raise ValueError("mode must be 'fair' or 'fifo'")
        self.redis = redis
        self.mode = mode
        self._enqueue = redis.register_script(ENQUEUE_LUA)
        self._pick = redis.register_script(PICK_LUA)

    async def enqueue(self, team_id: str, chunks: list[tuple[str, int]], lift: bool = True) -> bool:
        """Add (job_id, idx) messages to the team's stream. Returns True if lifted."""
        args: list[str | int] = [team_id, GROUP, 1 if lift else 0]
        for job_id, idx in chunks:
            args += [job_id, idx]
        keys = [stream_key(team_id), QUEUED_KEY, VTC_KEY, TEAMS_KEY, SEQ_KEY]
        return bool(await self._enqueue(keys=keys, args=args))

    async def pick(self, consumer: str) -> Picked | None:
        res = await self._pick(
            keys=[QUEUED_KEY, VTC_KEY], args=[STREAM_PREFIX, GROUP, consumer, self.mode]
        )
        if not res or len(res) < 3:
            return None
        fields = [_s(x) for x in res[2]]
        data = dict(zip(fields[::2], fields[1::2], strict=True))
        return Picked(_s(res[0]), _s(res[1]), data["job_id"], int(data["idx"]))

    async def charge(self, team_id: str, tokens: float, weight: int) -> None:
        """Add served tokens (may be negative to correct an estimate) to the counter."""
        if tokens:
            await self.redis.hincrbyfloat(VTC_KEY, team_id, tokens / max(1, weight))

    async def ack(self, team_id: str, entry_id: str) -> None:
        """Acknowledge and delete a message so streams do not grow forever."""
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.xack(stream_key(team_id), GROUP, entry_id)
            pipe.xdel(stream_key(team_id), entry_id)
            await pipe.execute()

    async def requeue(self, picked: Picked) -> None:
        """Put a chunk back at the end of its team's stream and drop the old message."""
        await self.enqueue(picked.team_id, [(picked.job_id, picked.idx)], lift=False)
        await self.ack(picked.team_id, picked.entry_id)

    async def counters(self) -> dict[str, float]:
        raw = await self.redis.hgetall(VTC_KEY)
        return {_s(k): float(v) for k, v in raw.items()}

    async def queued(self) -> dict[str, int]:
        raw = await self.redis.hgetall(QUEUED_KEY)
        return {_s(k): int(v) for k, v in raw.items()}

    async def in_flight(self, team_id: str) -> int:
        try:
            info = await self.redis.xpending(stream_key(team_id), GROUP)
        except Exception:
            return 0  # stream or group does not exist
        return int(info["pending"])

    async def teams(self) -> list[str]:
        return sorted(_s(t) for t in await self.redis.smembers(TEAMS_KEY))
