# bfx-facs-redis

Redis facility for `bfx-svc-boot-js` workers. It opens two [ioredis](https://github.com/redis/ioredis) connections, one for commands and one for subscriptions, and emits the messages of subscribed channels as parsed JSON.

## Install

```sh
npm install @bitfinex/bfx-facs-redis
```

## Usage

Register the facility in the worker's `init()` and use it after the facilities have started. The sample shows only the parts of a worker class that use the facility:

```js
const WrkBase = require('@bitfinex/bfx-wrk-base')
const async = require('async')

class MyWorker extends WrkBase {
  init () {
    super.init()

    this.setInitFacs([
      ['fac', '@bitfinex/bfx-facs-redis', 'r0', 'r0', {}, 0]
    ])
  }

  _start (cb) {
    async.series([
      next => { super._start(next) },
      async () => {
        await this.redis_r0.cli_rw.set('greeting', 'hello')

        this.redis_r0.on('message', (channel, msg) => {
          console.log(channel, msg)
        })
        await this.redis_r0.cli_sub.subscribe('events')
      }
    ], cb)
  }
}
```

The third item of the `setInitFacs` entry selects the section of the config file, the fourth is the label. The facility is available on the worker as `redis_<label>`.

### Facility options

Passed as the options object in `setInitFacs`.

| Option | Description |
|---|---|
| `subBuffer` | Set `true` to pass the raw payload to `onRedisDataPrep0` as a `Buffer` instead of a string, see [Messages](#messages). |

### Configuration

The facility reads its section from `config/facs/redis.config.json` of the worker:

```json
{
  "r0": {
    "host": "127.0.0.1",
    "port": 6379,
    "auth": ""
  }
}
```

| Key | Description |
|---|---|
| `host`, `port` | Address of the Redis server. |
| `auth` | Password. An empty string means no password. |
| `sentinels` | List of `{ host, port }` Sentinel nodes, to connect through Redis Sentinel instead of `host` and `port`. |
| `name` | Name of the Sentinel master group, required with `sentinels`. |

The facility uses the keys above to configure ioredis and passes `auth` as the client's `password` option. The full config section is available as `conf` on the facility.

The config can also be a `.js` file that exports the same object, and a file can be prefixed with the `--env` of the worker. The first file that exists is used, in this order: `<env>.redis.config.json`, `redis.config.json`, `<env>.redis.config.js`, `redis.config.js`.

## Connections

| Property | Description |
|---|---|
| `cli_rw` | ioredis client for commands. |
| `cli_sub` | ioredis client for `subscribe` and `psubscribe`. |

The facility does not wait for the connections when it starts. Both clients send a `PING` every 15 seconds while they are connected. Connection errors are written to `console.error`. Both clients are disconnected when the facility stops.

## Messages

Every message that `cli_sub` receives is parsed as JSON and emitted by the facility as a `message` event with `(channel, msg, src, pattern)`. `src` is the config section name followed by `_sub`, and `pattern` is set for a `psubscribe` subscription. A payload that fails to parse is logged and dropped, and a payload that parses to a falsy value such as `null` is dropped too.

When the worker has an `onRedisDataPrep0(channel, data)` method, it is called with the raw payload before parsing and its return value is parsed instead.

## Methods

| Method | Description |
|---|---|
| `defineCommand(name, script, numberOfKeys)` | Defines the Lua `script` as the command `name` on `cli_rw`, which is then called as `cli_rw[name](...keys, ...args)`. |

## Rate limiter

`@bitfinex/bfx-facs-redis/libs/redis.rate.limiter` exports `RedisRateLimiter`, a fixed window counter kept in Redis:

```js
const { RedisRateLimiter } = require('@bitfinex/bfx-facs-redis/libs/redis.rate.limiter')

const limiter = new RedisRateLimiter({ redisFac: this.redis_r0, keyPrefix: 'login' })

// at most 5 calls per user in 60 seconds
await limiter.checkRateLimit(userId, 60, 5)
```

| Constructor option | Description |
|---|---|
| `redisFac` | The started Redis facility. |
| `keyPrefix` | Optional prefix of the counter keys, stored as `<keyPrefix>:<key>`. |
| `command` | Name of the Lua command the limiter defines on `cli_rw`, `rate_limit` by default. |

`checkRateLimit(key, expiry, maxAttempts)` counts one call for `key`. The counter is removed `expiry` seconds after its first call. When the count is above `maxAttempts` the call throws `ERR_RATE_LIMIT_EXCEEDED`.
