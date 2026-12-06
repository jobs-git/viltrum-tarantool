# Viltrum Tarantool

[![Software License](https://img.shields.io/badge/license-MIT-brightgreen.svg?style=flat-square)](LICENSE)
[![V Version](https://img.shields.io/badge/v-0.4-blue.svg?style=flat-square)](https://vlang.io)
[![Viltrum](https://img.shields.io/badge/viltrum-async-blueviolet.svg?style=flat-square)](https://github.com/Tuntii/viltrum)
[![Tarantool Version](https://img.shields.io/badge/tarantool-3.9.0-red.svg?style=flat-square)](https://tarantool.io)

Tarantool driver for Viltrum. Async and non-blocking on the same thread, with no extra thread. A query is queued and returns at once, the requesting `Ctx` is paused, and the `Loop` keeps serving other requests while the reply is in flight. When the reply arrives, the `Ctx` is resumed with decoded data.

This driver uses Tarantool native No SQL iproto operations — `select`, `insert`, `update`, `delete`, `call`, `eval`. Tarantool speaks MsgPack over TCP, so MsgPack lives inside this driver as `tarantool.msgpack`, not as a generic driver. The driver is thin: MsgPack to TCP, `Value` to wire. The app converts `Value` to its own structs.

Each `Loop` thread has its own independent pool, so pools, pending requests, and queued requests are never shared across loops. Batching is off by default. When it is on, requests from different HTTP requests that arrive in the same event loop tick are batched together into one flush, with a configurable batch window.

Copy `tarantool/` into your app root, then import it as `tarantool`.

## How this driver joins the Viltrum event loop

A driver joins as a `Source` with `app.attach(db)`. The `Source` you pass to `attach` is a config-only prototype — it holds only `host`, `port`, `user`, `password`, and `Opts` like `batching` and `batch_window`. It holds no connection, no fd, no pending map, and no queue. The loop creates the real per-loop state from that prototype. That is what keeps one loop from touching another loop's connections.

**`register()`** is called once per `Loop` thread. It must create the per-loop instance for that thread: open its own connection, set it non-blocking, create its own pending map keyed by request id, its own queue buffer, and its own pool. Use `tid()` plus a pool index to pick the pool for this thread, never share it. If you keep any shared counter in the prototype, guard it with a lock and check the index. `register()` must not block and must not allocate per request, only per loop.

**`fd()`** returns the fd the loop should watch in epoll for this per-loop instance. If the driver owns more than one fd, return all of them. The loop uses this fd to know when to call you. Do not return the prototype's fd, there is none — return the per-loop connection's fd from `register()`.

**`on_readable()`** is called on the same `Loop` thread when the fd is readable. It must read without blocking, handle partial frames, parse one complete reply at a time, look up the request id in this loop's pending map, remove it, and call its callback with decoded `rows` and `err` on the same thread. If that callback stored a result for a suspended `Ctx`, it then calls `app.wake(token)` to resume it. It must not spawn a `go` thread, must not block waiting for more data, and must not touch another loop's pending map.

**`on_writable()`** is called when the fd is writable. It must flush this loop's queued buffer in one write when possible, handle a partial write by keeping the remainder in the same loop's queue, and stop watching for writability once the queue is empty. When batching is on, this is where requests from different HTTP requests that arrived in the same tick are sent together in one flush. When batching is off, it flushes the single queued request.

**`next_ns()`** tells the loop when this `Source` next wants to run. It must stay immutable to match `viltrum.engine.Source`, so it must not mutate the receiver — keep any mutable counter behind a `&sync.Mutex` and guard the index. Return the next batch flush deadline or pending timeout, or no deadline if there is nothing queued. The loop uses it to sleep correctly without busy-looping.

**`close()`** is called when the loop shuts down or the connection fails. It must close this loop's fd, fail every callback still in this loop's pending map with `err`, and clear this loop's queue. It must not close another loop's fd or fail another loop's callbacks.

Public queue methods like **`select`, `insert`, `update`, `delete`, `call`, `eval`** are the only methods the app calls directly. Each must assign a new request id for this loop, store the callback in this loop's pending map under that id, encode the request to MsgPack, append it to this loop's queue, and ask the loop to watch for writability. Then it returns at once. It must not wait for a reply, must not block on a channel, and must not read from the socket.

To wait for a reply inside a handler, the handler pauses itself with `c.suspend(token, timeout, cb)` and the driver resumes it with `app.wake(token)`. The pause is per-`Ctx`, not per-`Loop`, so other handlers keep running. That is the whole integration: prototype in `attach`, per-loop state in `register`, fd in `fd`, read in `on_readable`, flush in `on_writable`, deadline in `next_ns`, cleanup in `close`, and queue without blocking in the public methods. Each driver fills in its own protocol details — for this driver, that is iproto, auth, and MsgPack.

## Opts

```v
mut db := tarantool.new(tarantool.Opts{
    host: '127.0.0.1'      // Tarantool host, required
    port: 3301              // Tarantool iproto port, required
    user: 'vuser'      // auth user, required if Tarantool has auth
    password: 'vpass' // auth password
    pool_size: 1            // connections per Loop, 1 by default, all on the same Loop thread
    batching: false         // off by default, when true requests in the same tick flush together
    batch_window_ns: 5_000_000 // how long to wait to batch when batching is on, 1ms
})
```

`host`, `port`, `user`, `password` are for the connection. `batching` and `batch_window_ns` control cross-HTTP batching in the same loop tick. `pool_size` is how many long-lived, already-authed connections this loop keeps. `connect_timeout_ms` and `query_timeout_ms` are per-loop timeouts, they do not block the loop.

## Use

```v
module main

import viltrum
import tarantool
import tarantool.msgpack

struct State {
mut:
    stored map[u64][][]msgpack.Value
}

fn main() {
    mut db := tarantool.new(tarantool.Opts{
        host: '127.0.0.1'
        port: 3301
        user: 'user'
        password: 'password'
    })
    mut app := viltrum.new()
    app.attach(db)

    mut state := &State{
        stored: map[u64][][]msgpack.Value{}
    }
    mut next_token := u64(1)

    app.get('/', fn [mut db, mut app, mut state, mut next_token] (mut c viltrum.Ctx) {
        token := next_token
        next_token++
        db.select(512, 0, tarantool.iter_all, [], 100, 0, fn [mut app, mut state, token] (res tarantool.Result) {
            println('select cb err=${res.err} rows=${res.rows.len}')
            state.stored[token] = res.rows
            app.wake(token)
        })
        c.suspend(token, 5000, fn [state] (mut c viltrum.Ctx, arg u64) {
            res := state.stored[arg]
            calc := i64(res.len) + 10 + 20
            c.text(200, 'calc: ${calc} rows: ${res.len}\n')
        }, token)
    })

    app.listen('127.0.0.1:8080') or { panic(err) }
}
```

`db.select` queues, `c.suspend` pauses this `Ctx`, `Loop` keeps serving other requests, `app.wake(token)` resumes it with decoded `[][]msgpack.Value`. The callback runs on the same `Loop` thread, with no `go` thread and no nesting.

## Queries and API

Exposed APIs includes `select`, `insert`, `replace`, `update`, `upsert`, `delete`, `call`, `eval`, `ping`. Each takes a `Cb` that receives `Result{ rows, err }`. `rows` is `[][]msgpack.Value`, one array per tuple. `insert` with `msgpack.Value(msgpack.Nil{})` for `id` uses the space sequence for auto-increment.

Every query takes a callback `fn (res tarantool.Result)`. `res.rows` is `[][]msgpack.Value`, one array per tuple. `res.err` is set if it failed. All of them queue and return at once, they never block.

**`select(space, index, iterator, key, limit, offset, cb)`** — read rows. `space` is the space id, `index` is the index id, `iterator` is `tarantool.iter_all`, `iter_eq`, `iter_gt`, and so on. `key` is the lookup key, empty for `iter_all`.

```v
db.select(512, 0, tarantool.iter_all, ［］, 100, 0, fn (res tarantool.Result) {
    rows := res.rows
})
db.select(512, 0, tarantool.iter_eq, ［msgpack.Value(1)］, 1, 0, fn (res tarantool.Result) {
    rows := res.rows
})
```

**`insert(space, tuple, cb)`** — insert one tuple. Use `msgpack.Nil{}` for `id` to use the space sequence for auto-increment.

```v
db.insert(512, ［msgpack.Value(msgpack.Nil{}), msgpack.Value('hello')］, fn (res tarantool.Result) {
    inserted := res.rows
})
```

**`replace(space, tuple, cb)`** — insert or replace if the key already exists. Same tuple shape as `insert`.

```v
db.replace(512, ［msgpack.Value(1), msgpack.Value('hello')］, fn (res tarantool.Result) {
    replaced := res.rows
})
```

**`update(space, key, ops, cb)`** — update by key. `ops` is a list of `[op, field, value]`, where `op` is `'='`, `'+'`, `'-'`, and so on, and `field` is 0-based.

```v
db.update(512, ［msgpack.Value(1)］, ［［msgpack.Value('='), msgpack.Value(1), msgpack.Value('world')］］, fn (res tarantool.Result) {
    updated := res.rows
})
```

**`upsert(space, tuple, ops, cb)`** — insert if it does not exist, else apply `ops`. Same `tuple` shape as `insert`, same `ops` shape as `update`.

```v
db.upsert(512, ［msgpack.Value(1), msgpack.Value('hello')］, ［［msgpack.Value('='), msgpack.Value(1), msgpack.Value('world')］］, fn (res tarantool.Result) {
})
```

**`delete(space, key, cb)`** — delete by key. Returns the deleted tuple in `res.rows`.

```v
db.delete(512, ［msgpack.Value(1)］, fn (res tarantool.Result) {
    deleted := res.rows
})
```

**`call(func_name, args, cb)`** — call a stored Lua function by name. `args` is a list of `msgpack.Value`.

```v
db.call('my_func', ［msgpack.Value(1), msgpack.Value('hello')］, fn (res tarantool.Result) {
    out := res.rows
})
```

**`eval(lua, args, cb)`** — run Lua code on the server. `args` is a list of `msgpack.Value` available as `...` in Lua.

```v
db.eval('return ...', ［msgpack.Value(1)］, fn (res tarantool.Result) {
    out := res.rows
})
```

**`ping(cb)`** — check the connection is alive. `res.err` is set if it is down.

```v
db.ping(fn (res tarantool.Result) {
    if res.err != '' {
        // reconnect will happen on this loop's pool
    }
})
```

## Requirements

V, Viltrum, Tarantool 3.9.0.

## License

MIT. See [LICENSE](LICENSE).