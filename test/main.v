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
        user: 'vuser'
        password: 'vpass'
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

    app.get('/seed', fn [mut db, mut app, mut state, mut next_token] (mut c viltrum.Ctx) {
        token := next_token
        next_token++
        db.insert(512, [msgpack.Value(msgpack.Nil{}), msgpack.Value('hello')], fn [mut app, mut state, token] (res tarantool.Result) {
            println('seed err: ${res.err}')
            state.stored[token] = res.rows
            app.wake(token)
        })
        c.suspend(token, 5000, fn (mut c viltrum.Ctx, arg u64) {
            c.text(200, 'seeded\n')
        }, token)
    })

    app.listen('127.0.0.1:8080') or { panic(err) }
}