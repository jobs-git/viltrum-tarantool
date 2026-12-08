module main

import viltrum
import tarantool
import tarantool.msgpack

fn main() {
	mut app := viltrum.new()
	tnt_id := app.driver(tarantool.make(tarantool.Opts{
		host: '127.0.0.1'
		port: 3301
		user: 'vuser'
		password: 'vpass'
		// batching:        true
		// batch_window_ns: 50_000
	}))

	app.get('/', fn [tnt_id] (mut c viltrum.Ctx) {
		cb := fn [tnt_id] (mut c2 viltrum.Ctx, arg u64) {
			_ = arg
			r := c2.resumed()
			if r.err != .none {
				c2.text(504, 'db timeout\n')
				return
			}
			mut tnt := tarantool.driver_from(c2.driver(tnt_id))
			res := tnt.take_result(r.val)
			if res.err.len > 0 {
				c2.text(500, 'db err: ${res.err}\n')
				return
			}
			calc := i64(res.rows.len) + 10 + 20
			c2.text(200, 'calc: ${calc} rows: ${res.rows.len}\n')
		}
		ticket := c.park(5000, cb, 0)
		mut tnt := tarantool.driver_from(c.driver(tnt_id))
		tnt.select(512, 0, tarantool.iter_all, [], 100, 0, ticket)
	})

	app.get('/seed', fn [tnt_id] (mut c viltrum.Ctx) {
		cb := fn [tnt_id] (mut c2 viltrum.Ctx, arg u64) {
			_ = arg
			r := c2.resumed()
			if r.err != .none {
				c2.text(504, 'db timeout\n')
				return
			}
			mut tnt := tarantool.driver_from(c2.driver(tnt_id))
			res := tnt.take_result(r.val)
			if res.err.len > 0 {
				c2.text(500, 'seed err: ${res.err}\n')
				return
			}
			c2.text(200, 'seeded\n')
		}
		ticket := c.park(5000, cb, 0)
		mut tnt := tarantool.driver_from(c.driver(tnt_id))
		tnt.insert(512, [msgpack.Value(msgpack.Nil{}), msgpack.Value('hello')], ticket)
	})

	app.get('/ping', fn (mut c viltrum.Ctx) {
		c.text(200, 'pong\n')
	})

	app.listen('0.0.0.0:8080') or { panic(err) }
}