module tarantool

import tarantool.msgpack
import viltrum.driver

pub const iter_eq = u64(0)
pub const iter_req = u64(1)
pub const iter_all = u64(2)
pub const iter_lt = u64(3)
pub const iter_le = u64(4)
pub const iter_gt = u64(5)
pub const iter_ge = u64(6)
pub const iter_bit = u64(7)
pub const iter_bits = u64(8)
pub const iter_bitsall = u64(9)
pub const iter_bitsany = u64(10)
pub const iter_bitsallset = u64(11)
pub const iter_bitsanyset = u64(12)
pub const iter_bitsallnotset = u64(13)

pub struct Opts {
pub mut:
	host                   string = '127.0.0.1'
	port                   int    = 3301
	user                   string = 'vuser'
	password               string = 'vpass'
	pool_size              int    = 1
	batching               bool
	batch_window_ns        i64    = 50_000 // 5us
	max_reconnect_attempts int    = 3
	reconnect_backoff_ns   i64    = 100_000_000 // 100ms base
	ext_hook               msgpack.ExtHook = unsafe { nil }
}

pub struct Result {
pub:
	rows [][]msgpack.Value
	err  string
}

pub fn op(kind string, field int, value msgpack.Value) msgpack.Value {
	return msgpack.Value([msgpack.Value(kind), msgpack.Value(i64(field)), value])
}

pub fn (mut d Driver) select(space u64, index u64, iterator u64, key []msgpack.Value, limit u64, offset u64, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:     'select'
		space:    space
		index:    index
		iterator: iterator
		limit:    limit
		offset:   offset
		key:      key
		ticket:   ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) insert(space u64, tuple []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'insert'
		space:  space
		tuple:  tuple
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) replace(space u64, tuple []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'replace'
		space:  space
		tuple:  tuple
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) update(space u64, index u64, key []msgpack.Value, ops []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'update'
		space:  space
		index:  index
		key:    key
		ops:    ops
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) upsert(space u64, tuple []msgpack.Value, ops []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'upsert'
		space:  space
		tuple:  tuple
		ops:    ops
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) delete(space u64, index u64, key []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'delete'
		space:  space
		index:  index
		key:    key
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) call(function string, args []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:     'call'
		function: function
		tuple:    args
		ticket:   ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) eval(expr string, args []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'eval'
		expr:   expr
		tuple:  args
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) execute(sql_text string, binds []msgpack.Value, ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:     'execute'
		sql_text: sql_text
		binds:    binds
		ticket:   ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn (mut d Driver) ping(ticket driver.Ticket) {
	d.pool.queued << Queued{
		kind:   'ping'
		ticket: ticket
	}
	if !d.opts.batching {
		mut io := d.io
		mut p := d.pool
		d.flush_now(mut io, mut p)
	}
}

pub fn driver_from(d driver.Driver) Driver {
    return d as Driver
}