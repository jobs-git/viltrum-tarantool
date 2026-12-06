module tarantool

import tarantool.msgpack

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

pub type Cb = fn (Result)

pub struct Opts {
pub mut:
	host            string = '127.0.0.1'
	port            int    = 3301
	user            string = 'vuser'
	password        string = 'vpass'
	pool_size       int    = 1
	batching        bool
	batch_window_ns i64    = 5_000_000 // 5ms
	max_reconnect_attempts int = 3
	reconnect_backoff_ns i64 = 100_000_000 // 100ms base
	ext_hook        msgpack.ExtHook = unsafe { nil }
}

pub struct Result {
pub:
	rows [][]msgpack.Value
	err  string
}

pub fn op(kind string, field int, value msgpack.Value) msgpack.Value {
	return msgpack.Value([msgpack.Value(kind), msgpack.Value(i64(field)), value])
}

pub fn (mut s Source) select(space u64, index u64, iterator u64, key []msgpack.Value, limit u64, offset u64, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'select'
		space: space
		index: index
		iterator: iterator
		limit: limit
		offset: offset
		key: key
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) insert(space u64, tuple []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'insert'
		space: space
		tuple: tuple
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) replace(space u64, tuple []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'replace'
		space: space
		tuple: tuple
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) update(space u64, index u64, key []msgpack.Value, ops []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'update'
		space: space
		index: index
		key: key
		ops: ops
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) upsert(space u64, tuple []msgpack.Value, ops []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'upsert'
		space: space
		tuple: tuple
		ops: ops
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) delete(space u64, index u64, key []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'delete'
		space: space
		index: index
		key: key
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) call(function string, args []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'call'
		function: function
		tuple: args
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) eval(expr string, args []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'eval'
		expr: expr
		tuple: args
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) execute(sql_text string, binds []msgpack.Value, cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'execute'
		sql_text: sql_text
		binds: binds
		cb: cb
	}
	s.flush_now(mut p)
}

pub fn (mut s Source) ping(cb Cb) {
	mut p := s.pool_for_query()
	p.queued << Queued{
		kind: 'ping'
		cb: cb
	}
	s.flush_now(mut p)
}