module tarantool

import time
import viltrum.driver
import tarantool.msgpack
import tarantool.iproto

// Patched driver, adapted to app.driver:
//   1. on_readable never returns before parsing: EAGAIN ends the read loop, then every
//      complete packet already in the buffer is parsed.
//   2. Writes go through Pool.drain_out: offset-tracked, loops until the kernel says
//      EAGAIN, then arms EPOLLOUT (and disarms it when the buffer is empty).
//   3. A bad packet closes the connection (failing its pending callbacks) instead of
//      silently dropping the buffer.
//   4. Pending callbacks are tied to the connection (fd) they were sent on, so one
//      closed connection no longer fails the callbacks of the healthy ones.
//   5. TCP_NODELAY, MSG_NOSIGNAL, EINTR handling, a reusable recv buffer, one buffer
//      compaction per event instead of one clone per packet.
//   6. Requests round-robin over every authenticated connection of the pool.
//   7. Frame encoding is one `encode_query`, with the right iproto keys coming from
//      iproto/request.v.
//   8. app.driver changes: Source -> Driver, register -> Factory.create,
//      on_readable/on_writable -> readable/writable, next_ns/on_timer -> tick,
//      l.ctl/l.add_source_fd -> io.watch/io.unwatch, Cb -> Ticket + results slab,
//      per-worker single Pool, no mutex, no tid lookup, no timer eventfd.

const maxi = i64(9223372036854775807)
const eintr = 4
const msg_nosignal = 0x4000 // Linux
const ipproto_tcp = 6
const tcp_nodelay = 1
const debug = true

fn dbg(msg string) {
	if debug {
		eprintln('[tnt] ${msg}')
	}
}

// Remove this line if the engine module already declares C.setsockopt.
fn C.setsockopt(fd int, level int, optname int, optval voidptr, optlen u32) int

struct Queued {
mut:
	kind     string
	space    u64
	index    u64
	iterator u64
	limit    u64
	offset   u64
	key      []msgpack.Value
	tuple    []msgpack.Value
	ops      []msgpack.Value
	function string
	expr     string
	sql_text string
	binds    []msgpack.Value
	ticket   driver.Ticket
}

struct Pending {
	ticket driver.Ticket
	kind   string
	fd     int // the connection this request went out on
}

struct Conn {
mut:
	fd           int = -1
	buf          []u8 // received bytes not yet parsed
	greeting     []u8
	greeting_len int
	auth_done    bool
	auth_sync    u64
	out          []u8 // bytes waiting to be written
	out_off      int  // how much of out is already written
	want_out     bool // EPOLLOUT is armed
	last_write   i64
}

struct Pool {
mut:
	pool            []Conn
	pending         map[u64]Pending
	next_sync       u64
	queued          []Queued
	last_flush_ns   i64
	fd_idx          map[u64]int
	ready_idx       int = -1
	reconnect_fails int
	next_retry_ns   i64
	scratch         []u8
	epoch           u64
	results         map[u64]Result
	next_result     u64
}

@[heap]
pub struct Driver {
pub mut:
	opts Opts
	pool &Pool = unsafe { nil }
	io   driver.DriverIo
}

// pub struct Factory {
// pub:
// 	opts Opts
// }

// pub fn new(opts Opts) Factory {
// 	return Factory{ opts: opts }
// }

fn now_ns() i64 {
	return i64(time.sys_mono_now())
}

fn new_pool() &Pool {
	return &Pool{
		pool:            []Conn{}
		pending:         map[u64]Pending{}
		next_sync:       0
		queued:          []Queued{}
		last_flush_ns:   0
		fd_idx:          map[u64]int{}
		ready_idx:       -1
		reconnect_fails: 0
		next_retry_ns:   0
		scratch:         []u8{len: 65536}
		epoch:           0
		results:         map[u64]Result{}
		next_result:     0
	}
}

// pub fn (f Factory) create(mut io driver.DriverIo) !driver.Driver {
// 	mut d := Driver{
// 		opts:    f.opts
// 		pool:    new_pool()
// 		io:      io
// 	}
// 	for i in 0 .. d.opts.pool_size {
// 		d.reconnect_for(mut io, mut d.pool, i)
// 	}
// 	return d
// }

// fn (mut d Driver) id() driver.DriverId {
// 	return driver.DriverId{ id: 0 }
// }

fn (mut d Driver) store_result(res Result) u64 {
	mut p := d.pool
	p.next_result += 1
	id := p.next_result
	p.results[id] = res
	return id
}

pub fn (mut d Driver) take_result(id u64) Result {
	mut p := d.pool
	res := p.results[id] or { return Result{ err: 'result gone' } }
	p.results.delete(id)
	return res
}

fn (mut d Driver) enqueue(ticket driver.Ticket, q Queued) {
	mut qq := q
	qq.ticket = ticket
	mut p := d.pool
	p.queued << qq
}

fn (mut d Driver) fail_pending_for_fd(mut io driver.DriverIo, fd int, msg string) {
	mut p := d.pool
	mut keys := []u64{}
	for k, pend in p.pending {
		if pend.fd == fd {
			keys << k
		}
	}
	mut tickets := []driver.Ticket{}
	for k in keys {
		tickets << p.pending[k].ticket
		p.pending.delete(k)
	}
	for t in tickets {
		id := d.store_result(Result{ err: msg })
		io.resume(t, id)
	}
}

fn (mut d Driver) close(mut io driver.DriverIo) {
	mut p := d.pool
	for fd_key in p.fd_idx.keys() {
		fd := int(fd_key)
		io.unwatch(fd)
		C.close(fd)
	}
	p.fd_idx = map[u64]int{}
	p.pool = []Conn{}
	p.pending = map[u64]Pending{}
}

fn (mut d Driver) reconnect_for(mut io driver.DriverIo, mut p &Pool, idx int) {
	//eprintln("[tnt] reconnect_for")
	if now_ns() < p.next_retry_ns {
		return
	}
	if idx < p.pool.len {
		old := p.pool[idx]
		if old.fd >= 0 {
			io.unwatch(old.fd)
			C.close(old.fd)
			p.fd_idx.delete(u64(old.fd))
			p.epoch++
			p.pool[idx] = Conn{}
			d.fail_pending_for_fd(mut io, old.fd, 'connection closed')
		}
	} else {
		for p.pool.len <= idx {
			p.pool << Conn{}
		}
	}
	mut hints := C.addrinfo{}
	hints.ai_family = C.AF_INET
	hints.ai_socktype = C.SOCK_STREAM
	hints.ai_flags = C.AI_NUMERICHOST
	mut res := &C.addrinfo(unsafe { nil })
	port_str := d.opts.port.str()
	gai := C.getaddrinfo(d.opts.host.str, port_str.str, &hints, &res)
	if gai != 0 {
		d.on_reconnect_fail(mut io, mut p)
		return
	}
	defer {
		C.freeaddrinfo(res)
	}
	fd := C.socket(C.AF_INET, C.SOCK_STREAM, 0)
	if fd < 0 {
		d.on_reconnect_fail(mut io, mut p)
		return
	}
	one := 1
	C.setsockopt(fd, ipproto_tcp, tcp_nodelay, &one, u32(sizeof(int)))
	C.fcntl(fd, C.F_SETFL, C.O_NONBLOCK)
	cr := C.connect(fd, res.ai_addr, res.ai_addrlen)
	if cr != 0 && C.errno != C.EINPROGRESS {
		C.close(fd)
		d.on_reconnect_fail(mut io, mut p)
		return
	}
	mut c := Conn{
		fd:         fd
		buf:        []u8{}
		greeting:   []u8{}
		last_write: now_ns()
	}
	io.watch(c.fd, true, false)
	if idx < p.pool.len {
		p.pool[idx] = c
	} else {
		p.pool << c
	}
	p.fd_idx[u64(fd)] = idx
}

fn (mut d Driver) on_reconnect_fail(mut io driver.DriverIo, mut p &Pool) {
	p.reconnect_fails += 1
	if p.reconnect_fails >= d.opts.max_reconnect_attempts {
		old_queued := p.queued.clone()
		p.queued = []Queued{}
		for q in old_queued {
			id := d.store_result(Result{ err: 'reconnect failed' })
			io.resume(q.ticket, id)
		}
		p.reconnect_fails = 0
		p.next_retry_ns = now_ns() + i64(5000000000)
		return
	}
	mut backoff := d.opts.reconnect_backoff_ns << u32(p.reconnect_fails)
	if backoff > i64(5000000000) {
		backoff = i64(5000000000)
	}
	p.next_retry_ns = now_ns() + backoff
}

// find_ready returns the next authenticated connection after the last one used,
// or -1 when none is usable.
fn find_ready(mut p &Pool) int {
	n := p.pool.len
	if n == 0 {
		return -1
	}
	for k in 1 .. n + 1 {
		i := (p.ready_idx + k + n) % n
		if p.pool[i].fd >= 0 && p.pool[i].auth_done {
			p.ready_idx = i
			return i
		}
	}
	return -1
}

// drain_out writes everything pending on connection idx. It loops until the buffer is
// empty or the kernel says EAGAIN; in that case EPOLLOUT is armed so writable
// resumes the write, and it is disarmed again once the buffer is empty.
fn (mut p Pool) drain_out(mut io driver.DriverIo, idx int) {
    if idx < 0 || idx >= p.pool.len { return }
	mut c := &p.pool[idx]
	if c.fd < 0 {
		return
	}
	for c.out.len > c.out_off {
		n := int(C.send(c.fd, unsafe { &u8(c.out.data) + c.out_off }, c.out.len - c.out_off,
			msg_nosignal))
		if n > 0 {
			c.out_off += n
			continue
		}
		e := int(C.errno)
		if n < 0 && e == eintr {
			continue
		}
		if n < 0 && (e == C.EAGAIN || e == C.EWOULDBLOCK) {
			if !c.want_out {
				c.want_out = true
				io.watch(c.fd, true, true)
			}
		}
		// a hard error: the read side sees the hangup and runs close_conn
		return
	}
	unsafe {
		c.out.len = 0
	}
	c.out_off = 0
	if c.want_out {
		c.want_out = false
		io.watch(c.fd, true, false)
	}
}

fn encode_query(sync_no u64, q Queued) ![]u8 {
	match q.kind {
		'select' {
			return iproto.select_request(sync_no, q.space, q.index, q.iterator, q.limit,
				q.offset, q.key)
		}
		'insert' {
			return iproto.insert_request(sync_no, q.space, q.tuple)
		}
		'replace' {
			return iproto.replace_request(sync_no, q.space, q.tuple)
		}
		'update' {
			return iproto.update_request(sync_no, q.space, q.index, q.key, q.ops)
		}
		'upsert' {
			return iproto.upsert_request(sync_no, q.space, q.tuple, q.ops)
		}
		'delete' {
			return iproto.delete_request(sync_no, q.space, q.index, q.key)
		}
		'call' {
			return iproto.call_request(sync_no, q.function, q.tuple)
		}
		'eval' {
			return iproto.eval_request(sync_no, q.expr, q.tuple)
		}
		'execute' {
			return iproto.execute_request(sync_no, q.sql_text, q.binds)
		}
		'ping' {
			return iproto.ping_request(sync_no)
		}
		else {
			return error('unknown request kind ${q.kind}')
		}
	}
}

fn has_ready(p &Pool) bool {
	for i in 0 .. p.pool.len {
		if p.pool[i].fd >= 0 && p.pool[i].auth_done {
			return true
		}
	}
	return false
}

fn (mut d Driver) flush_for(mut io driver.DriverIo, mut p &Pool) {
	if p.queued.len == 0 {
		return
	}
	if p.pool.len == 0 {
		d.reconnect_for(mut io, mut p, 0)
	}
	for i in 0 .. p.pool.len {
		if p.pool[i].fd < 0 {
			d.reconnect_for(mut io, mut p, i)
			break
		}
	}
	if p.pool.len == 0 {
		return
	}
	d.flush_now(mut io, mut p)
}

fn (mut d Driver) flush_now(mut io driver.DriverIo, mut p &Pool) {
	if p.queued.len == 0 {
		return
	}
	idx := find_ready(mut p)
	if idx < 0 {
		return // stays queued; auth completion or tick flushes it
	}
	mut c := &p.pool[idx]
	// take the batch first: a resume below may queue new requests
	batch := p.queued
	p.queued = []Queued{}
	for q in batch {
		p.next_sync += 1
		sync_no := p.next_sync
		frame := encode_query(sync_no, q) or {
			id := d.store_result(Result{ err: err.msg() })
			io.resume(q.ticket, id)
			continue
		}
		p.pending[sync_no] = Pending{
			ticket: q.ticket
			kind:   q.kind
			fd:     c.fd
		}
		c.out << frame
	}
	p.last_flush_ns = now_ns()
	p.drain_out(mut io, idx)
}

fn (mut d Driver) writable(mut io driver.DriverIo, fd int) {
	mut p := d.pool
	if u64(fd) !in p.fd_idx {
		return
	}
	idx := p.fd_idx[u64(fd)]
    if idx < 0 || idx >= p.pool.len { return }
	p.drain_out(mut io, idx)
}

fn (mut d Driver) close_conn(mut io driver.DriverIo, fd int) {
	mut p := d.pool
	if u64(fd) !in p.fd_idx {
		return
	}
	idx := p.fd_idx[u64(fd)]
    if idx < 0 || idx >= p.pool.len { return }
	io.unwatch(fd)
	C.close(fd)
	p.fd_idx.delete(u64(fd))
	p.epoch++
	if p.ready_idx == idx {
		p.ready_idx = -1
	}
	p.pool[idx] = Conn{} // drop the stale buffers, fd = -1, auth_done = false
	// only the requests that were in flight on this connection fail
	d.fail_pending_for_fd(mut io, fd, 'connection closed')
	d.reconnect_for(mut io, mut p, idx)
}

fn (mut d Driver) readable(mut io driver.DriverIo, fd int) {
	//eprintln("[tnt] readable")
	mut p := d.pool
	if u64(fd) !in p.fd_idx {
		return
	}
	idx := p.fd_idx[u64(fd)]
    if idx < 0 || idx >= p.pool.len { return }
	mut c := &p.pool[idx]
	// read until the kernel has nothing more. EAGAIN ends this loop; it must NOT end
	// the function, or bytes already read would sit unparsed until the next event.
	for {
		n := int(C.recv(fd, p.scratch.data, p.scratch.len, 0))
		if n > 0 {
			mut off := 0
			if c.greeting_len < 128 {
				need := 128 - c.greeting_len
				take := if n < need { n } else { need }
				c.greeting << p.scratch[0..take]
				c.greeting_len += take
				off = take
				if c.greeting_len == 128 {
					d.send_auth(mut io, mut p, idx)
				}
			}
			if off < n {
				c.buf << p.scratch[off..n]
			}
			continue
		}
		if n == 0 {
			d.close_conn(mut io, fd)
			return
		}
		e := int(C.errno)
		if e == eintr {
			continue
		}
		if e == C.EAGAIN || e == C.EWOULDBLOCK {
			break
		}
		d.close_conn(mut io, fd)
		return
	}
	d.process_buffer(mut io, mut p, idx, fd)
}

// process_buffer parses every complete packet in the connection's buffer.
fn (mut d Driver) process_buffer(mut io driver.DriverIo, mut p &Pool, idx int, fd int) {
    if idx < 0 || idx >= p.pool.len { return }
	mut c := &p.pool[idx]
	epoch := p.epoch
	mut rd := 0
	for {
		parsed := iproto.parse_packet(c.buf, rd, d.opts.ext_hook)
		if parsed.status == .need_more {
			break
		}
		if parsed.status == .bad {
			d.close_conn(mut io, fd)
			return
		}
		rd += parsed.used
		resp := parsed.response
		if resp.chunk {
			continue
		}
		if resp.sync_id !in p.pending {
			continue
		}
		pend := p.pending[resp.sync_id]
		p.pending.delete(resp.sync_id)
		if pend.kind == 'auth' {
			if resp.err.len == 0 {
				c.auth_done = true
				p.reconnect_fails = 0
				p.next_retry_ns = 0
				if p.ready_idx == -1 {
					p.ready_idx = idx
				}
				if !d.opts.batching {
					d.flush_for(mut io, mut p)
				}
				// if batching, do nothing, tick will flush
			}
		} else {
			id := d.store_result(Result{
				rows: resp.rows
				err:  resp.err
			})
			io.resume(pend.ticket, id)
		}
		// a resume may have torn this connection down; rd no longer means anything
		if p.epoch != epoch {
			return
		}
	}
	// one compaction per event, not one clone per packet
	if rd > 0 {
		if rd >= c.buf.len {
			unsafe {
				c.buf.len = 0
			}
		} else {
			c.buf = c.buf[rd..].clone()
		}
	}
}

fn (mut d Driver) send_auth(mut io driver.DriverIo, mut p &Pool, idx int) {
    if idx < 0 || idx >= p.pool.len { return }
	mut c := &p.pool[idx]
	g := iproto.parse_greeting(c.greeting) or {
		return
	}
	scramble := iproto.chap_sha1_scramble(d.opts.password, g.salt)
	p.next_sync += 1
	sync_no := p.next_sync
	frame := iproto.auth_request(sync_no, d.opts.user, scramble)
	p.pending[sync_no] = Pending{
		ticket: driver.Ticket{}
		kind:   'auth'
		fd:     c.fd
	}
	c.auth_sync = sync_no
	c.out << frame
	p.drain_out(mut io, idx)
}

fn (mut d Driver) tick(mut io driver.DriverIo, now u64) {
	mut p := d.pool
	if i64(now) < p.next_retry_ns {
		io.wake_at(u64(p.next_retry_ns))
		return
	}
	// other tick work, runs for both modes:
	// revive a dead slot once its retry time is reached,
	// so an idle connection can recover without waiting for a handler call
	for i in 0 .. p.pool.len {
		if p.pool[i].fd < 0 {
			d.reconnect_for(mut io, mut p, i)
			break
		}
	}
	if d.opts.batching {
		// batching=true: only tick initiates flush_now
		if p.queued.len > 0 {
			d.flush_now(mut io, mut p)
		}
		io.wake_at(now + u64(d.opts.batch_window_ns))
		return
	}
	// batching=false: tick never initiates flush_now.
	// Handler in tarantool.v already flushed on enqueue.
	// Only wake for a pending retry, otherwise no wake.
	if p.next_retry_ns > i64(now) {
		io.wake_at(u64(p.next_retry_ns))
	}
	// else: no call at all = no re-tick
}

// fn (mut d Driver) ptr() voidptr {
//     return voidptr(&d)
// }

pub fn make(opts Opts) driver.DriverFactory {
    return fn [opts] (mut io driver.DriverIo) !driver.Driver {
        mut d := Driver{
            opts: opts
            pool: new_pool()
            io:   io
        }
        for i in 0 .. d.opts.pool_size {
            d.reconnect_for(mut io, mut d.pool, i)
        }
        return d
    }
}