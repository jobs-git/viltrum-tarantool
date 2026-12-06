module tarantool

import sync
import time
import viltrum.engine
import tarantool.msgpack
import tarantool.iproto

struct Queued {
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
	cb       Cb
}

struct Pending {
	cb   Cb
	kind string
}

struct Conn {
mut:
	fd           int = -1
	buf          []u8
	greeting     []u8
	greeting_len int
	auth_done    bool
	auth_sync    u64
	out          []u8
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
	tid             u64
	reconnect_fails int
	next_retry_ns   i64
}

pub struct Source {
pub mut:
	opts     Opts
	pools    []&Pool
	pool_idx map[u64]int
	mu       &sync.Mutex
}

pub fn new(opts Opts) &Source {
	mut s := &Source{
		opts:     opts
		pools:    []&Pool{}
		pool_idx: map[u64]int{}
		mu:       &sync.Mutex{}
	}
	return s
}

fn now_ns() i64 {
	return i64(time.sys_mono_now())
}

fn tid() u64 {
	return u64(C.pthread_self())
}

fn (mut s Source) pool_for_register() &Pool {
	t := tid()
	s.mu.lock()
	defer {
		s.mu.unlock()
	}
	if t in s.pool_idx {
		idx := s.pool_idx[t]
		return s.pools[idx]
	}
	s.pool_idx[t] = s.pools.len
	s.pools << &Pool{
		pool:            []Conn{}
		pending:         map[u64]Pending{}
		next_sync:       0
		queued:          []Queued{}
		last_flush_ns:   0
		fd_idx:          map[u64]int{}
		ready_idx:       -1
		tid:             t
		reconnect_fails: 0
		next_retry_ns:   0
	}
	idx := s.pool_idx[t]
	return s.pools[idx]
}

fn (mut s Source) pool_for_query() &Pool {
	t := tid()
	s.mu.lock()
	defer {
		s.mu.unlock()
	}
	if t in s.pool_idx {
		idx := s.pool_idx[t]
		return s.pools[idx]
	}
	if s.pools.len > 0 {
		return s.pools[0]
	}
	s.pool_idx[t] = 0
	s.pools << &Pool{
		pool:            []Conn{}
		pending:         map[u64]Pending{}
		next_sync:       0
		queued:          []Queued{}
		last_flush_ns:   0
		fd_idx:          map[u64]int{}
		ready_idx:       -1
		tid:             t
		reconnect_fails: 0
		next_retry_ns:   0
	}
	return s.pools[0]
}

pub fn (mut s Source) register(mut l engine.Loop) {
	mut p := s.pool_for_register()
	p.pool = []Conn{}
	p.fd_idx = map[u64]int{}
	p.ready_idx = -1
	p.tid = tid()
	p.reconnect_fails = 0
	p.next_retry_ns = 0
	for _ in 0 .. s.opts.pool_size {
		s.reconnect_for(mut l, mut p, p.pool.len)
	}
	p.last_flush_ns = now_ns()
}

fn (mut s Source) reconnect_for(mut l engine.Loop, mut p &Pool, idx int) {
	if now_ns() < p.next_retry_ns {
		return
	}
	if idx < p.pool.len {
		old := p.pool[idx]
		if old.fd >= 0 {
			l.ctl(C.EPOLL_CTL_DEL, old.fd, 0)
			C.close(old.fd)
			p.fd_idx.delete(u64(old.fd))
			if p.ready_idx == idx {
				p.ready_idx = -1
			}
			p.pool[idx].fd = -1
			p.pool[idx].auth_done = false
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
	port_str := s.opts.port.str()
	gai := C.getaddrinfo(s.opts.host.str, port_str.str, &hints, &res)
	if gai != 0 {
		s.on_reconnect_fail(mut p)
		return
	}
	defer {
		C.freeaddrinfo(res)
	}
	fd := C.socket(C.AF_INET, C.SOCK_STREAM, 0)
	if fd < 0 {
		s.on_reconnect_fail(mut p)
		return
	}
	cr := C.connect(fd, res.ai_addr, res.ai_addrlen)
	if cr != 0 {
		C.close(fd)
		s.on_reconnect_fail(mut p)
		return
	}
	C.fcntl(fd, C.F_SETFL, C.O_NONBLOCK)
	mut c := Conn{
		fd:         fd
		buf:        []u8{}
		greeting:   []u8{}
		last_write: now_ns()
	}
	if !l.ctl(C.EPOLL_CTL_ADD, c.fd, u32(C.EPOLLIN)) {
		C.close(c.fd)
		s.on_reconnect_fail(mut p)
		return
	}
	l.add_source_fd(c.fd, mut s)
	if idx < p.pool.len {
		p.pool[idx] = c
	} else {
		p.pool << c
	}
	p.fd_idx[u64(fd)] = idx
}

fn (mut s Source) on_reconnect_fail(mut p &Pool) {
	p.reconnect_fails += 1
	if p.reconnect_fails >= s.opts.max_reconnect_attempts {
		mut old_queued := p.queued.clone()
		p.queued = []Queued{}
		for q in old_queued {
			q.cb(Result{ err: 'reconnect failed' })
		}
		p.reconnect_fails = 0
		p.next_retry_ns = now_ns() + i64(5000000000)
		return
	}
	mut backoff := s.opts.reconnect_backoff_ns << u32(p.reconnect_fails)
	if backoff > i64(5000000000) {
		backoff = i64(5000000000)
	}
	p.next_retry_ns = now_ns() + backoff
}

pub fn (s Source) next_ns() i64 {
	s.mu.lock()
	defer {
		s.mu.unlock()
	}
	mut has_queued := false
	mut earliest_retry := i64(9223372036854775807)
	for i in 0 .. s.pools.len {
		if s.pools[i].queued.len > 0 {
			has_queued = true
		}
		if s.pools[i].next_retry_ns > now_ns() && s.pools[i].next_retry_ns < earliest_retry {
			earliest_retry = s.pools[i].next_retry_ns
		}
	}
	if !has_queued {
		return i64(9223372036854775807)
	}
	if earliest_retry != i64(9223372036854775807) {
		return earliest_retry
	}
	if !s.opts.batching {
		return now_ns()
	}
	if s.opts.batch_window_ns > 0 {
		return now_ns() + s.opts.batch_window_ns
	}
	return now_ns()
}

pub fn (mut s Source) on_timer(mut l engine.Loop) {
	mut p := s.pool_for_query()
	if p.queued.len == 0 {
		return
	}
	s.flush_for(mut l, mut p)
}

fn (mut s Source) flush_for(mut l engine.Loop, mut p &Pool) {
	if p.queued.len == 0 {
		return
	}
	if p.pool.len == 0 {
		s.reconnect_for(mut l, mut p, 0)
	}
	for i in 0 .. p.pool.len {
		if p.pool[i].fd < 0 {
			s.reconnect_for(mut l, mut p, i)
			break
		}
	}
	if p.pool.len == 0 {
		return
	}
	s.flush_now(mut p)
}

fn (mut s Source) flush_now(mut p &Pool) {
	if p.queued.len == 0 {
		return
	}
	idx := p.ready_idx
	if idx < 0 || idx >= p.pool.len {
		return
	}
	mut c := &p.pool[idx]
	if c.fd < 0 || !c.auth_done {
		p.ready_idx = -1
		return
	}
	for q in p.queued {
		p.next_sync += 1
		sync_no := p.next_sync
		mut frame := []u8{}
		mut ok := true
		if q.kind == 'select' {
			frame = iproto.select_request(sync_no, q.space, q.index, q.iterator, q.limit, q.offset, q.key) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'insert' {
			frame = iproto.insert_request(sync_no, q.space, q.tuple) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'replace' {
			frame = iproto.replace_request(sync_no, q.space, q.tuple) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'update' {
			frame = iproto.update_request(sync_no, q.space, q.index, q.key, q.ops) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'upsert' {
			frame = iproto.upsert_request(sync_no, q.space, q.tuple, q.ops) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'delete' {
			frame = iproto.delete_request(sync_no, q.space, q.index, q.key) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'call' {
			frame = iproto.call_request(sync_no, q.function, q.tuple) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'eval' {
			frame = iproto.eval_request(sync_no, q.expr, q.tuple) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'execute' {
			frame = iproto.execute_request(sync_no, q.sql_text, q.binds) or {
				q.cb(Result{ err: err.msg() })
				ok = false
				[]u8{}
			}
		} else if q.kind == 'ping' {
			frame = iproto.ping_request(sync_no)
		} else {
			ok = false
		}
		if !ok {
			continue
		}
		p.pending[sync_no] = Pending{
			cb:   q.cb
			kind: q.kind
		}
		c.out << frame
	}
	p.queued = []Queued{}
	p.last_flush_ns = now_ns()
	if c.out.len > 0 {
		n := C.send(c.fd, c.out.data, c.out.len, 0)
		if n > 0 {
			c.out = c.out[n..].clone()
		}
	}
}

pub fn (mut s Source) on_writable(mut l engine.Loop, fd int) {
	mut p := s.pool_for_query()
	if u64(fd) !in p.fd_idx {
		return
	}
	idx := p.fd_idx[u64(fd)]
	mut cc := &p.pool[idx]
	if cc.out.len > 0 {
		n := C.send(cc.fd, cc.out.data, cc.out.len, 0)
		if n > 0 {
			cc.out = cc.out[n..].clone()
		}
	}
}

pub fn (mut s Source) on_close(mut l engine.Loop, fd int) {
	mut p := s.pool_for_query()
	if u64(fd) !in p.fd_idx {
		return
	}
	idx := p.fd_idx[u64(fd)]
	l.ctl(C.EPOLL_CTL_DEL, fd, 0)
	C.close(fd)
	p.fd_idx.delete(u64(fd))
	if p.ready_idx == idx {
		p.ready_idx = -1
	}
	p.pool[idx].fd = -1
	p.pool[idx].auth_done = false
	mut old_pending := p.pending.clone()
	p.pending = map[u64]Pending{}
	for _, pend in old_pending {
		pend.cb(Result{ err: 'connection closed' })
	}
	s.reconnect_for(mut l, mut p, idx)
}

pub fn (mut s Source) on_readable(mut l engine.Loop, fd int) {
	mut p := s.pool_for_query()
	if u64(fd) !in p.fd_idx {
		return
	}
	idx := p.fd_idx[u64(fd)]
	mut c := &p.pool[idx]
	for {
		mut chunk := []u8{len: 8192}
		n := int(C.recv(fd, chunk.data, 8192, 0))
		if n <= 0 {
			if n == 0 {
				s.on_close(mut l, fd)
				return
			}
			err_no := int(C.errno)
			if err_no == C.EAGAIN || err_no == C.EWOULDBLOCK {
				return
			}
			s.on_close(mut l, fd)
			return
		}
		if c.greeting_len < 128 {
			need := 128 - c.greeting_len
			take := if n < need { n } else { need }
			c.greeting << chunk[0..take]
			c.greeting_len += take
			if c.greeting_len == 128 {
				s.send_auth(mut l, mut p, idx)
			}
			if take < n {
				c.buf << chunk[take..n]
			}
		} else {
			c.buf << chunk[0..n]
		}
		if n < 8192 {
			break
		}
	}
	for {
		parsed := iproto.parse_packet(c.buf, 0, s.opts.ext_hook)
		if parsed.status == .need_more {
			return
		}
		if parsed.status == .bad {
			c.buf = []u8{}
			return
		}
		used := parsed.used
		resp := parsed.response
		c.buf = c.buf[used..].clone()
		if resp.chunk {
			continue
		}
		if resp.sync_id in p.pending {
			pend := p.pending[resp.sync_id]
			p.pending.delete(resp.sync_id)
			if pend.kind == 'auth' {
				if resp.err.len > 0 {
					pend.cb(Result{ err: resp.err })
				} else {
					c.auth_done = true
					p.reconnect_fails = 0
					p.next_retry_ns = 0
					if p.ready_idx == -1 {
						p.ready_idx = idx
					}
					s.flush_for(mut l, mut p)
					pend.cb(Result{})
				}
			} else {
				pend.cb(Result{ rows: resp.rows, err: resp.err })
			}
		}
	}
}

fn (mut s Source) send_auth(mut l engine.Loop, mut p &Pool, idx int) {
	mut c := &p.pool[idx]
	g := iproto.parse_greeting(c.greeting) or { return }
	scramble := iproto.chap_sha1_scramble(s.opts.password, g.salt)
	p.next_sync += 1
	sync_no := p.next_sync
	frame := iproto.auth_request(sync_no, s.opts.user, scramble)
	p.pending[sync_no] = Pending{
		cb:   fn (res Result) {}
		kind: 'auth'
	}
	c.auth_sync = sync_no
	c.out << frame
	if c.out.len > 0 {
		n := C.send(c.fd, c.out.data, c.out.len, 0)
		if n > 0 {
			c.out = c.out[n..].clone()
		}
	}
}