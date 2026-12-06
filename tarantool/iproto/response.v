module iproto

import tarantool.msgpack

// Response is one decoded reply.
//   rows: the DATA array. Tuples (select/insert/update/delete) become one row each;
//         values from call/eval become one single-value row each, and a returned
//         table becomes a row of its elements.
//   err:  Tarantool's error text, empty on success.
pub struct Response {
pub:
	sync_id  u64
	code     u64
	chunk    bool // a box.session.push chunk, not the final reply
	rows     [][]msgpack.Value
	err      string
	err_code int
}

pub enum ParseStatus {
	need_more // the packet is not complete yet
	ok
	bad // not valid IPROTO: the stream cannot be trusted any more
}

pub struct Parsed {
pub:
	status   ParseStatus
	used     int // bytes this packet took
	response Response
	err      string
}

// parse_packet decodes the packet that starts at buf[off]. hook decodes custom
// MsgPack extension types (pass `unsafe { nil }` for none).
pub fn parse_packet(buf []u8, off int, hook msgpack.ExtHook) Parsed {
	avail := buf.len - off
	if avail < 5 {
		return Parsed{
			status: .need_more
		}
	}
	if buf[off] != u8(0xce) {
		return Parsed{
			status: .bad
			err:    'packet length is not a msgpack uint32 (got 0x${buf[off].hex()})'
		}
	}
	length := (u32(buf[off + 1]) << 24) | (u32(buf[off + 2]) << 16) | (u32(buf[off + 3]) << 8) | u32(buf[
		off + 4])
	if length == 0 || length > u32(max_packet_bytes) {
		return Parsed{
			status: .bad
			err:    'bad packet length ${length}'
		}
	}
	total := 5 + int(length)
	if avail < total {
		return Parsed{
			status: .need_more
		}
	}
	mut r := msgpack.new_reader(buf, off + 5, off + total, hook)
	resp := decode_response(mut r) or {
		return Parsed{
			status: .bad
			err:    err.msg()
		}
	}
	return Parsed{
		status:   .ok
		used:     total
		response: resp
	}
}

fn decode_response(mut r msgpack.Reader) !Response {
	mut sync_id := u64(0)
	mut code := u64(0)
	hn := r.read_map_len()!
	for _ in 0 .. hn {
		k := u64(r.read_int()!)
		if k == key_code {
			code = u64(r.read_int()!)
		} else if k == key_sync {
			sync_id = u64(r.read_int()!)
		} else {
			r.skip()!
		}
	}
	mut rows := [][]msgpack.Value{}
	mut msg := ''
	if !r.at_end() { // a header-only reply (ping) has no body
		bn := r.read_map_len()!
		for _ in 0 .. bn {
			k := u64(r.read_int()!)
			if k == key_data {
				cnt := r.read_array_len()!
				for _ in 0 .. cnt {
					if r.peek_is_array()! {
						vn := r.read_array_len()!
						mut vals := []msgpack.Value{cap: vn}
						for _ in 0 .. vn {
							vals << r.read_value()!
						}
						rows << vals
					} else {
						mut one := []msgpack.Value{}
						one << r.read_value()!
						rows << one
					}
				}
			} else if k == key_error_24 {
				msg = r.read_str() or { '' }
			} else {
				r.skip()!
			}
		}
	}
	mut err_code := 0
	if code & code_error_bit != 0 {
		err_code = int(code & 0x7fff)
		if msg.len == 0 {
			msg = 'tarantool error ${err_code}'
		}
	}
	return Response{
		sync_id:  sync_id
		code:     code
		chunk:    code == code_chunk
		rows:     rows
		err:      msg
		err_code: err_code
	}
}
