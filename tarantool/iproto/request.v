module iproto

import tarantool.msgpack

fn write_header(mut b []u8, req_type u64, sync_id u64) {
	msgpack.write_map_len(mut b, 2)
	msgpack.write_uint(mut b, 0x00)
	msgpack.write_uint(mut b, req_type)
	msgpack.write_uint(mut b, 0x01)
	msgpack.write_uint(mut b, sync_id)
}

fn frame(header []u8, body []u8) []u8 {
	mut payload := []u8{cap: header.len + body.len}
	payload << header
	payload << body
	mut out := []u8{cap: 5 + payload.len}
	out << u8(0xCE)
	out << u8((payload.len >> 24) & 0xFF)
	out << u8((payload.len >> 16) & 0xFF)
	out << u8((payload.len >> 8) & 0xFF)
	out << u8(payload.len & 0xFF)
	out << payload
	return out
}

fn write_values(mut b []u8, vals []msgpack.Value) ! {
	msgpack.write_array_len(mut b, vals.len)
	for v in vals {
		msgpack.encode(mut b, v)!
	}
}

pub fn select_request(sync_id u64, space u64, index u64, iterator u64, limit u64, offset u64, key []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 6)
	msgpack.write_uint(mut body, 0x10)
	msgpack.write_uint(mut body, space)
	msgpack.write_uint(mut body, 0x11)
	msgpack.write_uint(mut body, index)
	msgpack.write_uint(mut body, 0x12)
	msgpack.write_uint(mut body, limit)
	msgpack.write_uint(mut body, 0x13)
	msgpack.write_uint(mut body, offset)
	msgpack.write_uint(mut body, 0x14)
	msgpack.write_uint(mut body, iterator)
	msgpack.write_uint(mut body, 0x20)
	write_values(mut body, key)!
	mut header := []u8{}
	write_header(mut header, 1, sync_id)
	return frame(header, body)
}

pub fn insert_request(sync_id u64, space u64, tuple []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 2)
	msgpack.write_uint(mut body, 0x10)
	msgpack.write_uint(mut body, space)
	msgpack.write_uint(mut body, 0x21)
	write_values(mut body, tuple)!
	mut header := []u8{}
	write_header(mut header, 2, sync_id)
	return frame(header, body)
}

pub fn replace_request(sync_id u64, space u64, tuple []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 2)
	msgpack.write_uint(mut body, 0x10)
	msgpack.write_uint(mut body, space)
	msgpack.write_uint(mut body, 0x21)
	write_values(mut body, tuple)!
	mut header := []u8{}
	write_header(mut header, 3, sync_id)
	return frame(header, body)
}

pub fn update_request(sync_id u64, space u64, index u64, key []msgpack.Value, ops []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 4)
	msgpack.write_uint(mut body, 0x10)
	msgpack.write_uint(mut body, space)
	msgpack.write_uint(mut body, 0x11)
	msgpack.write_uint(mut body, index)
	msgpack.write_uint(mut body, 0x20)
	write_values(mut body, key)!
	msgpack.write_uint(mut body, 0x21)
	write_values(mut body, ops)!
	mut header := []u8{}
	write_header(mut header, 4, sync_id)
	return frame(header, body)
}

pub fn upsert_request(sync_id u64, space u64, tuple []msgpack.Value, ops []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 3)
	msgpack.write_uint(mut body, 0x10)
	msgpack.write_uint(mut body, space)
	msgpack.write_uint(mut body, 0x21)
	write_values(mut body, tuple)!
	msgpack.write_uint(mut body, 0x25)
	write_values(mut body, ops)!
	mut header := []u8{}
	write_header(mut header, 9, sync_id)
	return frame(header, body)
}

pub fn delete_request(sync_id u64, space u64, index u64, key []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 3)
	msgpack.write_uint(mut body, 0x10)
	msgpack.write_uint(mut body, space)
	msgpack.write_uint(mut body, 0x11)
	msgpack.write_uint(mut body, index)
	msgpack.write_uint(mut body, 0x20)
	write_values(mut body, key)!
	mut header := []u8{}
	write_header(mut header, 5, sync_id)
	return frame(header, body)
}

pub fn call_request(sync_id u64, function string, args []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 2)
	msgpack.write_uint(mut body, 0x22)
	msgpack.write_str(mut body, function)
	msgpack.write_uint(mut body, 0x21)
	write_values(mut body, args)!
	mut header := []u8{}
	write_header(mut header, 6, sync_id)
	return frame(header, body)
}

pub fn eval_request(sync_id u64, expr string, args []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 2)
	msgpack.write_uint(mut body, 0x24)
	msgpack.write_str(mut body, expr)
	msgpack.write_uint(mut body, 0x21)
	write_values(mut body, args)!
	mut header := []u8{}
	write_header(mut header, 8, sync_id)
	return frame(header, body)
}

pub fn execute_request(sync_id u64, sql_text string, binds []msgpack.Value) ![]u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 2)
	msgpack.write_uint(mut body, 0x2C)
	msgpack.write_str(mut body, sql_text)
	msgpack.write_uint(mut body, 0x2B)
	write_values(mut body, binds)!
	mut header := []u8{}
	write_header(mut header, 10, sync_id)
	return frame(header, body)
}

pub fn ping_request(sync_id u64) []u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 0)
	mut header := []u8{}
	write_header(mut header, 64, sync_id)
	return frame(header, body)
}

pub fn auth_request(sync_id u64, user string, scramble []u8) []u8 {
	mut body := []u8{}
	msgpack.write_map_len(mut body, 2)
	msgpack.write_uint(mut body, 0x23)
	msgpack.write_str(mut body, user)
	msgpack.write_uint(mut body, 0x21)
	msgpack.write_array_len(mut body, 2)
	msgpack.write_str(mut body, 'chap-sha1')
	msgpack.write_bin(mut body, scramble)
	mut header := []u8{}
	write_header(mut header, 7, sync_id)
	return frame(header, body)
}