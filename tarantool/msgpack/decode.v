module msgpack

import math

const max_depth = 64

// ExtHook lets a caller decode extension types this package does not know. Return
// none to fall through to the built-in types (and then to Ext).
pub type ExtHook = fn (typ i8, data []u8) ?Value

// Reader decodes from data[pos..end]. Every read is bounds checked: malformed or
// truncated input is an error, never an out-of-range panic.
pub struct Reader {
pub:
	data []u8
	end  int
pub mut:
	pos      int
	ext_hook ExtHook = unsafe { nil }
}

pub fn new_reader(data []u8, start int, end int, hook ExtHook) Reader {
	return Reader{
		data:     data
		end:      end
		pos:      start
		ext_hook: hook
	}
}

pub fn (r &Reader) at_end() bool {
	return r.pos >= r.end
}

fn (r &Reader) need(n int) ! {
	if n < 0 || r.pos + n > r.end {
		return error('truncated msgpack')
	}
}

pub fn (mut r Reader) next_u8() !u8 {
	r.need(1)!
	b := r.data[r.pos]
	r.pos++
	return b
}

pub fn (mut r Reader) peek() !u8 {
	r.need(1)!
	return r.data[r.pos]
}

pub fn (mut r Reader) peek_is_array() !bool {
	b := r.peek()!
	return (b >= 0x90 && b <= 0x9f) || b == 0xdc || b == 0xdd
}

// be reads n bytes as a big-endian unsigned integer, in a fixed order.
fn (mut r Reader) be(n int) !u64 {
	r.need(n)!
	mut v := u64(0)
	for _ in 0 .. n {
		v = (v << 8) | u64(r.data[r.pos])
		r.pos++
	}
	return v
}

fn (mut r Reader) take(n int) ![]u8 {
	r.need(n)!
	out := r.data[r.pos..r.pos + n].clone()
	r.pos += n
	return out
}

fn (mut r Reader) take_str(n int) !string {
	r.need(n)!
	s := r.data[r.pos..r.pos + n].bytestr()
	r.pos += n
	return s
}

pub fn (mut r Reader) read_array_len() !int {
	b := r.next_u8()!
	mut n := 0
	if b >= 0x90 && b <= 0x9f {
		n = int(b & 0x0f)
	} else if b == 0xdc {
		n = int(r.be(2)!)
	} else if b == 0xdd {
		n = int(r.be(4)!)
	} else {
		return error('expected an array, got 0x${b.hex()}')
	}
	if n > r.end - r.pos { // every element takes at least a byte
		return error('array length exceeds the packet')
	}
	return n
}

pub fn (mut r Reader) read_map_len() !int {
	b := r.next_u8()!
	mut n := 0
	if b >= 0x80 && b <= 0x8f {
		n = int(b & 0x0f)
	} else if b == 0xde {
		n = int(r.be(2)!)
	} else if b == 0xdf {
		n = int(r.be(4)!)
	} else {
		return error('expected a map, got 0x${b.hex()}')
	}
	if n * 2 > r.end - r.pos { // a key and a value, a byte each at least
		return error('map length exceeds the packet')
	}
	return n
}

// read_int reads any MsgPack integer that fits an i64.
pub fn (mut r Reader) read_int() !i64 {
	v := r.value(0)!
	match v {
		i64 {
			return v
		}
		u64 {
			return error('integer does not fit an i64')
		}
		else {
			return error('expected an integer')
		}
	}
}

// read_str reads a str (or a bin, as text).
pub fn (mut r Reader) read_str() !string {
	v := r.value(0)!
	match v {
		string {
			return v
		}
		Bin {
			return v.data.bytestr()
		}
		else {
			return error('expected a string')
		}
	}
}

pub fn (mut r Reader) read_value() !Value {
	return r.value(0)
}

// skip steps over one whole value.
pub fn (mut r Reader) skip() ! {
	_ = r.value(0)!
}

fn uint64_value(u u64) Value {
	if u > u64(9223372036854775807) {
		return Value(u)
	}
	return Value(i64(u))
}

fn (mut r Reader) str_value(n int) !Value {
	s := r.take_str(n)!
	return Value(s)
}

fn (mut r Reader) bin_value(n int) !Value {
	d := r.take(n)!
	return Value(Bin{
		data: d
	})
}

fn (mut r Reader) array(n int, depth int) !Value {
	if n > r.end - r.pos {
		return error('array length exceeds the packet')
	}
	mut out := []Value{cap: n}
	for _ in 0 .. n {
		out << r.value(depth + 1)!
	}
	return Value(out)
}

fn (mut r Reader) map_value(n int, depth int) !Value {
	if n * 2 > r.end - r.pos {
		return error('map length exceeds the packet')
	}
	mut pairs := []Pair{cap: n}
	for _ in 0 .. n {
		k := r.value(depth + 1)!
		v := r.value(depth + 1)!
		pairs << Pair{
			key: k
			val: v
		}
	}
	return Value(Map{
		pairs: pairs
	})
}

fn (mut r Reader) ext(size int) !Value {
	t := r.next_u8()!
	data := r.take(size)!
	return r.make_ext(i8(t), data)
}

fn (mut r Reader) make_ext(typ i8, data []u8) !Value {
	if r.ext_hook != unsafe { nil } {
		if v := r.ext_hook(typ, data) {
			return v
		}
	}
	if typ == ext_decimal {
		return Value(decimal_from_ext(data)!)
	}
	if typ == ext_uuid {
		if data.len != 16 {
			return error('uuid ext is not 16 bytes')
		}
		return Value(Uuid{
			bytes: data
		})
	}
	if typ == ext_datetime {
		return Value(datetime_from_ext(data)!)
	}
	if typ == ext_interval {
		return Value(interval_from_ext(data)!)
	}
	return Value(Ext{
		typ:  typ
		data: data
	})
}

fn (mut r Reader) value(depth int) !Value {
	if depth > max_depth {
		return error('msgpack nested too deep')
	}
	b := r.next_u8()!
	if b <= 0x7f {
		return Value(i64(b))
	}
	if b >= 0xe0 {
		return Value(i64(i8(b)))
	}
	if b >= 0xa0 && b <= 0xbf {
		return r.str_value(int(b & 0x1f))
	}
	if b >= 0x90 && b <= 0x9f {
		return r.array(int(b & 0x0f), depth)
	}
	if b >= 0x80 && b <= 0x8f {
		return r.map_value(int(b & 0x0f), depth)
	}
	match b {
		0xc0 {
			return Value(Nil{})
		}
		0xc2 {
			return Value(false)
		}
		0xc3 {
			return Value(true)
		}
		0xc4 {
			return r.bin_value(int(r.be(1)!))
		}
		0xc5 {
			return r.bin_value(int(r.be(2)!))
		}
		0xc6 {
			return r.bin_value(int(r.be(4)!))
		}
		0xc7 {
			return r.ext(int(r.be(1)!))
		}
		0xc8 {
			return r.ext(int(r.be(2)!))
		}
		0xc9 {
			return r.ext(int(r.be(4)!))
		}
		0xca {
			return Value(f64(math.f32_from_bits(u32(r.be(4)!))))
		}
		0xcb {
			return Value(math.f64_from_bits(r.be(8)!))
		}
		0xcc {
			return Value(i64(r.be(1)!))
		}
		0xcd {
			return Value(i64(r.be(2)!))
		}
		0xce {
			return Value(i64(r.be(4)!))
		}
		0xcf {
			return uint64_value(r.be(8)!)
		}
		0xd0 {
			return Value(i64(i8(u8(r.be(1)!))))
		}
		0xd1 {
			return Value(i64(i16(u16(r.be(2)!))))
		}
		0xd2 {
			return Value(i64(i32(u32(r.be(4)!))))
		}
		0xd3 {
			return Value(i64(r.be(8)!))
		}
		0xd4 {
			return r.ext(1)
		}
		0xd5 {
			return r.ext(2)
		}
		0xd6 {
			return r.ext(4)
		}
		0xd7 {
			return r.ext(8)
		}
		0xd8 {
			return r.ext(16)
		}
		0xd9 {
			return r.str_value(int(r.be(1)!))
		}
		0xda {
			return r.str_value(int(r.be(2)!))
		}
		0xdb {
			return r.str_value(int(r.be(4)!))
		}
		0xdc {
			return r.array(int(r.be(2)!), depth)
		}
		0xdd {
			return r.array(int(r.be(4)!), depth)
		}
		0xde {
			return r.map_value(int(r.be(2)!), depth)
		}
		0xdf {
			return r.map_value(int(r.be(4)!), depth)
		}
		else {
			return error('unknown msgpack type 0x${b.hex()}')
		}
	}
}
