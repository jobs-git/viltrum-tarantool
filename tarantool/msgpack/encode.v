module msgpack

import math

// Encoding appends to a caller-owned buffer, so a request is built with no
// intermediate allocations: `mut b := []u8{}; msgpack.encode(mut b, v)!`.

fn put_be(mut b []u8, v u64, n int) {
	for i := n - 1; i >= 0; i-- {
		b << u8((v >> u64(i * 8)) & 0xff)
	}
}

fn put_le(mut b []u8, v u64, n int) {
	for i in 0 .. n {
		b << u8((v >> u64(i * 8)) & 0xff)
	}
}

pub fn write_nil(mut b []u8) {
	b << u8(0xc0)
}

pub fn write_bool(mut b []u8, v bool) {
	if v {
		b << u8(0xc3)
	} else {
		b << u8(0xc2)
	}
}

pub fn write_uint(mut b []u8, n u64) {
	if n < 128 {
		b << u8(n)
	} else if n <= 0xff {
		b << u8(0xcc)
		b << u8(n)
	} else if n <= 0xffff {
		b << u8(0xcd)
		put_be(mut b, n, 2)
	} else if n <= 0xffffffff {
		b << u8(0xce)
		put_be(mut b, n, 4)
	} else {
		b << u8(0xcf)
		put_be(mut b, n, 8)
	}
}

pub fn write_int(mut b []u8, n i64) {
	if n >= 0 {
		write_uint(mut b, u64(n))
	} else if n >= -32 {
		b << u8(0xe0 | (n & 0x1f))
	} else if n >= -128 {
		b << u8(0xd0)
		b << u8(n)
	} else if n >= -32768 {
		b << u8(0xd1)
		put_be(mut b, u64(n), 2)
	} else if n >= -2147483648 {
		b << u8(0xd2)
		put_be(mut b, u64(n), 4)
	} else {
		b << u8(0xd3)
		put_be(mut b, u64(n), 8)
	}
}

pub fn write_f64(mut b []u8, v f64) {
	b << u8(0xcb)
	put_be(mut b, math.f64_bits(v), 8)
}

pub fn write_str(mut b []u8, s string) {
	l := s.len
	if l < 32 {
		b << u8(0xa0 | l)
	} else if l <= 0xff {
		b << u8(0xd9)
		b << u8(l)
	} else if l <= 0xffff {
		b << u8(0xda)
		put_be(mut b, u64(l), 2)
	} else {
		b << u8(0xdb)
		put_be(mut b, u64(l), 4)
	}
	b << s.bytes()
}

pub fn write_bin(mut b []u8, data []u8) {
	l := data.len
	if l <= 0xff {
		b << u8(0xc4)
		b << u8(l)
	} else if l <= 0xffff {
		b << u8(0xc5)
		put_be(mut b, u64(l), 2)
	} else {
		b << u8(0xc6)
		put_be(mut b, u64(l), 4)
	}
	b << data
}

pub fn write_array_len(mut b []u8, n int) {
	if n < 16 {
		b << u8(0x90 | n)
	} else if n <= 0xffff {
		b << u8(0xdc)
		put_be(mut b, u64(n), 2)
	} else {
		b << u8(0xdd)
		put_be(mut b, u64(n), 4)
	}
}

pub fn write_map_len(mut b []u8, n int) {
	if n < 16 {
		b << u8(0x80 | n)
	} else if n <= 0xffff {
		b << u8(0xde)
		put_be(mut b, u64(n), 2)
	} else {
		b << u8(0xdf)
		put_be(mut b, u64(n), 4)
	}
}

// write_ext writes an extension value: fixext for 1/2/4/8/16 bytes, else ext 8/16/32.
pub fn write_ext(mut b []u8, typ i8, data []u8) {
	n := data.len
	if n == 1 {
		b << u8(0xd4)
	} else if n == 2 {
		b << u8(0xd5)
	} else if n == 4 {
		b << u8(0xd6)
	} else if n == 8 {
		b << u8(0xd7)
	} else if n == 16 {
		b << u8(0xd8)
	} else if n <= 0xff {
		b << u8(0xc7)
		b << u8(n)
	} else if n <= 0xffff {
		b << u8(0xc8)
		put_be(mut b, u64(n), 2)
	} else {
		b << u8(0xc9)
		put_be(mut b, u64(n), 4)
	}
	b << u8(typ)
	b << data
}

// encode appends v. It fails only for values that cannot be represented: a Decimal
// whose text is not a decimal number, or a Uuid that is not 16 bytes.
pub fn encode(mut b []u8, v Value) ! {
	match v {
		Nil {
			write_nil(mut b)
		}
		bool {
			write_bool(mut b, v)
		}
		int {
			write_int(mut b, i64(v))
		}
		i64 {
			write_int(mut b, v)
		}
		u64 {
			write_uint(mut b, v)
		}
		f64 {
			write_f64(mut b, v)
		}
		string {
			write_str(mut b, v)
		}
		Bin {
			write_bin(mut b, v.data)
		}
		[]Value {
			write_array_len(mut b, v.len)
			for x in v {
				encode(mut b, x)!
			}
		}
		Map {
			write_map_len(mut b, v.pairs.len)
			for p in v.pairs {
				encode(mut b, p.key)!
				encode(mut b, p.val)!
			}
		}
		Ext {
			write_ext(mut b, v.typ, v.data)
		}
		Decimal {
			write_ext(mut b, ext_decimal, decimal_to_ext(v.text)!)
		}
		Uuid {
			if v.bytes.len != 16 {
				return error('uuid must be 16 bytes')
			}
			write_ext(mut b, ext_uuid, v.bytes)
		}
		Datetime {
			write_ext(mut b, ext_datetime, datetime_to_ext(v))
		}
		Interval {
			write_ext(mut b, ext_interval, interval_to_ext(v))
		}
	}
}

// encode_array writes vals as one MsgPack array.
pub fn encode_array(mut b []u8, vals []Value) ! {
	write_array_len(mut b, vals.len)
	for x in vals {
		encode(mut b, x)!
	}
}
