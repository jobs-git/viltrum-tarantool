module msgpack

// Value is every MsgPack value a driver can send or receive. It is recursive (arrays
// and maps hold Values) and carries typed wrappers for the MsgPack extension types
// Tarantool uses, so nothing is silently dropped.
//
// Decoding gives: integers as i64 (u64 only above i64's range), floats as f64,
// str as string, bin as Bin, arrays as []Value, maps as Map, nil as Nil, and ext
// types as Decimal / Uuid / Datetime / Interval, or Ext for any other type.
// Encoding also accepts `int`.

pub const ext_decimal = i8(1)
pub const ext_uuid = i8(2)
pub const ext_error = i8(3)
pub const ext_datetime = i8(4)
pub const ext_interval = i8(6)

pub struct Nil {}

// Bin is MsgPack bin (raw bytes), distinct from str.
pub struct Bin {
pub:
	data []u8
}

pub struct Pair {
pub:
	key Value
	val Value
}

// Map keeps its pairs in wire order; keys may be any Value.
pub struct Map {
pub:
	pairs []Pair
}

// Ext is an extension type this package has no typed wrapper for.
pub struct Ext {
pub:
	typ  i8
	data []u8
}

// Decimal is Tarantool's decimal (ext 1), held as its decimal text: "-123.45".
pub struct Decimal {
pub:
	text string
}

// Uuid is Tarantool's uuid (ext 2): 16 bytes.
pub struct Uuid {
pub:
	bytes []u8
}

// Datetime is Tarantool's datetime (ext 4).
pub struct Datetime {
pub:
	seconds   i64 // since the Unix epoch
	nsec      int
	tz_offset int // minutes from UTC
	tz_index  int
}

// Interval is Tarantool's interval (ext 6); zero fields are not sent.
pub struct Interval {
pub:
	year   i64
	month  i64
	week   i64
	day    i64
	hour   i64
	minute i64
	second i64
	nsec   i64
	adjust i64
}

pub type Value = Nil
	| bool
	| int
	| i64
	| u64
	| f64
	| string
	| Bin
	| []Value
	| Map
	| Ext
	| Decimal
	| Uuid
	| Datetime
	| Interval

const hex_digits = '0123456789abcdef'

// str is the canonical 8-4-4-4-12 form.
pub fn (u Uuid) str() string {
	mut out := []u8{cap: 36}
	for i, b in u.bytes {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out << u8(`-`)
		}
		out << hex_digits[b >> 4]
		out << hex_digits[b & 0x0f]
	}
	return out.bytestr()
}

// uuid_from_string parses the 8-4-4-4-12 form (dashes optional).
pub fn uuid_from_string(s string) !Uuid {
	plain := s.replace('-', '')
	if plain.len != 32 {
		return error('uuid must have 32 hex digits')
	}
	mut out := []u8{cap: 16}
	for i := 0; i < 32; i += 2 {
		hi := hex_val(plain[i])!
		lo := hex_val(plain[i + 1])!
		out << u8((hi << 4) | lo)
	}
	return Uuid{
		bytes: out
	}
}

fn hex_val(c u8) !u8 {
	if c >= 48 && c <= 57 {
		return c - 48
	}
	if c >= 97 && c <= 102 {
		return c - 87
	}
	if c >= 65 && c <= 70 {
		return c - 55
	}
	return error('not a hex digit')
}
