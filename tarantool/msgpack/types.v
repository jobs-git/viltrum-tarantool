module msgpack

// Payload codecs for the MsgPack extension types Tarantool uses.

// ---- decimal (ext 1): msgpack int scale, then packed BCD digits ending in a sign nibble

fn decimal_to_ext(text string) ![]u8 {
	mut s := text.trim_space()
	mut neg := false
	if s.starts_with('-') {
		neg = true
		s = s[1..]
	} else if s.starts_with('+') {
		s = s[1..]
	}
	mut digits := ''
	mut scale := 0
	if s.contains('.') {
		parts := s.split('.')
		if parts.len != 2 {
			return error('not a decimal number: "${text}"')
		}
		digits = parts[0] + parts[1]
		scale = parts[1].len
	} else {
		digits = s
	}
	if digits.len == 0 || digits.len > 38 {
		return error('a decimal has 1 to 38 digits: "${text}"')
	}
	for ch in digits.bytes() {
		if ch < 48 || ch > 57 {
			return error('not a decimal number: "${text}"')
		}
	}
	mut nibbles := []u8{}
	if (digits.len + 1) % 2 != 0 {
		nibbles << u8(0) // pad so that digits + sign fill whole bytes
	}
	for ch in digits.bytes() {
		nibbles << (ch - 48)
	}
	mut sign := u8(0x0c)
	if neg {
		sign = u8(0x0d)
	}
	nibbles << sign
	mut out := []u8{}
	write_int(mut out, i64(scale))
	for i := 0; i < nibbles.len; i += 2 {
		out << u8((nibbles[i] << 4) | nibbles[i + 1])
	}
	return out
}

fn decimal_from_ext(data []u8) !Decimal {
	mut r := new_reader(data, 0, data.len, unsafe { nil })
	scale := int(r.read_int()!)
	if r.pos >= data.len {
		return error('decimal ext has no digits')
	}
	bcd := data[r.pos..]
	mut digits := []u8{}
	for i, bb in bcd {
		digits << ((bb >> 4) + 48)
		if i < bcd.len - 1 {
			digits << ((bb & 0x0f) + 48)
		}
	}
	sign := bcd[bcd.len - 1] & 0x0f
	neg := sign == 0x0b || sign == 0x0d
	mut start := 0
	for start < digits.len - 1 && digits[start] == 48 {
		start++
	}
	ds := digits[start..].bytestr()
	mut text := ''
	if ds == '0' {
		text = '0'
	} else if scale <= 0 {
		text = ds + '0'.repeat(-scale)
	} else if scale >= ds.len {
		text = '0.' + '0'.repeat(scale - ds.len) + ds
	} else {
		text = ds[..ds.len - scale] + '.' + ds[ds.len - scale..]
	}
	if neg && ds != '0' {
		text = '-' + text
	}
	return Decimal{
		text: text
	}
}

// ---- datetime (ext 4): little-endian seconds, then optionally nsec, tz offset, tz index

fn le(data []u8, off int, n int) u64 {
	mut v := u64(0)
	for i := n - 1; i >= 0; i-- {
		v = (v << 8) | u64(data[off + i])
	}
	return v
}

fn datetime_to_ext(d Datetime) []u8 {
	mut out := []u8{cap: 16}
	put_le(mut out, u64(d.seconds), 8)
	if d.nsec != 0 || d.tz_offset != 0 || d.tz_index != 0 {
		put_le(mut out, u64(i64(d.nsec)), 4)
		put_le(mut out, u64(i64(d.tz_offset)), 2)
		put_le(mut out, u64(i64(d.tz_index)), 2)
	}
	return out
}

fn datetime_from_ext(data []u8) !Datetime {
	if data.len != 8 && data.len != 16 {
		return error('datetime ext must be 8 or 16 bytes, got ${data.len}')
	}
	seconds := i64(le(data, 0, 8))
	if data.len == 8 {
		return Datetime{
			seconds: seconds
		}
	}
	return Datetime{
		seconds:   seconds
		nsec:      int(i32(u32(le(data, 8, 4))))
		tz_offset: int(i16(u16(le(data, 12, 2))))
		tz_index:  int(i16(u16(le(data, 14, 2))))
	}
}

// ---- interval (ext 6): a field count, then (field id, value) msgpack int pairs

const iv_year = 0
const iv_month = 1
const iv_week = 2
const iv_day = 3
const iv_hour = 4
const iv_minute = 5
const iv_second = 6
const iv_nsec = 7
const iv_adjust = 8

fn put_field(mut out []u8, id int, v i64) {
	if v != 0 {
		write_uint(mut out, u64(id))
		write_int(mut out, v)
	}
}

fn interval_to_ext(iv Interval) []u8 {
	mut fields := []u8{}
	put_field(mut fields, iv_year, iv.year)
	put_field(mut fields, iv_month, iv.month)
	put_field(mut fields, iv_week, iv.week)
	put_field(mut fields, iv_day, iv.day)
	put_field(mut fields, iv_hour, iv.hour)
	put_field(mut fields, iv_minute, iv.minute)
	put_field(mut fields, iv_second, iv.second)
	put_field(mut fields, iv_nsec, iv.nsec)
	put_field(mut fields, iv_adjust, iv.adjust)
	mut count := 0
	for v in [iv.year, iv.month, iv.week, iv.day, iv.hour, iv.minute, iv.second, iv.nsec, iv.adjust] {
		if v != 0 {
			count++
		}
	}
	mut out := []u8{cap: fields.len + 1}
	out << u8(count)
	out << fields
	return out
}

fn interval_from_ext(data []u8) !Interval {
	if data.len == 0 {
		return error('empty interval ext')
	}
	count := int(data[0])
	mut r := new_reader(data, 1, data.len, unsafe { nil })
	mut year := i64(0)
	mut month := i64(0)
	mut week := i64(0)
	mut day := i64(0)
	mut hour := i64(0)
	mut minute := i64(0)
	mut second := i64(0)
	mut nsec := i64(0)
	mut adjust := i64(0)
	for _ in 0 .. count {
		id := int(r.read_int()!)
		v := r.read_int()!
		if id == iv_year {
			year = v
		} else if id == iv_month {
			month = v
		} else if id == iv_week {
			week = v
		} else if id == iv_day {
			day = v
		} else if id == iv_hour {
			hour = v
		} else if id == iv_minute {
			minute = v
		} else if id == iv_second {
			second = v
		} else if id == iv_nsec {
			nsec = v
		} else if id == iv_adjust {
			adjust = v
		}
	}
	return Interval{
		year:   year
		month:  month
		week:   week
		day:    day
		hour:   hour
		minute: minute
		second: second
		nsec:   nsec
		adjust: adjust
	}
}
