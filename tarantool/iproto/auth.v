module iproto

import crypto.sha1

// chap_sha1_scramble is Tarantool's chap-sha1 proof:
//   sha1(password) xor sha1(salt || sha1(sha1(password)))
// salt is the 20 bytes from parse_greeting (salt first, then the double hash).
pub fn chap_sha1_scramble(password string, salt []u8) []u8 {
	step1 := sha1.sum(password.bytes())
	step2 := sha1.sum(step1)
	mut salted := []u8{cap: salt.len + step2.len}
	salted << salt
	salted << step2
	step3 := sha1.sum(salted)
	mut out := []u8{len: 20}
	for i in 0 .. 20 {
		out[i] = step1[i] ^ step3[i]
	}
	return out
}
