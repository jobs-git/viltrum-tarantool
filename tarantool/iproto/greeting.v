module iproto

import encoding.base64

// Greeting is the 128 bytes a server sends on connect: line 1 the version banner,
// line 2 the base64 session salt.
pub struct Greeting {
pub:
	version string
	salt    []u8 // the first 20 decoded bytes, which is what chap-sha1 uses
}

pub fn parse_greeting(g []u8) !Greeting {
	if g.len < greeting_size {
		return error('short greeting')
	}
	version := g[..64].bytestr().trim_space()
	line := g[64..greeting_size].bytestr().split('\n')[0].trim_space()
	decoded := base64.decode(line)
	if decoded.len < 20 {
		return error('greeting salt is shorter than 20 bytes')
	}
	return Greeting{
		version: version
		salt:    decoded[..20].clone()
	}
}
