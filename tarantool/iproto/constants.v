module iproto

// Tarantool IPROTO constants. Values match Tarantool's iproto_constants.h and the
// official Python connector.

pub const greeting_size = 128
pub const max_packet_bytes = 64 * 1024 * 1024

// request types
pub const req_select = u64(1)
pub const req_insert = u64(2)
pub const req_replace = u64(3)
pub const req_update = u64(4)
pub const req_delete = u64(5)
pub const req_auth = u64(7)
pub const req_eval = u64(8)
pub const req_upsert = u64(9)
pub const req_call = u64(10)
pub const req_execute = u64(11)
pub const req_ping = u64(0x40)

// header keys
pub const key_code = u64(0x00)
pub const key_sync = u64(0x01)
pub const key_schema_id = u64(0x05)

// body keys
pub const key_space_id = u64(0x10)
pub const key_index_id = u64(0x11)
pub const key_limit = u64(0x12)
pub const key_offset = u64(0x13)
pub const key_iterator = u64(0x14)
pub const key_key = u64(0x20)
pub const key_tuple = u64(0x21)
pub const key_function_name = u64(0x22)
pub const key_user_name = u64(0x23)
pub const key_expr = u64(0x27)
pub const key_ops = u64(0x28)
pub const key_data = u64(0x30)
pub const key_error_24 = u64(0x31)
pub const key_metadata = u64(0x32)
pub const key_sql_text = u64(0x40)
pub const key_sql_bind = u64(0x41)
pub const key_error = u64(0x52)

// response codes
pub const code_ok = u64(0)
pub const code_chunk = u64(0x80) // box.session.push: not the final reply
pub const code_error_bit = u64(0x8000)

// select iterators
pub const iter_eq = u64(0)
pub const iter_req = u64(1)
pub const iter_all = u64(2)
pub const iter_lt = u64(3)
pub const iter_le = u64(4)
pub const iter_ge = u64(5)
pub const iter_gt = u64(6)

pub const auth_chap_sha1 = 'chap-sha1'
