//! Thrift compact protocol, which Parquet uses for its metadata.

use crate::snappy::put_varint;

#[derive(Clone, Copy)]
pub enum Type {
    I16 = 4,
    I32 = 5,
    I64 = 6,
    Binary = 8,
    List = 9,
    Struct = 12,
}

/// A struct under construction. Fields must be added in increasing order of ID.
pub struct Struct {
    bytes: Vec<u8>,
    last_id: i16,
}

impl Struct {
    pub fn new() -> Self {
        Self { bytes: Vec::new(), last_id: 0 }
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.bytes.push(0);
        self.bytes
    }

    fn field(&mut self, id: i16, ty: Type) {
        let step = id - self.last_id;
        debug_assert!((1..=15).contains(&step), "longer steps need another encoding");
        self.bytes.push((step as u8) << 4 | ty as u8);
        self.last_id = id;
    }

    pub fn i16(&mut self, id: i16, value: i16) {
        self.field(id, Type::I16);
        put_zigzag(&mut self.bytes, value as i64);
    }

    pub fn i32(&mut self, id: i16, value: i32) {
        self.field(id, Type::I32);
        put_zigzag(&mut self.bytes, value as i64);
    }

    pub fn i64(&mut self, id: i16, value: i64) {
        self.field(id, Type::I64);
        put_zigzag(&mut self.bytes, value);
    }

    pub fn string(&mut self, id: i16, value: &str) {
        self.field(id, Type::Binary);
        self.bytes.extend(encode_string(value));
    }

    pub fn structure(&mut self, id: i16, value: Struct) {
        self.field(id, Type::Struct);
        self.bytes.extend(value.finish());
    }

    pub fn list_i32(&mut self, id: i16, values: &[i32]) {
        let encode = |&v: &i32| {
            let mut bytes = Vec::new();
            put_zigzag(&mut bytes, v as i64);
            bytes
        };
        self.list(id, Type::I32, values.iter().map(encode).collect());
    }

    pub fn list_string(&mut self, id: i16, values: &[&str]) {
        self.list(id, Type::Binary, values.iter().map(|s| encode_string(s)).collect());
    }

    /// Adds a list of values that are already encoded.
    pub fn list(&mut self, id: i16, item_type: Type, items: Vec<Vec<u8>>) {
        self.field(id, Type::List);
        if items.len() < 15 {
            self.bytes.push((items.len() as u8) << 4 | item_type as u8);
        } else {
            self.bytes.push(0xF0 | item_type as u8);
            put_varint(&mut self.bytes, items.len() as u64);
        }
        self.bytes.extend(items.concat());
    }
}

fn put_zigzag(out: &mut Vec<u8>, value: i64) {
    put_varint(out, ((value << 1) ^ (value >> 63)) as u64);
}

fn encode_string(value: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_varint(&mut bytes, value.len() as u64);
    bytes.extend_from_slice(value.as_bytes());
    bytes
}
