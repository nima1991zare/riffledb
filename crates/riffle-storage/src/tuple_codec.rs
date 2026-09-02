use riffle_sql::types::*;
use bytes::{Bytes, BytesMut, Buf, BufMut};
use std::collections::HashMap;
use uuid::Uuid;
use chrono::{DateTime, Utc, NaiveDate, NaiveTime, NaiveDateTime};
use serde_json::Value as JsonValue;

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Tuple {
    values: HashMap<String, ScalarValue>,
    null_bitmap: Vec<u8>,
}

impl Tuple {
    pub fn new() -> Self {
        Self {
            values: HashMap::new(),
            null_bitmap: Vec::new(),
        }
    }

    pub fn set(&mut self, key: String, value: ScalarValue) {
        self.values.insert(key, value);
    }

    pub fn get(&self, key: &str) -> Option<&ScalarValue> {
        self.values.get(key)
    }

    pub fn get_owned(&self, key: &str) -> Option<ScalarValue> {
        self.values.get(key).cloned()
    }

    pub fn remove(&mut self, key: &str) -> Option<ScalarValue> {
        self.values.remove(key)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.values.contains_key(key)
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.values.keys()
    }

    pub fn values(&self) -> impl Iterator<Item = &ScalarValue> {
        self.values.values()
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn extend(&mut self, other: Tuple) {
        self.values.extend(other.values);
    }
}

pub struct TupleCodec {
    version: u8,
}

impl TupleCodec {
    pub fn new() -> Self {
        Self { version: 1 }
    }

    pub fn encode(&self, tuple: &Tuple, schema: &TableSchema) -> Result<Bytes, String> {
        let mut buf = BytesMut::new();
        buf.put_u8(self.version);
        
        let mut null_bitmap = Vec::new();
        for (i, col) in schema.columns.iter().enumerate() {
            if tuple.values.contains_key(&col.name) {
                null_bitmap.push(1);
            } else {
                null_bitmap.push(0);
            }
        }
        
        let bitmap_bytes = self.encode_bitmap(&null_bitmap);
        buf.put_u16_le(bitmap_bytes.len() as u16);
        buf.extend_from_slice(&bitmap_bytes);
        
        for col in &schema.columns {
            if let Some(value) = tuple.values.get(&col.name) {
                self.encode_value(&mut buf, value, col.data_type)?;
            }
        }
        
        Ok(buf.freeze())
    }

    pub fn decode(&self, data: &[u8], schema: &TableSchema) -> Result<Tuple, String> {
        if data.is_empty() {
            return Err("Empty data".into());
        }
        
        let mut cursor = std::io::Cursor::new(data);
        let version = cursor.get_u8();
        if version != self.version {
            return Err(format!("Unsupported tuple version: {}", version));
        }
        
        let bitmap_len = cursor.get_u16_le() as usize;
        let mut bitmap_bytes = vec![0u8; bitmap_len];
        cursor.copy_to_slice(&mut bitmap_bytes);
        let null_bitmap = self.decode_bitmap(&bitmap_bytes);
        
        let mut tuple = Tuple::new();
        for (i, col) in schema.columns.iter().enumerate() {
            if i < null_bitmap.len() && null_bitmap[i] == 1 {
                let value = self.decode_value(&mut cursor, col.data_type)?;
                tuple.values.insert(col.name.clone(), value);
            }
        }
        
        Ok(tuple)
    }

    fn encode_bitmap(&self, bitmap: &[u8]) -> Vec<u8> {
        let mut result = Vec::new();
        for chunk in bitmap.chunks(8) {
            let mut byte = 0u8;
            for (i, &bit) in chunk.iter().enumerate() {
                if bit == 1 {
                    byte |= 1 << i;
                }
            }
            result.push(byte);
        }
        result
    }

    fn decode_bitmap(&self, bytes: &[u8]) -> Vec<u8> {
        let mut result = Vec::new();
        for &byte in bytes {
            for i in 0..8 {
                result.push((byte >> i) & 1);
            }
        }
        result
    }

    fn encode_value(&self, buf: &mut BytesMut, value: &ScalarValue, data_type: DataType) -> Result<(), String> {
        match (value, data_type) {
            (ScalarValue::Null, _) => {
                buf.put_u8(0);
            }
            (ScalarValue::Boolean(v), DataType::Boolean) => {
                buf.put_u8(1);
                buf.put_u8(*v as u8);
            }
            (ScalarValue::Int16(v), DataType::SmallInt) => {
                buf.put_u8(1);
                buf.put_i16_le(*v);
            }
            (ScalarValue::Int32(v), DataType::Integer) => {
                buf.put_u8(1);
                buf.put_i32_le(*v);
            }
            (ScalarValue::Int64(v), DataType::BigInt) => {
                buf.put_u8(1);
                buf.put_i64_le(*v);
            }
            (ScalarValue::Float32(v), DataType::Real) => {
                buf.put_u8(1);
                buf.put_f32_le(*v);
            }
            (ScalarValue::Float64(v), DataType::DoublePrecision) => {
                buf.put_u8(1);
                buf.put_f64_le(*v);
            }
            (ScalarValue::Utf8(v), DataType::Text | DataType::VarChar | DataType::Char) => {
                buf.put_u8(1);
                let bytes = v.as_bytes();
                buf.put_u32_le(bytes.len() as u32);
                buf.extend_from_slice(bytes);
            }
            (ScalarValue::Binary(v), DataType::ByteA) => {
                buf.put_u8(1);
                buf.put_u32_le(v.len() as u32);
                buf.extend_from_slice(v);
            }
            (ScalarValue::Date(v), DataType::Date) => {
                buf.put_u8(1);
                buf.put_i32_le(*v);
            }
            (ScalarValue::Timestamp(v), DataType::Timestamp) => {
                buf.put_u8(1);
                buf.put_i64_le(*v);
            }
            (ScalarValue::TimestampTz(v), DataType::TimestampTz) => {
                buf.put_u8(1);
                buf.put_i64_le(*v);
            }
            (ScalarValue::Uuid(v), DataType::Uuid) => {
                buf.put_u8(1);
                buf.extend_from_slice(v.as_bytes());
            }
            (ScalarValue::Json(v) | ScalarValue::Jsonb(v), DataType::Json | DataType::Jsonb) => {
                buf.put_u8(1);
                let json_str = serde_json::to_string(v).map_err(|e| e.to_string())?;
                let bytes = json_str.as_bytes();
                buf.put_u32_le(bytes.len() as u32);
                buf.extend_from_slice(bytes);
            }
            _ => {
                return Err(format!("Type mismatch: {:?} vs {:?}", value, data_type));
            }
        }
        Ok(())
    }

    fn decode_value(&self, cursor: &mut std::io::Cursor<&[u8]>, data_type: DataType) -> Result<ScalarValue, String> {
        let present = cursor.get_u8();
        if present == 0 {
            return Ok(ScalarValue::Null);
        }
        
        match data_type {
            DataType::Boolean => Ok(ScalarValue::Boolean(cursor.get_u8() != 0)),
            DataType::SmallInt => Ok(ScalarValue::Int16(cursor.get_i16_le())),
            DataType::Integer => Ok(ScalarValue::Int32(cursor.get_i32_le())),
            DataType::BigInt => Ok(ScalarValue::Int64(cursor.get_i64_le())),
            DataType::Real => Ok(ScalarValue::Float32(cursor.get_f32_le())),
            DataType::DoublePrecision => Ok(ScalarValue::Float64(cursor.get_f64_le())),
            DataType::Text | DataType::VarChar | DataType::Char => {
                let len = cursor.get_u32_le() as usize;
                let mut bytes = vec![0u8; len];
                cursor.copy_to_slice(&mut bytes);
                Ok(ScalarValue::Utf8(String::from_utf8(bytes).map_err(|e| e.to_string())?))
            }
            DataType::ByteA => {
                let len = cursor.get_u32_le() as usize;
                let mut bytes = vec![0u8; len];
                cursor.copy_to_slice(&mut bytes);
                Ok(ScalarValue::Binary(bytes))
            }
            DataType::Date => Ok(ScalarValue::Date(cursor.get_i32_le())),
            DataType::Timestamp => Ok(ScalarValue::Timestamp(cursor.get_i64_le())),
            DataType::TimestampTz => Ok(ScalarValue::TimestampTz(cursor.get_i64_le())),
            DataType::Uuid => {
                let mut bytes = [0u8; 16];
                cursor.copy_to_slice(&mut bytes);
                Ok(ScalarValue::Uuid(Uuid::from_bytes(bytes)))
            }
            DataType::Json | DataType::Jsonb => {
                let len = cursor.get_u32_le() as usize;
                let mut bytes = vec![0u8; len];
                cursor.copy_to_slice(&mut bytes);
                let json_str = String::from_utf8(bytes).map_err(|e| e.to_string())?;
                let json = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
                Ok(if data_type == DataType::Json { ScalarValue::Json(json) } else { ScalarValue::Jsonb(json) })
            }
            _ => Err(format!("Unsupported data type: {:?}", data_type)),
        }
    }
}

impl Default for TupleCodec {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffle_sql::types::*;

    #[test]
    fn test_tuple_encode_decode() {
        let codec = TupleCodec::new();
        let mut tuple = Tuple::new();
        tuple.set("id".to_string(), ScalarValue::Int64(42));
        tuple.set("name".to_string(), ScalarValue::Utf8("test".to_string()));
        tuple.set("active".to_string(), ScalarValue::Boolean(true));

        let schema = TableSchema::new(vec![
            ColumnDef { name: "id".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] },
            ColumnDef { name: "name".into(), data_type: DataType::Text, nullable: true, default: None, constraints: vec![] },
            ColumnDef { name: "active".into(), data_type: DataType::Boolean, nullable: false, default: None, constraints: vec![] },
        ]);

        let encoded = codec.encode(&tuple, &schema).unwrap();
        let decoded = codec.decode(&encoded, &schema).unwrap();

        assert_eq!(decoded.get("id"), Some(&ScalarValue::Int64(42)));
        assert_eq!(decoded.get("name"), Some(&ScalarValue::Utf8("test".to_string())));
        assert_eq!(decoded.get("active"), Some(&ScalarValue::Boolean(true)));
    }
}