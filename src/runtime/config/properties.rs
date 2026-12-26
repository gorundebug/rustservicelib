//! Arbitrary configuration keys with typed reads. Missing differs from malformed.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Properties {
    values: BTreeMap<String, Value>,
    #[serde(skip)]
    path: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PropertyError {
    pub path: String,
    pub expected: &'static str,
}
impl std::fmt::Display for PropertyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "property {:?}: expected {}", self.path, self.expected)
    }
}
impl std::error::Error for PropertyError {}

#[derive(Clone, Debug)]
pub struct PropertyValue {
    value: Value,
    path: String,
}
impl PropertyValue {
    fn error(&self, expected: &'static str) -> PropertyError {
        PropertyError {
            path: self.path.clone(),
            expected,
        }
    }
    pub fn is_null(&self) -> bool {
        self.value.is_null()
    }
    pub fn string(&self) -> Result<String, PropertyError> {
        self.value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| self.error("string"))
    }
    pub fn bool(&self) -> Result<bool, PropertyError> {
        self.value.as_bool().ok_or_else(|| self.error("boolean"))
    }
    pub fn int64(&self) -> Result<i64, PropertyError> {
        if let Some(value) = self.value.as_i64() {
            return Ok(value);
        }
        if let Some(value) = self.value.as_f64()
            && value.is_finite()
            && value.fract() == 0.
            && value >= -(2_f64.powi(63))
            && value < 2_f64.powi(63)
        {
            return Ok(value as i64);
        }
        Err(self.error("int64 without overflow"))
    }
    pub fn uint64(&self) -> Result<u64, PropertyError> {
        if let Some(value) = self.value.as_u64() {
            return Ok(value);
        }
        if let Some(value) = self.value.as_f64()
            && value.is_finite()
            && value.fract() == 0.
            && value >= 0.
            && value < 2_f64.powi(64)
        {
            return Ok(value as u64);
        }
        Err(self.error("uint64 without overflow"))
    }
    pub fn float64(&self) -> Result<f64, PropertyError> {
        self.value
            .as_f64()
            .filter(|v| v.is_finite())
            .ok_or_else(|| self.error("finite number"))
    }
    pub fn float32(&self) -> Result<f32, PropertyError> {
        let value = self.float64()? as f32;
        if !value.is_finite() {
            return Err(self.error("finite float32"));
        }
        Ok(value)
    }
    /// Signed nanoseconds. Unit strings use ns/us/µs/ms/s/m/h; numbers mean ms.
    pub fn duration(&self) -> Result<i64, PropertyError> {
        let result = match &self.value {
            Value::String(text) => parse_duration(text),
            Value::Number(number) => decimal_nanos(&number.to_string(), 1_000_000),
            _ => None,
        };
        result
            .and_then(|v| i64::try_from(v).ok())
            .ok_or_else(|| self.error("whole nanoseconds within signed 64-bit duration"))
    }
    pub fn object(&self) -> Result<Properties, PropertyError> {
        self.value
            .as_object()
            .map(|object| Properties {
                values: object.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                path: self.path.clone(),
            })
            .ok_or_else(|| self.error("object"))
    }
    pub fn array(&self) -> Result<Vec<PropertyValue>, PropertyError> {
        self.value
            .as_array()
            .map(|values| {
                values
                    .iter()
                    .enumerate()
                    .map(|(i, value)| PropertyValue {
                        value: value.clone(),
                        path: format!("{}[{i}]", self.path),
                    })
                    .collect()
            })
            .ok_or_else(|| self.error("array"))
    }
}

// Checked decimal arithmetic avoids floating-point rounding in sub-ms durations.
fn decimal_nanos(text: &str, scale: i128) -> Option<i128> {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(i) => (&text[..i], text[i + 1..].parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}").parse::<i128>().ok()?;
    let power = exponent.checked_sub(i32::try_from(fraction.len()).ok()?)?;
    let number = digits.checked_mul(scale)?;
    if power >= 0 {
        number.checked_mul(10_i128.checked_pow(power.try_into().ok()?)?)
    } else {
        let divisor = 10_i128.checked_pow(power.checked_neg()?.try_into().ok()?)?;
        if number % divisor != 0 {
            None
        } else {
            Some(number / divisor)
        }
    }
}
fn parse_duration(mut text: &str) -> Option<i128> {
    let sign = if text.starts_with('-') { -1 } else { 1 };
    if text.starts_with(['-', '+']) {
        text = &text[1..];
    }
    if text == "0" {
        return Some(0);
    }
    if text.is_empty() {
        return None;
    }
    let mut total = 0_i128;
    while !text.is_empty() {
        let end = text
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(text.len());
        if end == 0 {
            return None;
        }
        let number = &text[..end];
        let rest = &text[end..];
        let (unit, scale) = [
            ("ns", 1),
            ("us", 1000),
            ("µs", 1000),
            ("μs", 1000),
            ("ms", 1_000_000),
            ("s", 1_000_000_000),
            ("m", 60_000_000_000),
            ("h", 3_600_000_000_000),
        ]
        .into_iter()
        .find(|(unit, _)| rest.starts_with(unit))?;
        total = total.checked_add(decimal_nanos(number, scale)?)?;
        text = &rest[unit.len()..];
    }
    total.checked_mul(sign)
}

impl Properties {
    pub fn has(&self, name: &str) -> bool {
        self.values.contains_key(name)
    }
    pub fn is_null(&self, name: &str) -> bool {
        self.values.get(name).is_some_and(Value::is_null)
    }
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.values.keys().map(String::as_str)
    }
    fn value(&self, name: &str) -> Option<PropertyValue> {
        self.values.get(name).map(|value| PropertyValue {
            value: value.clone(),
            path: if self.path.is_empty() {
                name.to_owned()
            } else {
                format!("{}.{}", self.path, name)
            },
        })
    }
}

impl PropertyValue {
    pub fn int(&self) -> Result<isize, PropertyError> {
        isize::try_from(self.int64()?).map_err(|_| self.error("int without overflow"))
    }
    pub fn uint(&self) -> Result<usize, PropertyError> {
        usize::try_from(self.uint64()?).map_err(|_| self.error("uint without overflow"))
    }
    pub fn int8(&self) -> Result<i8, PropertyError> {
        i8::try_from(self.int64()?).map_err(|_| self.error("int8 without overflow"))
    }
    pub fn int16(&self) -> Result<i16, PropertyError> {
        i16::try_from(self.int64()?).map_err(|_| self.error("int16 without overflow"))
    }
    pub fn int32(&self) -> Result<i32, PropertyError> {
        i32::try_from(self.int64()?).map_err(|_| self.error("int32 without overflow"))
    }
    pub fn uint8(&self) -> Result<u8, PropertyError> {
        u8::try_from(self.uint64()?).map_err(|_| self.error("uint8 without overflow"))
    }
    pub fn uint16(&self) -> Result<u16, PropertyError> {
        u16::try_from(self.uint64()?).map_err(|_| self.error("uint16 without overflow"))
    }
    pub fn uint32(&self) -> Result<u32, PropertyError> {
        u32::try_from(self.uint64()?).map_err(|_| self.error("uint32 without overflow"))
    }
}
impl Properties {
    pub fn string(&self, name: &str) -> Result<Option<String>, PropertyError> {
        self.value(name).map(|v| v.string()).transpose()
    }
    pub fn bool(&self, name: &str) -> Result<Option<bool>, PropertyError> {
        self.value(name).map(|v| v.bool()).transpose()
    }
    pub fn float32(&self, name: &str) -> Result<Option<f32>, PropertyError> {
        self.value(name).map(|v| v.float32()).transpose()
    }
    pub fn float64(&self, name: &str) -> Result<Option<f64>, PropertyError> {
        self.value(name).map(|v| v.float64()).transpose()
    }
    pub fn duration(&self, name: &str) -> Result<Option<i64>, PropertyError> {
        self.value(name).map(|v| v.duration()).transpose()
    }
    pub fn object(&self, name: &str) -> Result<Option<Properties>, PropertyError> {
        self.value(name).map(|v| v.object()).transpose()
    }
    pub fn array(&self, name: &str) -> Result<Option<Vec<PropertyValue>>, PropertyError> {
        self.value(name).map(|v| v.array()).transpose()
    }
    pub fn int64(&self, name: &str) -> Result<Option<i64>, PropertyError> {
        self.value(name).map(|v| v.int64()).transpose()
    }
    pub fn uint64(&self, name: &str) -> Result<Option<u64>, PropertyError> {
        self.value(name).map(|v| v.uint64()).transpose()
    }
    pub fn int(&self, name: &str) -> Result<Option<isize>, PropertyError> {
        self.value(name).map(|v| v.int()).transpose()
    }
    pub fn uint(&self, name: &str) -> Result<Option<usize>, PropertyError> {
        self.value(name).map(|v| v.uint()).transpose()
    }
    pub fn int8(&self, name: &str) -> Result<Option<i8>, PropertyError> {
        self.value(name).map(|v| v.int8()).transpose()
    }
    pub fn int16(&self, name: &str) -> Result<Option<i16>, PropertyError> {
        self.value(name).map(|v| v.int16()).transpose()
    }
    pub fn int32(&self, name: &str) -> Result<Option<i32>, PropertyError> {
        self.value(name).map(|v| v.int32()).transpose()
    }
    pub fn uint8(&self, name: &str) -> Result<Option<u8>, PropertyError> {
        self.value(name).map(|v| v.uint8()).transpose()
    }
    pub fn uint16(&self, name: &str) -> Result<Option<u16>, PropertyError> {
        self.value(name).map(|v| v.uint16()).transpose()
    }
    pub fn uint32(&self, name: &str) -> Result<Option<u32>, PropertyError> {
        self.value(name).map(|v| v.uint32()).transpose()
    }
}

impl Properties {
    /// Copy arbitrary keys except fields owned by a concrete configuration codec.
    pub fn excluding(&self, known: &[&str]) -> Self {
        Self {
            values: self
                .values
                .iter()
                .filter(|(key, _)| !known.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            path: self.path.clone(),
        }
    }
}

impl PartialEq for Properties {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}
impl Eq for Properties {}

impl Properties {
    /// Default only when absent. Present null or invalid values remain errors.
    pub fn string_or(&self, name: &str, default: String) -> Result<String, PropertyError> {
        self.string(name).map(|value| value.unwrap_or(default))
    }
    /// Default only when absent. Present null or invalid values remain errors.
    pub fn bool_or(&self, name: &str, default: bool) -> Result<bool, PropertyError> {
        self.bool(name).map(|value| value.unwrap_or(default))
    }
    /// Default only when absent. Present null or invalid values remain errors.
    pub fn duration_or(&self, name: &str, default: i64) -> Result<i64, PropertyError> {
        self.duration(name).map(|value| value.unwrap_or(default))
    }
    /// Default only when absent. Present null or invalid values remain errors.
    pub fn int_or(&self, name: &str, default: isize) -> Result<isize, PropertyError> {
        self.int(name).map(|value| value.unwrap_or(default))
    }
}
