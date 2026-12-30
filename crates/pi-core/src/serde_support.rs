pub mod ordered_sections {
    use serde::{Deserialize, Deserializer, Serializer, ser::SerializeMap};

    pub fn serialize<S: Serializer>(
        values: &[(String, Option<String>)],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(values.len()))?;
        for (key, value) in values {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<(String, Option<String>)>, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Vec<(String, Option<String>)>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("ordered system sections")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some((key, value)) = map.next_entry::<String, Option<String>>()? {
                    if let Some((_, previous)) = values.iter_mut().find(|(name, _)| *name == key) {
                        *previous = value;
                    } else {
                        values.push((key, value));
                    }
                }
                Ok(values)
            }
        }

        #[derive(Deserialize)]
        struct Ordered(#[serde(deserialize_with = "read")] Vec<(String, Option<String>)>);

        fn read<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Vec<(String, Option<String>)>, D::Error> {
            deserializer.deserialize_map(Visitor)
        }

        Ok(Option::<Ordered>::deserialize(deserializer)?
            .map(|ordered| ordered.0)
            .unwrap_or_default())
    }
}

pub mod iso_timestamp_ms {
    use std::fmt;

    use jiff::Timestamp;
    use jiff::civil::{Date, Time};
    use jiff::tz::Offset;
    use serde::de::Visitor;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S>(timestamp_ms: &i64, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let timestamp =
            Timestamp::from_millisecond(*timestamp_ms).map_err(serde::ser::Error::custom)?;
        serializer.serialize_str(&timestamp.to_string())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<i64, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct TimestampVisitor;

        impl Visitor<'_> for TimestampVisitor {
            type Value = i64;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an integer millisecond timestamp or RFC3339 string")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(value)
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                i64::try_from(value).map_err(E::custom)
            }

            fn visit_borrowed_str<E>(self, value: &'_ str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                parse_rfc3339_ms(value).map_err(E::custom)
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                parse_rfc3339_ms(value).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(TimestampVisitor)
    }

    fn parse_rfc3339_ms(value: &str) -> Result<i64, String> {
        if let Some(timestamp) = parse_canonical_utc_ms(value) {
            return Ok(timestamp);
        }
        let timestamp: Timestamp = value
            .parse()
            .map_err(|error: jiff::Error| error.to_string())?;
        Ok(timestamp.as_millisecond())
    }

    fn parse_canonical_utc_ms(value: &str) -> Option<i64> {
        let bytes = value.as_bytes();
        let fractional = match bytes.len() {
            20 if bytes[19] == b'Z' => 0,
            24 if bytes[19] == b'.' && bytes[23] == b'Z' => decimal(bytes, 20, 3)?,
            _ => return None,
        };
        if bytes[4] != b'-'
            || bytes[7] != b'-'
            || bytes[10] != b'T'
            || bytes[13] != b':'
            || bytes[16] != b':'
        {
            return None;
        }
        let year = i16::try_from(decimal(bytes, 0, 4)?).ok()?;
        let month = i8::try_from(decimal(bytes, 5, 2)?).ok()?;
        let day = i8::try_from(decimal(bytes, 8, 2)?).ok()?;
        let hour = i8::try_from(decimal(bytes, 11, 2)?).ok()?;
        let minute = i8::try_from(decimal(bytes, 14, 2)?).ok()?;
        let second = i8::try_from(decimal(bytes, 17, 2)?).ok()?;
        let nanosecond = i32::try_from(fractional).ok()?.checked_mul(1_000_000)?;
        let date = Date::new(year, month, day).ok()?;
        let time = Time::new(hour, minute, second, nanosecond).ok()?;
        let timestamp = Offset::UTC.to_timestamp(date.to_datetime(time)).ok()?;
        Some(timestamp.as_millisecond())
    }

    fn decimal(bytes: &[u8], start: usize, len: usize) -> Option<u32> {
        bytes
            .get(start..start.checked_add(len)?)?
            .iter()
            .try_fold(0_u32, |value, byte| {
                byte.is_ascii_digit().then(|| {
                    value
                        .saturating_mul(10)
                        .saturating_add(u32::from(*byte - b'0'))
                })
            })
    }
}
