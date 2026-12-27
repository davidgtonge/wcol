//! Avro container files, as Iceberg writes manifests: records whose fields carry Iceberg field
//! ids, in blocks stored plain or deflated. A reader names the ids it wants; every other field is
//! passed over.

use serde_json::Value as Json;

use crate::inflate::inflate;
use crate::room::{json_bytes, Room};
use crate::Error::{self, Malformed, Unsupported};

const CUT_SHORT: Error = Malformed("an Avro file is cut short");

/// The writer's schema, resolved to the wanted fields.
enum Schema {
    Null,
    Boolean,
    /// An int, long or enum: all one zigzag varint.
    Long,
    /// A string or bytes: a length, then the bytes.
    Bytes,
    /// A float, double or fixed.
    Fixed(usize),
    /// Each field, and its id if it is wanted.
    Record(Vec<(Option<i32>, Schema)>),
    Array(Box<Schema>),
    Map(Box<Schema>),
    Union(Vec<Schema>),
}

/// A value, borrowed from its block.
#[derive(Debug, PartialEq)]
pub(crate) enum Value<'a> {
    Null,
    Boolean(bool),
    Long(i64),
    Bytes(&'a [u8]),
    Record(Record<'a>),
    Array(Vec<Value<'a>>),
}

/// A record's wanted fields by id.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Record<'a>(Vec<(i32, Value<'a>)>);

impl<'a> Record<'a> {
    /// The field `id`; none if it is null or the writer's schema lacks it.
    pub(crate) fn get(&self, id: i32) -> Option<&Value<'a>> {
        let (_, value) = self.0.iter().find(|(field, _)| *field == id)?;
        Some(value).filter(|value| **value != Value::Null)
    }

    /// Whether the record has the field `id`, and it is null.
    pub(crate) fn is_null(&self, id: i32) -> bool {
        self.0.contains(&(id, Value::Null))
    }

    pub(crate) fn long(&self, id: i32) -> Result<Option<i64>, Error> {
        match self.get(id) {
            None => Ok(None),
            Some(Value::Long(value)) => Ok(Some(*value)),
            Some(_) => Err(Malformed("a manifest field that is not a number")),
        }
    }

    pub(crate) fn boolean(&self, id: i32) -> Result<Option<bool>, Error> {
        match self.get(id) {
            None => Ok(None),
            Some(Value::Boolean(value)) => Ok(Some(*value)),
            Some(_) => Err(Malformed("a manifest field that is not a boolean")),
        }
    }

    /// A string's, or bytes.
    pub(crate) fn bytes(&self, id: i32) -> Result<Option<&'a [u8]>, Error> {
        match self.get(id) {
            None => Ok(None),
            Some(Value::Bytes(bytes)) => Ok(Some(bytes)),
            Some(_) => Err(Malformed("a manifest field that is not a string")),
        }
    }

    pub(crate) fn string(&self, id: i32) -> Result<Option<&'a str>, Error> {
        let text = self.bytes(id)?.map(std::str::from_utf8).transpose();
        text.map_err(|_| Malformed("a manifest string that is not UTF-8"))
    }
}

/// Give `each` every record of `file`, with the fields named by `wanted`. It returns the bytes
/// it keeps of the record, which are taken from `room`.
pub(crate) fn for_each_record(
    file: &[u8],
    wanted: &[i32],
    room: &mut Room,
    mut each: impl FnMut(&Record<'_>) -> Result<u64, Error>,
) -> Result<(), Error> {
    let mut input = Input {
        left: file,
        room: *room,
    };
    if input.take(4)? != b"Obj\x01" {
        return Err(Malformed("not an Avro file"));
    }
    let (mut schema, mut codec) = (None, &b"null"[..]);
    input.blocks(|input| {
        let (key, value) = (input.bytes()?, input.bytes()?);
        match key {
            b"avro.schema" => schema = Some(value),
            b"avro.codec" => codec = value,
            _ => {}
        }
        Ok(())
    })?;
    let schema = schema.ok_or(Malformed("an Avro file without a schema"))?;
    // Resolved, it takes less than as JSON.
    let schema_bytes = json_bytes(schema);
    room.less(schema_bytes)?;
    let schema =
        serde_json::from_slice(schema).map_err(|_| Malformed("an Avro schema that is not JSON"))?;
    let Schema::Record(fields) = resolve(&schema, wanted)? else {
        return Err(Malformed("an Avro file of values that are not records"));
    };
    drop(schema);
    let deflated = match codec {
        b"null" => false,
        b"deflate" => true,
        _ => {
            let codec = String::from_utf8_lossy(codec);
            return Err(Unsupported(format!("a manifest compressed with {codec}")));
        }
    };
    let sync = input.take(16)?;
    let mut inflated = Vec::new();
    while !input.left.is_empty() {
        let records = input.long()?;
        let block = input.bytes()?;
        if input.take(16)? != sync {
            return Err(Malformed("an Avro block without its sync marker"));
        }
        let (left, beside) = match deflated {
            true => inflate(block, &mut inflated, *room)?,
            false => (block, *room),
        };
        let mut beside = beside.less(schema_bytes)?;
        let mut block = Input { left, room: beside };
        for _ in 0..records {
            // Each takes a byte at least, so a false count ends here.
            if block.left.is_empty() {
                return Err(CUT_SHORT);
            }
            // The values of the record before are let go of.
            block.room = beside;
            let kept = each(&block.record(&fields)?)?;
            beside = beside.less(kept)?;
            *room = room.less(kept)?;
        }
        if records < 0 || !block.left.is_empty() {
            return Err(Malformed("an Avro block of another number of records"));
        }
    }
    Ok(())
}

/// `json`, an Avro schema, with the ids of its fields in `wanted`.
fn resolve(json: &Json, wanted: &[i32]) -> Result<Schema, Error> {
    let inner = |key: &str| Ok(Box::new(resolve(&json[key], wanted)?));
    if let Some(branches) = json.as_array() {
        let branches = branches.iter().map(|branch| resolve(branch, wanted));
        return Ok(Schema::Union(branches.collect::<Result<_, _>>()?));
    }
    let name = match json.as_str() {
        Some(name) => name,
        None => match &json["type"] {
            Json::String(name) => name,
            nested @ (Json::Object(_) | Json::Array(_)) => return resolve(nested, wanted),
            _ => return Err(Malformed("an Avro schema without a type")),
        },
    };
    Ok(match name {
        "null" => Schema::Null,
        "boolean" => Schema::Boolean,
        "int" | "long" | "enum" => Schema::Long,
        "string" | "bytes" => Schema::Bytes,
        "float" => Schema::Fixed(4),
        "double" => Schema::Fixed(8),
        "fixed" => {
            let size = json["size"].as_u64().and_then(|size| size.try_into().ok());
            Schema::Fixed(size.ok_or(Malformed("an Avro fixed without a size"))?)
        }
        "array" => Schema::Array(inner("items")?),
        "map" => Schema::Map(inner("values")?),
        "record" => {
            let fields = json["fields"]
                .as_array()
                .ok_or(Malformed("an Avro record without fields"))?;
            let field = |field: &Json| {
                let id = field["field-id"].as_i64();
                let id = id.and_then(|id| wanted.iter().find(|&&one| i64::from(one) == id));
                Ok((id.copied(), resolve(&field["type"], wanted)?))
            };
            Schema::Record(fields.iter().map(field).collect::<Result<_, _>>()?)
        }
        // A name given to a type earlier in the schema: Iceberg's writers define each in place.
        _ => return Err(Unsupported(format!("Avro type {name}"))),
    })
}

struct Input<'a> {
    /// The bytes not yet read.
    left: &'a [u8],
    /// For the values read of them.
    room: Room,
}

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let (taken, rest) = self.left.split_at_checked(len).ok_or(CUT_SHORT)?;
        self.left = rest;
        Ok(taken)
    }

    fn long(&mut self) -> Result<i64, Error> {
        let mut zigzag = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.take(1)?[0];
            zigzag |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64));
            }
        }
        Err(Malformed("an Avro number over 64 bits"))
    }

    fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let len = usize::try_from(self.long()?).map_err(|_| Malformed("a negative length"))?;
        self.take(len)
    }

    /// Read the items of an array or map: blocks of a count and as many items, until a count of
    /// zero. A negative count is followed by the block's length in bytes.
    fn blocks(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<(), Error>,
    ) -> Result<(), Error> {
        loop {
            let count = self.long()?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                self.long()?;
            }
            for _ in 0..count.unsigned_abs() {
                // The list's closing zero is still to come, so a false count ends here even if
                // its items take no bytes.
                if self.left.is_empty() {
                    return Err(CUT_SHORT);
                }
                let before = self.left.len();
                item(self)?;
                if self.left.len() == before {
                    return Err(Malformed("an Avro list of items without bytes"));
                }
            }
        }
    }

    fn record(&mut self, fields: &[(Option<i32>, Schema)]) -> Result<Record<'a>, Error> {
        let wanted = fields.iter().filter(|(id, _)| id.is_some()).count();
        self.room = (self.room).less((wanted * size_of::<(i32, Value<'_>)>()) as u64)?;
        let mut values = Vec::with_capacity(wanted);
        for (id, schema) in fields {
            match id {
                Some(id) => values.push((*id, self.value(schema)?)),
                None => self.skip(schema)?,
            }
        }
        Ok(Record(values))
    }

    fn branch<'s>(&mut self, branches: &'s [Schema]) -> Result<&'s Schema, Error> {
        let branch = usize::try_from(self.long()?).ok();
        branch
            .and_then(|branch| branches.get(branch))
            .ok_or(Malformed("an Avro union without that branch"))
    }

    fn value(&mut self, schema: &Schema) -> Result<Value<'a>, Error> {
        Ok(match schema {
            Schema::Null => Value::Null,
            Schema::Boolean => Value::Boolean(self.take(1)?[0] != 0),
            Schema::Long => Value::Long(self.long()?),
            Schema::Bytes => Value::Bytes(self.bytes()?),
            Schema::Fixed(len) => Value::Bytes(self.take(*len)?),
            Schema::Record(fields) => Value::Record(self.record(fields)?),
            Schema::Array(items) => {
                let mut values = Vec::new();
                self.blocks(|input| {
                    // Twice its size, as the list grows by doubling.
                    input.room = input.room.less(2 * size_of::<Value<'_>>() as u64)?;
                    values.push(input.value(items)?);
                    Ok(())
                })?;
                Value::Array(values)
            }
            Schema::Map(_) => return Err(Malformed("a map where a manifest has none")),
            Schema::Union(branches) => {
                let branch = self.branch(branches)?;
                self.value(branch)?
            }
        })
    }

    fn skip(&mut self, schema: &Schema) -> Result<(), Error> {
        match schema {
            Schema::Null => Ok(()),
            Schema::Boolean => self.take(1).map(drop),
            Schema::Long => self.long().map(drop),
            Schema::Bytes => self.bytes().map(drop),
            Schema::Fixed(len) => self.take(*len).map(drop),
            Schema::Record(fields) => fields.iter().try_for_each(|(_, field)| self.skip(field)),
            Schema::Array(items) => self.blocks(|input| input.skip(items)),
            Schema::Map(values) => self.blocks(|input| {
                input.bytes()?;
                input.skip(values)
            }),
            Schema::Union(branches) => {
                let branch = self.branch(branches)?;
                self.skip(branch)
            }
        }
    }
}
