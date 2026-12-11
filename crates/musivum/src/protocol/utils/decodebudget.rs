// Ported in part from LiveKit's protocol, utils/decodebudget/budget.go, wire.go and protojson.go at
// v1.56.1-0.20261208141146-21c02abf2b6c, the version upstream's 042900449 (livekit/livekit#5335)
// builds with.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust, for the decoders musivum has: prost for the binary
// encoding, serde_json with pbjson for JSON.
// - The budget is upstream's (`Proto`), and so is what counts against it: each occurrence of a
//   field on the wire and each value of a packed run, of unknown fields too; nesting, with the
//   root message at depth one; groups are refused. In JSON each object key and array element
//   counts, and each token of a value that no field takes.
// - The decoded bytes are estimated for prost's structs, not for protobuf-go's: upstream's
//   model of Go's decoders and allocator (cost.go, layout.go, generated.go, dynamic.go,
//   fieldinfo.go, the costs of protojson's tokens and strings) is not ported. Here a message
//   is the struct prost makes of it (`Layouts`: each field's slot, a message field in place,
//   boxed where the message holds itself), a repeated field a vector that grows as Rust's does,
//   a map a hash table that grows as hashbrown's does, a string or bytes value its payload.
//   Unknown fields cost nothing (prost skips them), and neither does the root message, which
//   prost returns by value (protobuf-go allocates it). The margin of 5% stays.
// - Extensions are unknown fields: prost decodes none. Not here: `Unmarshal` (the caller
//   decodes with prost after `validate`, see `utils::unmarshal_proto_bounded`) and the
//   dynamicpb model. Nor `JSON` (json.go), a bound on the tokens of any JSON: nothing musivum
//   has uses it.
// - The JSON forms of the well-known types (protojson_wkt.go) are walked as values that no
//   field takes, and `Any` is not looked into. The JSON is read with serde_json's
//   deserializer, not with encoding/json's tokens; a value after the document is serde_json's
//   error.
// - The errors are `Error`: `MessageComplexity` is `ErrMessageComplexity`; what upstream
//   returns from protowire or encoding/json is `Malformed`, with the reader's text.

use std::collections::{HashMap, HashSet};

use prost_reflect::prost::encoding::{WireType, decode_key, decode_varint};
use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    // ErrMessageComplexity indicates that a message exceeds its structural budget.
    #[error("message exceeds structural complexity limit")]
    MessageComplexity,
    #[error("protobuf budget limits must be positive")]
    LimitsNotPositive,
    /// Input the walk cannot read, with the reader's error.
    #[error("{0}")]
    Malformed(String),
}

// Proto limits allocation-driving protobuf structure before decoding.
// Callers must separately limit the serialized byte size. MaxFields and
// MaxDepth must be positive; the zero value does not disable validation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Proto {
    // MaxFields counts every wire-field occurrence and each packed scalar value,
    // including occurrences of singular and unknown fields.
    pub max_fields: i64,
    // MaxDepth counts nested messages, including the root message at depth one.
    pub max_depth: i64,
    // MaxDecodedBytes bounds the estimated bytes the decoder allocates. Zero
    // leaves it unchecked.
    pub max_decoded_bytes: i64,
}

impl Proto {
    // Validate checks data against the message descriptor without constructing the
    // decoded message.
    pub fn validate(&self, data: &[u8], desc: &MessageDescriptor) -> Result<(), Error> {
        self.estimate(data, desc).map(|_| ())
    }

    // Estimate validates data like Validate and returns the estimated bytes the
    // binary decoder allocates for it, but for the root message, which prost returns by value.
    pub fn estimate(&self, data: &[u8], desc: &MessageDescriptor) -> Result<i64, Error> {
        let mut w = WireWalk {
            tally: self.new_tally()?,
            layouts: Layouts::default(),
        };
        w.message(data, desc, 1, &mut MessageState::default())?;
        Ok(w.tally.total())
    }

    fn new_tally(&self) -> Result<Tally, Error> {
        if self.max_fields <= 0 || self.max_depth <= 0 || self.max_decoded_bytes < 0 {
            return Err(Error::LimitsNotPositive);
        }
        Ok(Tally {
            budget: *self,
            fields: 0,
            bytes: 0,
        })
    }

    // ValidateProtoJSON checks protojson input against the budget in protobuf terms: an
    // object key or array element is a field, and nesting is message depth.
    pub fn validate_proto_json(&self, data: &[u8], desc: &MessageDescriptor) -> Result<(), Error> {
        self.estimate_proto_json(data, desc).map(|_| ())
    }

    // EstimateProtoJSON validates protojson input like ValidateProtoJSON and returns the
    // estimated bytes the decoder allocates decoding it. Mistyped input is left for the
    // decoder to reject.
    pub fn estimate_proto_json(&self, data: &[u8], desc: &MessageDescriptor) -> Result<i64, Error> {
        let mut w = JsonWalk {
            tally: self.new_tally()?,
            layouts: Layouts::default(),
            err: None,
        };
        let mut de = serde_json::Deserializer::from_slice(data);
        let res = ValueSeed {
            w: &mut w,
            what: What::Message(desc.clone()),
            depth: 0,
        }
        .deserialize(&mut de)
        .and_then(|()| de.end());
        if let Some(err) = w.err {
            return Err(err);
        }
        res.map_err(|err| Error::Malformed(err.to_string()))?;
        Ok(w.tally.total())
    }
}

// tally is the running field count and allocation estimate shared by the wire
// and protojson walks.
struct Tally {
    budget: Proto,
    fields: i64,
    bytes: i64,
}

// marginPercent covers allocations the model does not itemize.
const MARGIN_PERCENT: i64 = 5;

impl Tally {
    fn count(&mut self) -> Result<(), Error> {
        self.fields += 1;
        if self.fields > self.budget.max_fields {
            return Err(Error::MessageComplexity);
        }
        Ok(())
    }

    fn total(&self) -> i64 {
        self.bytes + self.bytes * MARGIN_PERCENT / 100
    }

    fn alloc(&mut self, n: usize) -> Result<(), Error> {
        self.bytes = self.bytes.saturating_add(n as i64);
        if self.budget.max_decoded_bytes > 0 && self.total() > self.budget.max_decoded_bytes {
            return Err(Error::MessageComplexity);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// The model of prost's structs (new: upstream's layout.go is Go's).

#[derive(Default)]
struct Layouts {
    sizes: HashMap<String, usize>,
    // the messages whose size is being worked out: a field of one of them is boxed
    building: Vec<String>,
    // the message fields prost boxes, by full name
    boxed: HashSet<String>,
}

impl Layouts {
    // The size of the struct prost makes of the message.
    fn struct_size(&mut self, desc: &MessageDescriptor) -> usize {
        if let Some(size) = self.sizes.get(desc.full_name()) {
            return *size;
        }
        self.building.push(desc.full_name().to_string());
        let mut size = 0;
        let mut oneofs: HashMap<String, usize> = HashMap::new();
        for field in desc.fields() {
            match field.containing_oneof() {
                Some(oneof) if !oneof.is_synthetic() => {
                    let slot = self.value_size(&field);
                    let max = oneofs.entry(oneof.full_name().to_string()).or_default();
                    *max = (*max).max(slot);
                }
                _ => size += self.slot_size(&field),
            }
        }
        // a oneof is an `Option` of an enum of its members
        size += oneofs.values().map(|max| max + 8).sum::<usize>();
        self.building.pop();
        let size = size.next_multiple_of(8);
        self.sizes.insert(desc.full_name().to_string(), size);
        size
    }

    // The field's slot in its message's struct.
    fn slot_size(&mut self, field: &FieldDescriptor) -> usize {
        if field.is_map() {
            return 48; // a HashMap
        }
        if field.is_list() {
            return 24; // a Vec
        }
        if let Kind::Message(_) = field.kind() {
            // an `Option` of the message in place, or of a box
            let size = self.value_size(field);
            if self.boxed.contains(field.full_name()) {
                return size;
            }
            return size + 8;
        }
        let size = self.value_size(field);
        if field.supports_presence() && size < 24 {
            return size * 2; // an `Option` of the value
        }
        size
    }

    // One value of the field in place: in a struct, a vector or a map.
    fn value_size(&mut self, field: &FieldDescriptor) -> usize {
        match field.kind() {
            Kind::Double
            | Kind::Int64
            | Kind::Uint64
            | Kind::Sint64
            | Kind::Fixed64
            | Kind::Sfixed64 => 8,
            Kind::Float
            | Kind::Int32
            | Kind::Uint32
            | Kind::Sint32
            | Kind::Fixed32
            | Kind::Sfixed32
            | Kind::Enum(_) => 4,
            Kind::Bool => 1,
            Kind::String | Kind::Bytes => 24,
            Kind::Message(m) => {
                if self.building.iter().any(|name| name == m.full_name()) {
                    // the message holds itself: prost boxes the field
                    self.boxed.insert(field.full_name().to_string());
                    return 8;
                }
                self.struct_size(&m)
            }
        }
    }
}

// What a field of a message has decoded so far, where that decides what comes next costs.
#[derive(Default)]
struct FieldState {
    // a repeated field's vector
    len: usize,
    cap: usize,
    // a map field's entries
    entries: usize,
    // the message a singular message field decodes into, which later occurrences merge into
    child: Option<Box<MessageState>>,
}

#[derive(Default)]
struct MessageState {
    fields: HashMap<u32, FieldState>,
}

// The growth of a vector of elements of elem bytes by add elements, pushed one at a time as
// Rust's `Vec` grows: to twice its capacity, at least 8 elements of a byte, 4 of up to 1 KiB.
fn vec_growth(fs: &mut FieldState, add: usize, elem: usize) -> usize {
    let len = fs.len + add;
    let mut cap = fs.cap;
    while cap < len {
        let min = if elem == 1 {
            8
        } else if elem <= 1024 {
            4
        } else {
            1
        };
        cap = (cap * 2).max(min);
    }
    let cost = (cap - fs.cap) * elem;
    fs.len = len;
    fs.cap = cap;
    cost
}

// The memory of a hashbrown table of entries of slot bytes: its buckets (a power of two that
// keeps it at most 7/8 full, at least 4) and a control byte for each.
fn map_table_size(entries: usize, slot: usize) -> usize {
    if entries == 0 {
        return 0;
    }
    let buckets = if entries < 4 {
        4
    } else if entries < 8 {
        8
    } else {
        (entries * 8 / 7).next_power_of_two()
    };
    buckets * (slot + 1) + 16
}

// The cost of inserting one more entry into a map field.
fn map_insert(layouts: &mut Layouts, field: &FieldDescriptor, fs: &mut FieldState) -> usize {
    let Kind::Message(entry) = field.kind() else {
        return 0;
    };
    let slot = layouts.value_size(&entry.map_entry_key_field())
        + layouts.value_size(&entry.map_entry_value_field());
    let before = map_table_size(fs.entries, slot);
    fs.entries += 1;
    map_table_size(fs.entries, slot) - before
}

fn is_packable(field: &FieldDescriptor) -> bool {
    field.is_list() && !matches!(field.kind(), Kind::String | Kind::Bytes | Kind::Message(_))
}

// ---------------------------------------------------------------------------------------------

// wireWalk walks the protobuf binary encoding, pricing each occurrence with
// the model of the decoder that will write its message.
struct WireWalk {
    tally: Tally,
    layouts: Layouts,
}

fn malformed(err: impl std::fmt::Display) -> Error {
    Error::Malformed(err.to_string())
}

// The bytes of a field's value of the wire type, taken off data.
fn consume_field_value<'a>(data: &mut &'a [u8], wire_type: WireType) -> Result<&'a [u8], Error> {
    let size = match wire_type {
        WireType::Varint => {
            let before = *data;
            decode_varint(data).map_err(malformed)?;
            return Ok(&before[..before.len() - data.len()]);
        }
        WireType::SixtyFourBit => 8,
        WireType::ThirtyTwoBit => 4,
        WireType::LengthDelimited => {
            let len = decode_varint(data).map_err(malformed)?;
            usize::try_from(len).map_err(malformed)?
        }
        WireType::StartGroup | WireType::EndGroup => return Err(Error::MessageComplexity),
    };
    if data.len() < size {
        return Err(malformed("buffer underflow"));
    }
    let (value, rest) = data.split_at(size);
    *data = rest;
    Ok(value)
}

impl WireWalk {
    // message walks the fields of one message into state, which persists across
    // occurrences that the decoder merges into the same message.
    fn message(
        &mut self,
        mut data: &[u8],
        desc: &MessageDescriptor,
        depth: i64,
        state: &mut MessageState,
    ) -> Result<(), Error> {
        if depth > self.tally.budget.max_depth {
            return Err(Error::MessageComplexity);
        }
        // which of its fields prost boxes
        self.layouts.struct_size(desc);
        while !data.is_empty() {
            self.tally.count()?;
            let (number, wire_type) = decode_key(&mut data).map_err(malformed)?;
            if matches!(wire_type, WireType::StartGroup | WireType::EndGroup) {
                return Err(Error::MessageComplexity);
            }
            let value = consume_field_value(&mut data, wire_type)?;
            let field = desc.get_field(number);

            // prost skips a field it does not know; one with an unexpected wire type is
            // its error
            let Some(field) = field else {
                continue;
            };
            let packed = wire_type == WireType::LengthDelimited && is_packable(&field);
            if wire_type != field.kind().wire_type() && !packed {
                continue;
            }
            let fs = state.fields.entry(number).or_default();
            match field.kind() {
                Kind::Message(child) => {
                    let cost = if field.is_map() {
                        map_insert(&mut self.layouts, &field, fs)
                    } else if field.is_list() {
                        let elem = self.layouts.struct_size(&child);
                        vec_growth(fs, 1, elem)
                    } else if fs.child.is_none() && self.layouts.boxed.contains(field.full_name()) {
                        self.layouts.struct_size(&child)
                    } else {
                        0
                    };
                    self.tally.alloc(cost)?;
                    if field.is_map() || field.is_list() {
                        self.message(value, &child, depth + 1, &mut MessageState::default())?;
                    } else {
                        let mut child_state = fs.child.take().unwrap_or_default();
                        let res = self.message(value, &child, depth + 1, &mut child_state);
                        state.fields.entry(number).or_default().child = Some(child_state);
                        res?;
                    }
                }
                _ if packed => self.packed(value, &field, fs)?,
                kind => {
                    let mut cost = 0;
                    if matches!(kind, Kind::String | Kind::Bytes) {
                        cost += value.len();
                    }
                    if field.is_list() {
                        let elem = self.layouts.value_size(&field);
                        cost += vec_growth(fs, 1, elem);
                    }
                    self.tally.alloc(cost)?;
                }
            }
        }
        Ok(())
    }

    // packed walks a packed scalar run; decoders accept one even when the schema
    // prefers unpacked.
    fn packed(
        &mut self,
        mut value: &[u8],
        field: &FieldDescriptor,
        fs: &mut FieldState,
    ) -> Result<(), Error> {
        let wire_type = field.kind().wire_type();
        let mut count = 0;
        while !value.is_empty() {
            consume_field_value(&mut value, wire_type)?;
            self.tally.count()?;
            count += 1;
        }
        let elem = self.layouts.value_size(field);
        let cost = vec_growth(fs, count, elem);
        self.tally.alloc(cost)
    }
}

// ---------------------------------------------------------------------------------------------

// jsonWalk walks protojson input, here with serde_json's deserializer: each value is visited
// with what the walk expects of it.
struct JsonWalk {
    tally: Tally,
    layouts: Layouts,
    // the walk's own error, which serde_json carries out as a custom error of its own
    err: Option<Error>,
}

impl JsonWalk {
    fn check<E: de::Error>(&mut self, res: Result<(), Error>) -> Result<(), E> {
        res.map_err(|err| {
            let text = err.to_string();
            self.err = Some(err);
            E::custom(text)
        })
    }

    fn count<E: de::Error>(&mut self) -> Result<(), E> {
        let res = self.tally.count();
        self.check(res)
    }

    fn alloc<E: de::Error>(&mut self, n: usize) -> Result<(), E> {
        let res = self.tally.alloc(n);
        self.check(res)
    }

    fn depth<E: de::Error>(&mut self, depth: i64) -> Result<(), E> {
        if depth > self.tally.budget.max_depth {
            return self.check(Err(Error::MessageComplexity));
        }
        Ok(())
    }
}

// What the walk expects of a value.
#[derive(Clone)]
enum What {
    // a message: an object of its fields
    Message(MessageDescriptor),
    // a repeated field: an array of its values
    List(FieldDescriptor),
    // a map field: an object of its entries
    Map(FieldDescriptor),
    // one value of a field that is not a message
    Scalar(FieldDescriptor),
    // a value no field takes, inside level containers of such values (0: the value itself,
    // whose first token is counted when it is a scalar only)
    Skip(i64),
}

// The message of the well-known types, whose JSON forms are not objects of their fields.
fn has_custom_json(md: &MessageDescriptor) -> bool {
    md.full_name().starts_with("google.protobuf.")
}

struct ValueSeed<'w> {
    w: &'w mut JsonWalk,
    what: What,
    // the depth of the object the value is in
    depth: i64,
}

impl<'de> DeserializeSeed<'de> for ValueSeed<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl ValueSeed<'_> {
    // A scalar where the walk expects it, or a value no field takes.
    fn scalar<E: de::Error>(self, len: usize) -> Result<(), E> {
        match &self.what {
            What::Scalar(field) => {
                if matches!(field.kind(), Kind::String | Kind::Bytes) {
                    return self.w.alloc(len);
                }
                Ok(())
            }
            // skip: every token is a field
            _ => self.w.count(),
        }
    }

    // The level of a container no field takes, as skip counts it (the open token of one
    // inside another is counted), and the depth its levels count from: a message that is no
    // object is skipped one level down.
    fn skip_level<E: de::Error>(&mut self) -> Result<(i64, i64), E> {
        let (level, depth) = match self.what {
            What::Skip(level) => (level, self.depth),
            What::Message(_) => (0, self.depth + 1),
            _ => (0, self.depth),
        };
        if level > 0 {
            self.w.count()?;
        }
        self.w.depth(depth + level + 1)?;
        Ok((level + 1, depth))
    }

    // The seed of the value of field in an object at depth.
    fn field_seed<'a>(w: &'a mut JsonWalk, field: FieldDescriptor, depth: i64) -> ValueSeed<'a> {
        let what = if field.is_map() {
            What::Map(field)
        } else if field.is_list() {
            What::List(field)
        } else if let Kind::Message(md) = field.kind() {
            What::Message(md)
        } else {
            What::Scalar(field)
        };
        ValueSeed { w, what, depth }
    }
}

impl<'de> Visitor<'de> for ValueSeed<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        // null leaves a field unset
        match self.what {
            What::Skip(_) => self.w.count(),
            _ => Ok(()),
        }
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        self.scalar(0)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        self.scalar(0)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        self.scalar(0)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        self.scalar(0)
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.scalar(v.len())
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        let What::List(field) = self.what.clone() else {
            // skip
            let (level, depth) = self.skip_level()?;
            while seq
                .next_element_seed(ValueSeed {
                    w: self.w,
                    what: What::Skip(level),
                    depth,
                })?
                .is_some()
            {}
            return self.w.count();
        };
        let mut fs = FieldState::default();
        let what = match field.kind() {
            Kind::Message(md) => What::Message(md),
            _ => What::Scalar(field.clone()),
        };
        loop {
            // each element is a field
            let Some(()) = seq.next_element_seed(PeekSeed {
                seed: ValueSeed {
                    w: self.w,
                    what: what.clone(),
                    depth: self.depth,
                },
                field: &field,
                fs: &mut fs,
            })?
            else {
                return Ok(());
            };
        }
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        match self.what.clone() {
            What::Message(md) if !has_custom_json(&md) => {
                // object walks the members of a message whose '{' has been consumed
                let depth = self.depth + 1;
                self.w.depth(depth)?;
                // which of its fields prost boxes
                self.w.layouts.struct_size(&md);
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    self.w.count()?;
                    let field = md
                        .get_field_by_json_name(&key)
                        .or_else(|| md.get_field_by_name(&key));
                    let Some(field) = field else {
                        // Unknown fields are left to the decoder.
                        map.next_value_seed(ValueSeed {
                            w: self.w,
                            what: What::Skip(0),
                            depth,
                        })?;
                        continue;
                    };
                    if !field.is_list()
                        && !field.is_map()
                        && let Kind::Message(child) = field.kind()
                        && self.w.layouts.boxed.contains(field.full_name())
                    {
                        let size = self.w.layouts.struct_size(&child);
                        self.w.alloc(size)?;
                    }
                    map.next_value_seed(ValueSeed::field_seed(self.w, field, depth))?;
                }
                Ok(())
            }
            What::Map(field) => {
                self.w.depth(self.depth + 1)?;
                let Kind::Message(entry) = field.kind() else {
                    return Ok(());
                };
                let value_field = entry.map_entry_value_field();
                let mut fs = FieldState::default();
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    self.w.count()?;
                    let mut cost = map_insert(&mut self.w.layouts, &field, &mut fs);
                    if matches!(entry.map_entry_key_field().kind(), Kind::String) {
                        cost += key.len();
                    }
                    self.w.alloc(cost)?;
                    map.next_value_seed(ValueSeed::field_seed(
                        self.w,
                        value_field.clone(),
                        self.depth + 1,
                    ))?;
                }
                Ok(())
            }
            _ => {
                // skip
                let (level, depth) = self.skip_level()?;
                while map.next_key::<de::IgnoredAny>()?.is_some() {
                    self.w.count()?;
                    map.next_value_seed(ValueSeed {
                        w: self.w,
                        what: What::Skip(level),
                        depth,
                    })?;
                }
                self.w.count()
            }
        }
    }
}

// An element of a repeated field: counted, and its slot in the vector charged, when there
// is one.
struct PeekSeed<'a, 'w> {
    seed: ValueSeed<'w>,
    field: &'a FieldDescriptor,
    fs: &'a mut FieldState,
}

impl<'de> DeserializeSeed<'de> for PeekSeed<'_, '_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        let w = self.seed.w;
        w.count::<D::Error>()?;
        let elem = match self.field.kind() {
            Kind::Message(md) => w.layouts.struct_size(&md),
            _ => w.layouts.value_size(self.field),
        };
        let cost = vec_growth(self.fs, 1, elem);
        w.alloc::<D::Error>(cost)?;
        ValueSeed {
            w,
            what: self.seed.what,
            depth: self.seed.depth,
        }
        .deserialize(deserializer)
    }
}

#[cfg(test)]
#[path = "decodebudget_test.rs"]
mod decodebudget_test;
