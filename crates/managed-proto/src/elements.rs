//! Element helpers matching the C++ reference member (`ManagedTransportUtil`).
//!
//! Getters are lenient: a missing element or an element of the wrong type yields the default,
//! because receivers must ignore unknown elements and optional elements may be absent.

use robotraconteur::message::{MessageElement, MessageElementData, MessageEntry};
use robotraconteur::value::{pack_list, pack_map_string, pack_string, unpack_list, unpack_map_string, unpack_string};
use robotraconteur::RRError;
use std::collections::HashMap;

pub fn string_el(name: &str, v: &str) -> MessageElement {
    MessageElement::new(name, MessageElementData::String(v.to_string()))
}

pub fn u32_el(name: &str, v: u32) -> MessageElement {
    MessageElement::new(name, MessageElementData::UInt32(vec![v]))
}

pub fn u32_array_el(name: &str, v: &[u32]) -> MessageElement {
    MessageElement::new(name, MessageElementData::UInt32(v.to_vec()))
}

pub fn u64_el(name: &str, v: u64) -> MessageElement {
    MessageElement::new(name, MessageElementData::UInt64(vec![v]))
}

pub fn u64_array_el(name: &str, v: &[u64]) -> MessageElement {
    MessageElement::new(name, MessageElementData::UInt64(v.to_vec()))
}

pub fn string_list_el(name: &str, v: &[String]) -> MessageElement {
    MessageElement::new(
        name,
        pack_list(Some(v), |s| Ok(pack_string(s))).expect("string list packing cannot fail"),
    )
}

pub fn string_map_el(name: &str, v: &HashMap<String, String>) -> MessageElement {
    MessageElement::new(
        name,
        pack_map_string(Some(v), |s| Ok(pack_string(s))).expect("string map packing cannot fail"),
    )
}

pub fn has_element(e: &MessageEntry, name: &str) -> bool {
    e.try_find_element(name).is_some()
}

pub fn get_string(e: &MessageEntry, name: &str) -> String {
    match e.try_find_element(name).map(|x| &x.data) {
        Some(MessageElementData::String(s)) => s.clone(),
        _ => String::new(),
    }
}

pub fn get_opt_string(e: &MessageEntry, name: &str) -> Option<String> {
    let s = get_string(e, name);
    (!s.is_empty()).then_some(s)
}

pub fn get_u32(e: &MessageEntry, name: &str, default: u32) -> u32 {
    match e.try_find_element(name).map(|x| &x.data) {
        Some(MessageElementData::UInt32(v)) if v.len() == 1 => v[0],
        _ => default,
    }
}

pub fn get_u32_array(e: &MessageEntry, name: &str) -> Vec<u32> {
    match e.try_find_element(name).map(|x| &x.data) {
        Some(MessageElementData::UInt32(v)) => v.clone(),
        _ => Vec::new(),
    }
}

pub fn get_u64(e: &MessageEntry, name: &str, default: u64) -> u64 {
    match e.try_find_element(name).map(|x| &x.data) {
        Some(MessageElementData::UInt64(v)) if v.len() == 1 => v[0],
        _ => default,
    }
}

pub fn get_u64_array(e: &MessageEntry, name: &str) -> Vec<u64> {
    match e.try_find_element(name).map(|x| &x.data) {
        Some(MessageElementData::UInt64(v)) => v.clone(),
        _ => Vec::new(),
    }
}

pub fn get_string_list(e: &MessageEntry, name: &str) -> Vec<String> {
    e.try_find_element(name)
        .and_then(|x| unpack_list(x.data.clone(), unpack_string).ok().flatten())
        .unwrap_or_default()
}

pub fn get_string_map(e: &MessageEntry, name: &str) -> HashMap<String, String> {
    e.try_find_element(name)
        .and_then(|x| unpack_map_string(x.data.clone(), unpack_string).ok().flatten())
        .unwrap_or_default()
}

/// Mark `e` as failed with `err` (sets `Error`, `errorname`, `errorstring`).
pub fn set_entry_error(e: &mut MessageEntry, err: &RRError) {
    e.elements.clear();
    err.to_entry(e);
}
