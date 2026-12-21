use djs_core::heap::{Heap, HeapError, StrView};
use djs_core::interp::{Intrinsic, realm};
use djs_core::json::{ParseError, ParseOptions, parse_utf8};
use djs_core::value::Value;
use djs_core::vm::Vm;
use serde_json::value::RawValue;

/// Maximum JSON container depth accepted when parsing host results straight into the djs heap.
const HOST_JSON_MAX_DEPTH: u32 = 16_384;

/// Strictly reads an optional JavaScript string from the VM heap into Rust UTF-8.
///
/// Rejects unpaired UTF-16 surrogates with an error instead of lossily substituting U+FFFD,
/// preserving the bridge integrity contract across `store()`, `output()`, and tool calls.
pub(crate) fn optional_strict_string(
    heap: &mut Heap,
    value: Value,
) -> Result<Option<String>, String> {
    if value.is_undefined() {
        return Ok(None);
    }
    let Some(s) = value.as_string() else {
        return Err("expected string argument from sandbox bridge".into());
    };
    let view = heap.str_view_flat(s).map_err(|e| e.as_str().to_owned())?;
    match view {
        StrView::Latin1(bytes) => {
            if bytes.is_ascii() {
                // SAFETY-FREE: `is_ascii()` guarantees valid UTF-8.
                String::from_utf8(bytes.to_vec())
                    .map(Some)
                    .map_err(|e| e.to_string())
            } else {
                Ok(Some(bytes.iter().map(|&b| char::from(b)).collect()))
            }
        }
        StrView::Utf16(bytes) => {
            let (pairs, rem) = bytes.as_chunks::<2>();
            if !rem.is_empty() {
                return Err("unaligned UTF-16 string in sandbox bridge".into());
            }
            let units = pairs.iter().copied().map(u16::from_le_bytes);
            char::decode_utf16(units)
                .collect::<Result<String, _>>()
                .map(Some)
                .map_err(|_| "string contains unpaired UTF-16 surrogate".into())
        }
    }
}

/// Allocates a plain Rust UTF-8 `&str` directly inside the VM heap (no JSON escaping or parsing).
pub(crate) fn inject_str(vm: &mut Vm, text: &str) -> Result<Value, HeapError> {
    vm.heap_mut().alloc_str(text).map(Value::string)
}

/// Parses raw UTF-8 JSON bytes directly into native `djs` heap objects in a single non-recursive pass.
pub(crate) fn inject_json_raw(vm: &mut Vm, raw: &RawValue) -> Result<Value, String> {
    let heap = vm.heap_mut();
    let opts = ParseOptions {
        object_proto: Some(realm::intrinsic_obj(heap, Intrinsic::ObjectProto)),
        array_proto: Some(realm::intrinsic_obj(heap, Intrinsic::ArrayProto)),
        max_depth: HOST_JSON_MAX_DEPTH,
    };
    parse_utf8(heap, raw.get().as_bytes(), &opts).map_err(|err| match err {
        ParseError::Syntax(syn) => syn.text(),
        ParseError::Heap(heap_err) => heap_err.as_str().to_owned(),
    })
}
