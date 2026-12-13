//! Portable schema validation. Encrypted native TCP is unavailable in browsers.
//! This crate deliberately has no runtime, network client or secret storage.

use wasm_bindgen::prelude::*;

#[cfg(tinkle_room_queries)]
mod room_queries;
#[cfg(tinkle_room_queries)]
pub use room_queries::*;

/// Browser network support is explicitly unavailable for this native package.
#[wasm_bindgen]
pub fn network_supported() -> bool {
    false
}

/// Explicit unsupported entry point; never accepts credentials or opens a socket.
#[wasm_bindgen]
pub fn tinkle_connect() -> Result<(), JsValue> {
    Err(JsValue::from_str(
        "unsupported: tinkle-sdk networking requires native encrypted TCP",
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    /// Keep browser networking explicitly disabled in the portable schema package.
    fn browser_network_is_unsupported() {
        assert!(!super::network_supported());
    }
}
