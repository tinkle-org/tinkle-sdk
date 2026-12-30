//! Run the pinned recovery contract against ordinary library builds. This
//! consumer cannot obtain an admission grant, start a poll, or apply a page.
#[allow(dead_code)]
#[path = "../tests/support/mod.rs"]
mod support;

use prost::Message;
use tinkle_sdk::{CancelToken, Client, InMemoryCursorStore, TinkleError};
use tinkle_sdk_schema::{
    methods::updatesservice::{GET_UPDATE_STATE, LIST_UPDATES},
    proto::{ListUpdatesRequest, Update},
    sync::{recipient_policy, RecipientPolicy::*},
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    for tag in 1..=78 {
        let mut bytes = Vec::new();
        prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, &mut bytes);
        bytes.push(0);
        let change = Update::decode(bytes.as_slice()).unwrap().change.unwrap();
        let expected = match tag {
            1..=3 | 7 | 8 | 67 | 70 | 71 => Project,
            5 => Receipt,
            22 | 66 | 68 | 72 => Withdraw,
            27 => Quarantine,
            52 | 53 | 58 => LiveOnly,
            55 | 59 => Restricted,
            _ => Reread,
        };
        assert_eq!(recipient_policy(&change), expected, "update tag {tag}");
    }
    let client = Client::new(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        InMemoryCursorStore::new(),
    );
    let request = ListUpdatesRequest {
        after_checkpoint: b"fixture".as_slice().into(),
        limit: 1,
    };
    for (path, bytes) in [
        (GET_UPDATE_STATE, Vec::new()),
        (LIST_UPDATES, request.encode_to_vec()),
    ] {
        assert!(matches!(
            client.call_raw(path, bytes.clone(), 1000).await,
            Err(TinkleError::Configuration(_))
        ));
        assert!(matches!(
            client
                .call_raw_cancellable(path, bytes, 1000, &CancelToken::new())
                .await,
            Err(TinkleError::Configuration(_))
        ));
    }
    assert!(!client.foreground_sync_enabled());
    println!("78 recipient policies and both public raw refusals passed");
}
