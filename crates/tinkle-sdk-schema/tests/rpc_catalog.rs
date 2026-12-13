//! Re-read the published descriptor, not the mirror, when verifying the routing manifest.
#[allow(dead_code)]
#[path = "../examples/generate_methods.rs"]
mod generator;

use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use std::collections::BTreeMap;
use tinkle_sdk_schema::{methods, proto as p, tinkle_response_updates};

#[test]
fn catalog_matches_descriptor_and_reviewed_routes() {
    assert_eq!(generator::render(), include_str!("../src/rpc_catalog.rs"));
    use methods::Route;
    assert_eq!(methods::ALL_METHODS.len(), 285);
    assert_eq!(
        methods::RPC_INVENTORY
            .iter()
            .map(|m| m.path.rsplit_once('/').unwrap().0)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        17
    );
    assert!(methods::RPC_INVENTORY
        .iter()
        .all(|m| !m.server_streaming && !methods::is_retired(m.path)));
    assert_eq!(methods::route("/tinkle.v1.Unknown/GetMe"), None);
    for (path, expected) in [
        (methods::botsservice::LIST_OWNED_BOTS, Route::Unary),
        (methods::authservice::ACTIVATE_ENROLLMENT, Route::Managed),
        (methods::accountservice::LOGOUT, Route::Managed),
        (methods::accountservice::DELETE_ACCOUNT, Route::Managed),
        (methods::callsservice::END_GROUP_CALL, Route::Managed),
        (
            methods::helpservice::ACCEPT_TERMS_OF_SERVICE,
            Route::Managed,
        ),
        (methods::connectionservice::INIT_CONNECT, Route::Managed),
        (methods::channelsservice::EDIT_PHOTO, Route::Durable),
        (methods::authservice::SIGN_IN_BOT, Route::Unavailable),
        (methods::botsservice::GET_BOT_SESSIONS, Route::Managed),
        (methods::botsservice::REVOKE_BOT_SESSION, Route::Managed),
        (
            methods::updatesservice::GET_UPDATE_STATE,
            Route::Unavailable,
        ),
        (methods::updatesservice::LIST_UPDATES, Route::Unavailable),
    ] {
        assert_eq!(methods::route(path), Some(expected), "{path}");
    }
}

fn check_extractor<R: Message + Default>(
    path: &str,
    tag: Option<u32>,
    extract: fn(&R) -> &[p::Update],
) {
    assert!(extract(&R::default()).is_empty(), "{path}");
    if let Some(tag) = tag {
        // Two distinct entries distinguish the repeated field from a single value or fallback.
        let entries = [
            p::Update::default(),
            p::Update {
                change: Some(p::update::Change::HistoryChanged(Default::default())),
            },
        ];
        let mut bytes = Vec::new();
        for entry in &entries {
            prost::encoding::message::encode(tag, entry, &mut bytes);
        }
        let response = R::decode(bytes.as_slice()).unwrap();
        assert_eq!(extract(&response), entries, "{path}");
    }
}

#[test]
fn response_extraction_matches_each_descriptor_output() {
    let set = prost_types::FileDescriptorSet::decode(p::FILE_DESCRIPTOR_SET).unwrap();
    let files = set.file.iter().filter(|f| f.package() == "tinkle.v1");
    let mut tags = BTreeMap::new();
    for msg in files.clone().flat_map(|f| &f.message_type) {
        let tag = msg.field.iter().find(|f| {
            f.name() == "updates"
                && f.r#type() == Type::Message
                && f.type_name() == ".tinkle.v1.Update"
                && f.label() == Label::Repeated
        });
        let name = format!(".tinkle.v1.{}", msg.name());
        assert!(tags.insert(name, tag.map(|f| f.number() as u32)).is_none());
    }
    let mut outputs = BTreeMap::new();
    for service in files.flat_map(|f| &f.service) {
        for method in &service.method {
            let path = format!("/tinkle.v1.{}/{}", service.name(), method.name());
            assert!(outputs.insert(path, method.output_type()).is_none());
        }
    }
    assert_eq!(outputs.len(), 285);
    assert_eq!(
        outputs.values().filter(|ty| tags[**ty].is_some()).count(),
        145
    );

    // Match the prost identifier used by the typed facade, not the wire acronym.
    macro_rules! probe {
        ($path:expr, SetHistoryTTLResponse) => {
            probe!($path, SetHistoryTtlResponse)
        };
        ($path:expr, $resp:ident) => {{
            let path = $path;
            let output = outputs.remove(path).unwrap();
            assert_eq!(
                output.replace("TTL", "Ttl"),
                concat!(".tinkle.v1.", stringify!($resp)),
                "{path}"
            );
            check_extractor::<p::$resp>(path, tags[output], |_r| {
                tinkle_response_updates!($resp, _r)
            });
        }};
    }
    macro_rules! audit {
        ($( $service:ident $module:ident $family:ident $get:ident {
            $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
        })*) => { $($(probe!(methods::$module::$constant, $resp);)*)* };
    }
    tinkle_sdk_schema::tinkle_rpc_catalog!(audit);
    assert!(outputs.is_empty());
}
