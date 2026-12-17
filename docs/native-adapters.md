# Compatibility-only native adapters

At [pin `95f17503ad84`](../PROTO_PINNING.md), the Rust and FFI source review counts **82/239 typed candidates, 0 mixed-only, and 157 compatibility-only** Mobile RPCs. Each compatibility-only RPC has a non-refused protobuf byte adapter. A [workflow](native-workflows.md) may use it internally without making it a typed candidate.

All 15 earlier encoded examples remain as `mixed_path` alongside a typed `native_path` for the same RPC. Neither those alternatives nor separate retries add rows here. Test names identify source evidence, not runs, app or JS exposure, installed platform approval, or recipient replay.

## Select the review set

Select Mobile rows where **both** path fields are absent. This isolates the same backlog even in a comparison that lists the 15 encoded examples without their typed alternatives. From the SDK root with the [native comparison inputs](sdk-coverage.md#native-source-comparison), group by SDK `route_owner`, not the mobile trigger, `+RN` registration, or test owner:

```sh
python3 -B scripts/native-coverage.py "$TINKLE_HOST_BINDINGS" "$TINKLE_METHOD_LEDGER" --json |
python3 -B -c '
import json, sys
rows = [(r["route_owner"], p, r) for p, r in json.load(sys.stdin)["rpcs"].items()
        if r["scope"] == "Mobile" and r["native_path"] is None and r["mixed_path"] is None]
assert len(rows) == 157 and all(r["byte_adapter"] and not r["refused"] for _, _, r in rows)
for owner, path, r in sorted(rows):
    test = r.get("execution_test", r.get("dispatch_test", "-"))
    print(owner, path, r["byte_adapter"], r["execution"], test, r["trigger"], r["mobile_refs"])
'
```

Resolve `mobile_refs` in the [mobile ledger](../../messenger-mobile/docs/contract/methods.md). The current [SDK audit](../scripts/sdk-coverage.py) join marks 95 dispatch-only, 48 open, and 14 focused (eight job routes, two file reads, two account preference reads, search, and sticker lookup). Focused evidence need not exercise the byte export. The 41 focused account workflow RPCs do not promote these compatibility dependencies. The separate [independent response review](sdk-coverage.md#account-and-contacts-mutation-wire-validation) closes only 19 Account/Contacts host Verify cells, not this backlog or native/platform acceptance.

## Shared behavior

- [Client dispatch](../crates/tinkle-sdk/src/client.rs#L2097) checks provisioning, trust rejection, restoration, local sign-out, and live connection identity. The requested 30-second budget includes initialization and respects the deployment cap. Revocation or timeout can interrupt the wait. Server permissions still apply.
- **Returning** requires an [open Returning generation](../crates/tinkle-sdk/src/client.rs#L1063), not necessarily [Active authorization](../crates/tinkle-sdk/src/session.rs#L374) or a matching displayed user. None of these byte signatures takes an expected owner.
- Unless noted, adapters decode the named request, call once, and re-encode the reply. Malformed input returns `FfiError::Codec`. There is no result persistence, automatic retry, or caller cancel token.
- Dropping a waiter does not undo server work. Reread after an uncertain mutation and discard stale delivery. Native task cancellation remains unverified.

## Named unaries (97) — `service_catalog::impl_services!`

[FFI `export_services!`](../bindings/tinkle-sdk-ffi/src/service_catalog.rs) and [SDK `invoke(true)`](../crates/tinkle-sdk/src/service_catalog.rs) cap incoming and re-encoded requests at 256 KiB. Require Returning; bind and recheck the same generation, reconciliation epoch, and source revision. Only `Messages/SetDialogPin` and `MoveDialogToSpace` add target validation within this compatibility subset; move also requires a nonnegative space ID. The other 95 have no method-specific `validate!` checks.

For both macro groups, the Returning branch can [process response hints](sdk-coverage.md#response-updates), including dialog refresh on empty updates for pin/move. Hints do not validate domain success, persist the reply, or advance a replay cursor.

- [Routing](../crates/tinkle-sdk/tests/service_catalog.rs#L491): `named_unaries_cross_returning_once_each` uses empty replies. `local_identity_is_not_a_returning_generation` rejects `GetMyEntitlements` without Returning. [FFI](../bindings/tinkle-sdk-ffi/src/service_catalog.rs#L110): `named_adapters_decode_before_admission` rejects malformed bytes. **Gap:** paired permission, reply, and lost-mutation tests per method.
- Caller policy differs. [iOS `perform`](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/TinkleSession.swift#L498) checks the owner for phone changes and blocks generic `CreateRefund`. [Refund review](../crates/tinkle-sdk/src/billing/refund.rs) and [checkout](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/PremiumCheckout.swift#L81) recheck the receipt, consent, and cancellation, save the original before submission, and require a definitive original-key miss plus fresh confirmation for exact retry. [Swift fixtures](../../messenger-mobile/modules/react-native-tinkle-sdk/tests/storekit/BillingTests.swift): `testRefundRecoveryAndExactExplicitRetry`, `testRefundRechecksReceiptAndNeverReplaysOnAmbiguousLookup`.

## Facade macro (47) — `services::typed_methods!`

[FFI `service_methods!`](../bindings/tinkle-sdk-ffi/src/services.rs) caps requests at 256 KiB, including room and search below. The [SDK macro](../crates/tinkle-sdk/src/services.rs#L435) validates per method, then calls `invoke(false)`. With Returning it uses the same scope checks and hints as named unaries; otherwise it falls back to `call_typed` under base admission without those checks or hints. Replies generally get protobuf decoding only.

| Family | Local checks and limits of evidence |
| --- | --- |
| [Messages (24)](../crates/tinkle-sdk/src/services.rs#L724) | Targets, IDs, scopes, edit content, paging, and poll options as applicable. Scheduled lookup selects IDs or keys; cancellation is a separate ID mutation. [Tests](../crates/tinkle-sdk/tests/messages_service_regressions.rs): `all_messages_methods_cross_the_encrypted_boundary` checks dispatch; `scheduled_selection_and_poll_close_validate_before_transport` rejects bad selectors. **Gap:** cancellation receipt matching. |
| [Stickers (23)](../crates/tinkle-sdk/src/services.rs#L1056) | Pack names, versions, revision and ordering checks vary; recent/favorite reads have empty validators. `GetStickerAssets` selects IDs or exact references. [Composer](../crates/tinkle-sdk/src/sending/attachments.rs#L211) additionally checks one matching version and metadata. [Test](../crates/tinkle-sdk/tests/support/attachment_composer.rs#L424): `sticker_lost_reply_reopens_without_lookup_or_resend`. **Gap:** direct wrong-version replies and paired pack tests. |

[Group management](../crates/tinkle-sdk/src/group_membership/management.rs#L222), not the adapters, checks group ownership via `Messages/GetChats`, channel owner/admin video-chat rights via `Channels/GetParticipant`, and call ID, room, state, and revision via `Calls/GetGroupCall`. [Fixture](../crates/tinkle-sdk/tests/support/group_management.rs#L93): `group_management_confirm_restart_race_and_stale_views` covers group recovery and stale views, not channel rights.

The five Account facade methods previously counted here now have
[typed owner paths](native-workflows.md#owner-identity), so their byte alternatives
are not compatibility-only rows. Their [19-reply wire validation](sdk-coverage.md#account-and-contacts-mutation-wire-validation)
and deterministic cancellation, retained-negative, and read-repair fixtures now
have independent host Verify closure for the exact 19 reviewed workflows. That
does not qualify the byte alternatives or every response path.
Host checksum agreement remains 600, not evidence of a new export or native
acceptance. [Schema 11 recovery](device-enrollment.md#account-runtime-recovery),
native cache protection, and the [Android scratch handoff](native-workflows.md#android-account-workflows-scratch-host)
must be checked independently of adapter counts.

## Durable status and cancellation (8) — `actions::run_action`

The five [typed visual commands](native-workflows.md#photo-and-asset-actions) cover preparation and first dispatch only. These eight status and cancellation RPCs remain separate. Both the byte adapter and durable recovery check the echoed selector and [status](../crates/tinkle-sdk/src/actions.rs#L42): state, revision, failure, retention, and disclosure. They reject a pending Cancel reply. Processing or success does not confirm cancellation.

| RPC pair | Selector |
| --- | --- |
| `Messages/GetChatPhotoUpdate`, `CancelChatPhotoUpdate` | Positive chat and operation IDs |
| `Channels/GetPhotoUpdate`, `CancelPhotoUpdate` | Positive channel ID and request UUID |
| `Account/GetProfilePhotoUpdate`, `CancelProfilePhotoUpdate` | Request UUID |
| `Stickers/GetAssetChange`, `CancelAssetChange` | Request UUID; no asset ID for create, positive ID for update |

- **Native byte adapter:** [FFI `direct!`](../bindings/tinkle-sdk-ffi/src/actions.rs#L166) rejects malformed, unknown-field, or >16 KiB requests with `FfiSendError::InvalidRequest`. [SDK `action_api::query` and `status_query!`](../crates/tinkle-sdk/src/action_api.rs) require a live manager and recheck principal, epoch, and source revision, without requiring Returning or writing a job. Replies are capped at 4 MiB; disclosed Get bodies must match receipts. A manager or hint change permits one extra Get within budget, never a repeated Cancel.
- **Durable route:** [FFI `recover!`](../bindings/tinkle-sdk-ffi/src/actions.rs#L74) takes a job ID. [Scope](../crates/tinkle-sdk/src/sending.rs#L449) binds SQLite, principal, deployment, lifecycle, and cache incarnation. [Recovery](../crates/tinkle-sdk/src/actions.rs#L1378) checks job family, positive user actor, original payload, and target. [Reduction](../crates/tinkle-sdk/src/actions.rs#L1236) checks transitions against prior evidence and retains receipt and identity, not optional bodies. Profile success requires at least the expected gallery revision; a disclosed sticker update must advance the expected version.
- [Job dispatch](../crates/tinkle-sdk/src/actions.rs#L995) rejects querying prepared work. After dispatch, recover by status, not resubmission. Manager/hint changes allow one extra Get even after Cancel; Returning background polling only reads. Both APIs require `tinkle_async_actions` and use single-use [TransferControl](../bindings/tinkle-sdk-ffi/src/transfers.rs#L90). Canceling or dropping an unfinished lease requests local interruption, not domain cancellation; an admitted write can finish.
- [iOS photos](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/PhotoReplacement.swift#L92) and [assets](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/StickerAuthoring.swift#L56) discard prepared jobs locally on cancel, use job recovery for dispatched jobs, and reconstruct selectors from host journals when jobs are missing. [Swift double](../../messenger-mobile/modules/react-native-tinkle-sdk/tests/chat-media/PhotoReplacementTests.swift#L49): `testColdStatusAndCancelUseOriginalDomainSelector` checks cold recovery and rejects stale tokens.
- [Job test](../crates/tinkle-sdk/tests/domain_actions.rs#L90): `all_photo_and_asset_owners_persist_original_keys_and_cancel_claimed_work` checks processing, later terminal outcomes, and conflicting profile reuse. [FFI test](../bindings/tinkle-sdk-ffi/src/actions.rs#L433): `frontend_send_adapters_preserve_signed_extremes_and_typed_domain_selectors` reaches `NotConnected` for all eight. **Gap:** direct successful and mismatched replies, lost Cancel, and interruption during commit.

## File reads (2) — `services::get_file_info`, `services::download_part`

`Files/GetFileInfo` and `DownloadPart` are SDK Managed but mobile-triggered. [Byte exports](../bindings/tinkle-sdk-ffi/src/client.rs#L770) decode without the facade macro cap. [Files](../crates/tinkle-sdk/src/services.rs#L1426) checks positive file ID, valid optional reference, and for parts, nonnegative offset and positive limit. Base admission; [parts](../crates/tinkle-sdk/src/media_lane.rs#L133) use a Returning sibling or the original Bootstrap connection. No metadata binding, range assembly, digest check, or checkpoint here.

[iOS sticker preview](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/StickerFrontend.swift#L43) checks metadata ID and size, then uses `filesDownloadBytesWithContext`, not raw `filesDownloadPart`. [DownloadManager](../crates/tinkle-sdk/src/files.rs#L2544) checks each reference before sharing/cache, validates ranges and digest, can checkpoint disk progress, and retries an ambiguous part once. Cancellation affects the waiter. [Final metadata reread](../crates/tinkle-sdk/src/files.rs#L964) covers message, Daily, and Post references, not stickers.

[Tests](../crates/tinkle-sdk/tests/files_integration.rs): `files_chunked_upload_download_happy_path`, `files_validation_rejects_bad_inputs`, and manager-only `download_cancel_isolation_one_consumer_does_not_cancel_other`. **Gap:** malformed replies through direct exports and revoked sticker access during preview.

## Room reads (2) — `services::get_room_members`, `services::get_room_online_count`

Under `tinkle_room_queries`, [Messages `call_room_query`](../crates/tinkle-sdk/src/services.rs#L798) checks application scope before and after, requiring the captured generation to exist, remain open, and not retire on return. No Returning requirement. [Schema checks](../crates/tinkle-sdk-schema/src/room_queries.rs): positive chat/channel; `GetRoomMembers` requires nonnegative cursor, limit 0–200 (default 50), increasing IDs, and zero or last-ID continuation. `GetRoomOnlineCount` distinguishes absence from a nonnegative timestamped sample. No snapshot across pages.

[Core](../crates/tinkle-sdk/tests/messages_service_regressions.rs#L749): `all_messages_methods_cross_the_encrypted_boundary` checks paging, malformed order, absent versus zero, and `NotFound`. [FFI](../bindings/tinkle-sdk-ffi/src/client.rs#L333): `room_query_adapters_reject_bad_bytes_and_validate_before_transport`. **Gap:** replacement or cancellation during delivery.

## Search (1) — `cache_search::search`

[Messages/Search](../crates/tinkle-sdk/src/cache_search.rs) checks target, sender, filters, offsets, and cursor, then fences authorization epoch, known principal, trust, and application scope. New searches try remote once; only local `NotConnected` or `NetworkUnavailable` permits SQLite fallback (`CACHE/CACHED_SUBSET`), never RPC denial. Check remote provenance, page size, and cursor consistency; preserve unknown coverage.

No result writes. Up to 64 in-memory handles bind predicates and backend across reconnect for five minutes without renewal. Cache scans recheck revision and can outlive the waiter. [Tests](../crates/tinkle-sdk/tests/search_regressions.rs): `backend_is_fixed_across_reconnect_and_remote_cursor_is_wrapped`, `remote_errors_including_authority_unavailable_never_select_cache`. **Gap:** native cancellation during a blocking scan and stale host delivery.
