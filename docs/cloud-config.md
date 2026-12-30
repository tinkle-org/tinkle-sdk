# Foreground Help configuration

The SQLite foreground client starts one Help reader on its verified Returning connection. Mobile enables foreground sync after enrollment admission, including restoration; the Help screen is not the trigger. Bootstrap, push registration and the dialog/journal scan do not supply configuration evidence.

The hint is `ConfigurationChanged`: the exact leaf Any URL is `type.googleapis.com/tinkle.v1.ConfigurationChanged`; a typed response can carry `Update.change.configuration_changed`. It requests both Help reads and never supplies values. Reconnect requests them even without a hint. `GetConfigResponse.expires` is seconds; a nonpositive TTL is invalid. The reader caps revalidation at one day and backs off failed reads from two to sixty seconds.

The service TTL starts when its reply arrives. A slower app reply cannot extend it. The two validated responses commit in one SQLite transaction. Only a decoded, full `GetAppConfigResponse` for this caller's provisioned trust and principal can supply the next request hash, including `Some(0)`. A mismatched not-modified reply retains the last-known snapshot and retries without a hash. A cache wipe or competing row replacement invalidates the pre-request write proof.

The internal confirmation watch changes after a successful pair commit, separately from refresh demand. A held pair cannot satisfy a newer recovery obligation. The reader checks any retained enrollment at refresh, commit and disclosure. Expiry leaves the last-known row stale.

`TinkleClient.cloud_config_summary(owner)` reads locally. `None` means unknown. A snapshot is fresh only for its confirming socket, demand revision, row and unexpired TTL; opening the database does not make it fresh. The native host must protect the account cache as it does message bodies. Help receives counts, not setting values or endpoint details. Neither routing nor authorization consumes these records.
