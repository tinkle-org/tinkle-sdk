import Foundation
import TinkleSDK

tinkleSdkFfiInit()
let envelope = FfiPushEnvelope(version: 1, accountUserId: nil, targetKind: "room",
                               targetId: 9_007_199_254_740_993, messageIds: [], eventId: "smoke")
guard pushTargetKey(envelope: envelope) == "target:room:9007199254740993" else {
    fatalError("Rust did not return the expected room key")
}
print("NativeConsumer: Rust room key verified")

// A public test pin permits Bootstrap construction, not Returning admission.
let trust = try TrustSourceFfi.bootstrap(trust: ServerTrustFfi(
    serverPublicKey: Data(repeating: 1, count: 32), serverKeyId: 1, scope: "native-smoke"
))
let info = ClientInfoFfi(deviceModel: "Simulator", platform: "ios", osVersion: "test",
                         appVersion: "1", appBuild: "1", options: ClientOptionsFfi(
                            agent: "", deviceId: "", installId: "", acceptLanguage: "",
                            timeZone: "", userAgent: ""))
let client = try TinkleClient.newSqlite(
    config: ClientConfigFfi(clientInfo: info, host: "127.0.0.1", primaryPort: 1, fallbackPort: nil),
    trustSource: trust, storage: SqliteStorage.openInMemory()
)
let owner: Int64 = 42
// Selecting a cache scope alone must never authorize a read, even if the cache is empty.
try await client.setPrincipalUserId(userId: owner)
do {
    _ = try await client.localDialogs(owner: owner, limit: 1)
    fatalError("localDialogs returned a page without admission")
} catch FfiError.Auth {
    print("NativeConsumer: localDialogs rejected with FfiError.Auth")
}
do {
    _ = try await client.localHistory(owner: owner, targetKey: "target:room:7", limit: 1)
    fatalError("localHistory returned a page without admission")
} catch FfiError.Auth {
    print("NativeConsumer: localHistory rejected with FfiError.Auth")
}
do {
    _ = try await client.getSelfProfile()
    fatalError("getSelfProfile accepted a cache principal without enrollment")
} catch is FfiError {
    print("NativeConsumer: getSelfProfile rejected without enrollment")
}
await client.stop()
