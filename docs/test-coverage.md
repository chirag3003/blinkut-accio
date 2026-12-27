# Test coverage of the acceptance checks

Acceptance checks and their tests for [Flows 01–10](flows/README.md).
For Flows 08–10 a local test proves nothing about the deployment: the evidence
still to capture there is in the [runbook](runbook.md#11-evidence-checklist). A name after `/` is a subtest.
Tests are in `tests/integration` unless a package is given. `make test` runs all
of them.

These tests cover the system as a whole:

| Test | What it proves |
| --- | --- |
| `TestCustomerJourney` | With two replicas of every service: sign in, browse nearby, reserve, pay, confirmed, notified. The logs hold no codes, tokens, cookies, secrets or phone numbers. |
| `TestPublicContract` and `TestEveryPublicRouteIsDocumented` (`services/gateway`) | Every public route is in OpenAPI, its live responses match, and every published event type matches the event schema. |
| `TestSaleDrill` (`make drill`, not part of `make test`) | A contended sale while Redis, RabbitMQ and one replica of each service stop in turn. Nothing in the tables below depends on it. |

## Flow 01: Authentication

| Acceptance check | Proved by |
| --- | --- |
| Guest browses, then reserves without a token | `TestPublicContract`; `TestReserve/invalid requests are refused` |
| Resend, expiry, wrong attempts, request flood | `TestSignIn/resend cooldown, resend invalidation and OTP expiry`, `/three wrong attempts invalidate the challenge`, `/phone limit (5/15m) and IP limit (30/15m) return 429 with rate-limit headers` |
| Two verifications race for one challenge | `TestSignIn/concurrent verifications across replicas produce one session and one account` |
| Two tabs refresh the same cookie | `TestSessionsRefreshLogoutAndRevocation/concurrent refresh with same token across replicas succeeds with distinct jtis and unchanged expiry` |
| Logout races refresh | `TestSessionsRefreshLogoutAndRevocation/logout racing with refresh enforces both forced lock orders`; `TestLogoutIsTimedAfterItsLock` |
| Two devices, logout vs. logout-all | `TestSessionsRefreshLogoutAndRevocation/two devices logout vs logout-all, reuse of old refresh token, forged headers and cross-user isolation` |
| Forged identity header, wrong audience, tampered JWT or unknown key | `TestRequireCustomerRejectsInvalidTokens` (`internal/auth`); `TestSessionsRefreshLogoutAndRevocation/two devices …` for forged headers |
| Valid JWT accesses another user's order | `TestCheckout/polling returns 404 for missing or foreign orders and reads only Checkout data` |
| Manual key rotation | `TestSessionsRefreshLogoutAndRevocation/manual key rotation verifies both keys during overlap and loses no sessions` |
| Redis outage or cold recovery | `TestSessionsRefreshLogoutAndRevocation/redis data loss mid-session fails protected requests closed with 503 until rebuilt, while guest reads stay up`, `/redis failure after DB commit returns 503, revocation stands, and write is retried`; `TestStaleRedisSnapshotRevivesNoSession` |
| Evaluation disabled, then enabled | `TestEvalAndAuth/eval route returns 404 when disabled`, `/setup creates opaque fixtures, seeds stock and outbox, issues RS256 tokens` |

## Flow 02: Location and store discovery

| Acceptance check | Proved by |
| --- | --- |
| GPS denied; guest selects a locality | `TestNearbyProductsUseNearestInStockStore` compares a locality with a GPS fix beside it; `TestGuestLocationSelection` |
| Store exactly on its radius, inactive store closer | `TestDiscoveryCandidateOrdering` |
| Four-store example above | `TestDiscoveryCandidateOrdering` |
| Selected store has 0, 1, 5 or 6 units and no fallback | `TestStockAvailabilityThresholds` (`services/catalog`); live in `TestStoreListingFollowsReservations` |
| `s1` has 2 units and `s4` has 5; customer wants 5 | `TestReserveByLocation/the nearest store with the full quantity supplies it` |
| Two stores each have 3 units; customer wants 5 | `TestReserveByLocation/a quantity is never split across stores` |
| Buyers race for the final unit | `TestReserveRaces/10,000 Customers compete for 100 units`; `TestReserveByLocation/a nearer store that loses a race is rolled back before the next`, `/Customers fill the nearest store and then the next` |
| Missing index during a location change | `TestRevalidate/a missing store index changes nothing` |
| Concurrent rebuilds and a crashed lock owner | `TestExpiredDiscoveryRebuilderCannotPublish`; `TestLocationIndexRecovers` |
| Revalidation retried during checkout or expiry | `TestRevalidate/each Reservation is kept, moved or released`, `/a Reservation that expires before its turn is not revived`, `/a deadline that passes while the move waits expires the Reservation`; `TestRevalidateRacesCheckout` |

## Flow 03: Product catalog, CQRS and caching

| Acceptance check | Proved by |
| --- | --- |
| Stock versions `10, 12, 11, 12` arrive | `TestCatalogProjectorFailover`; `TestCatalogCacheSlowReader/an older stock version does not overwrite a newer one` for Redis |
| Client and Inventory price versions differ | `TestReserve/the observed price version must match`; `TestReserveRaces/a reserve waiting behind setup uses the new price` |
| 100 events for one SKU, then one isolated event | `TestCatalogProjectorFailover` counts one row write for 100 deliveries, then one for the isolated event |
| Leader killed before or after batch commit | `TestCatalogProjectorFailover` |
| One malformed delivery in a valid batch | `TestCatalogProjectorFailover`; `TestReplayCatalogIsAtomicAndKeepsNewerStock` for the replay |
| Redis fails after a projection commit | `TestCatalogCacheOutages` |
| Healthy idle stream vs. broken heartbeat | `TestOnlyTheBlockedStockKeyIsUnknown` for idle keys; `TestHeartbeatsDegradeAndRecover/a lost heartbeat degrades every key until it returns` |
| Full replay vs. insufficient retention | `TestStockRebuildFromTheBaseline`; `TestStockRecoveryAfterRetentionOvertakesTheProjector` |
| Filtered results span multiple pages | `TestProductBrowsing/store listing`, `/nearby listing` |
| New non-UUID evaluator IDs; product consumer paused | `TestInventoryProductProjector`; `TestEvalAndAuth/setup refuses a product that cannot be reserved`; `TestSetupDuringConfirmations` and `TestSetupEndsManyReservations` for setup during a sale |

## Flow 04: Inventory, reservations and the cart

| Acceptance check | Proved by |
| --- | --- |
| 10,000 distinct buyers, 100 units, one store/SKU, no releases | `TestReserveRaces/10,000 Customers compete for 100 units` |
| Commit succeeds but response is lost on the last unit | `TestGatewayBreakers`; `TestReserve/repeating a request returns the same Reservation` for the event count |
| Concurrent requests for one user and SKU across stores | `TestReserveRaces/one Customer reserves at two stores concurrently`, `/the database rejects impossible stock and holds` for `PAYMENT_PENDING` |
| Repeated `PATCH`, failed increase, `qty: 0` | `TestCart/sets an absolute quantity and preserves the locked price and deadline` |
| Sweeper, lazy expiry and cancellation race | `TestCartRaces/an edit, cancellation and lazy expiry wait for the sweeper's stock return`; `TestExpiry/sweepers and requests expire each hold exactly once` |
| Payment fails before vs. after original TTL | `TestPaymentFailure` |
| Payment success races the hard deadline | `TestPaymentTimeoutAndRaces/success racing the payment deadline has exactly one terminal outcome in Inventory`; `TestRefundOutcomes/a capture after the units were sold elsewhere` |
| Store transfer races checkout | `TestRevalidateRacesCheckout` |
| User returns after all holds expire | `TestCart/shows only the customer's live reservations at their locked prices`, with the sweeper off |
| RabbitMQ unavailable | `TestRelayBrokerOutage/Reservations succeed without the broker and are published after it recovers` |

## Flow 05: Checkout and payments

| Acceptance check | Proved by |
| --- | --- |
| Evaluation token → reserve → checkout → poll | `TestCheckout/a Customer checks out a Reservation and polls the pending order`; `TestProviderConfirmation` |
| Same key races across replicas, then response is lost | `TestCheckoutRaces/provisional state commits before Inventory is called and no tx stays open`, `/transient Inventory outage and mid-saga crash recover cleanly with same attempt and payment` |
| Key reused for another reservation; different keys race for one reservation | `TestCheckout/request retries, conflicting keys, and new keys on pending or confirmed orders`; `TestCheckoutRaces/different keys racing across replicas create one order and one live attempt` |
| Another customer checks out or polls the order | `TestCheckoutRaces/foreign Customer racing the owner gets 404 and cannot permanently block the owner`; `TestCheckout/polling returns 404 for missing or foreign orders and reads only Checkout data` |
| Crash after binding or provider creation, before local commit | `TestCheckoutCrashRecovery` |
| Tampered bytes, invalid signature, stale or future timestamp | `TestWebhookProtection`; `TestWebhookConfirmation` for the receipt |
| Correctly signed event with the wrong amount or attempt | `TestWebhookMatching` |
| Duplicate callback, lost acknowledgement or worker crash after receipt | `TestWebhookConfirmation`; `TestConfirmationRecovery`; `TestProviderConfirmation` |
| Missing webhook or webhook races reconciliation | `TestPaymentReconciliation` |
| Failure before vs. after original expiry | `TestPaymentFailure` |
| Confirmation committed but response lost; retry arrives past deadline | `TestConfirmationRecovery`; `TestInventoryConfirmation`; `TestConfirmationOutcomes/uncertain answers repeat the same command` |
| Hard timeout, units subsequently sold elsewhere, late capture | `TestRefundOutcomes/a capture after the units were sold elsewhere` |
| A1 succeeds late after A2 confirmed a different quantity | `TestRefundOutcomes/an older attempt captures after a newer one confirmed` |
| Refund acknowledgement or callback lost | `TestRefundCrashRecovery`; `TestLateSuccess/queries find both when every callback is lost` |
| Expiry or cancellation after a failed attempt | `TestReservationEvents/a cancelled reservation cancels a retryable order`, `/an expired reservation expires a retryable order`; `TestOrdersCloseAfterInventoryStreamIsLost` and `TestOrdersCloseWithoutReservationEvents` when events are lost |
| RabbitMQ outage during confirmation | `TestNotificationBrokerOutage` |

## Flow 06: RabbitMQ, outbox and notifications

| Acceptance check | Proved by |
| --- | --- |
| Roll back a stock transaction; separately stop RabbitMQ during a successful one | `TestRelay/a rolled-back event is never published`; `TestReserveRaces/a failed event write rolls everything back`; `TestRelayBrokerOutage` |
| Kill the active publisher after broker acceptance but before its database commit | `TestRelayFailover`; `TestReservationEvents/a crash or redelivery has no second effect` for the consumer |
| Milk v11 fails while v12 and Bread v20 are pending | `TestRelayBlockedAggregate` |
| Missing route vs. missing notification binding only | `TestRelayRouting/an unroutable event is kept, and published once the route is repaired`; `TestRelayRequiredRoutes/no order event is published past a missing notification binding` |
| Kill a projector after commit but before ACK | `TestCatalogProjectorFailover` |
| Stream retention overtakes a paused projector | `TestStockRecoveryAfterRetentionOvertakesTheProjector` |
| Replay a malformed consumer record after fixing its decoder | `TestReplayCatalogIsAtomicAndKeepsNewerStock`; `TestReplayInventoryProductUpdatesReservationPrice`; `TestReplayCheckoutReservationEndClosesOrder`; `TestReplayNotificationInputDeduplicatesJobs` |
| Kill the Notification worker before ACK or after a successful provider call | `TestNotificationDeliveryResilience/killing worker before AMQP ack still yields one job and one delivery`, `/killing worker after successful mock send still yields one delivery` |
| Delayed failure after confirmation, or older refund after a new success | `TestNotificationSupersession/events in either order leave only current messages`, `/replicas deciding for one order at once take turns` |
| One blocked SKU, then more than 100 | `TestOnlyTheBlockedStockKeyIsUnknown`; `TestHeartbeatsDegradeAndRecover/Inventory names 100 of the blocked keys and flags the rest`, `/a cleared source still needs the required version` |
| Decrease or migrate a live hold, then cancel it | `TestReservationEvents/a cancelled reservation cancels a retryable order` after a decrease; `TestRevalidate/each Reservation is kept, moved or released` after a move |

## Flow 07: Gateway and resilience

| Acceptance check | Proved by |
| --- | --- |
| Buyers share an evaluator IP; one user alternates replicas and devices | `TestRateLimitsAcrossReplicasDevicesAndRoutes` |
| Many buyers contend for one last unit | `TestWaitingRoom/replicas share capacity and admit the queue in order`, `/congestion at the nearest store never moves to a farther one` for another pair |
| Retry on another replica, abandon over 100 places, return after expiry | `TestWaitingRoom/replicas share capacity and admit the queue in order`, `/abandoned places are dropped 100 at a time`, `/an unused place expires` |
| Nearest candidate congested | `TestWaitingRoom/congestion at the nearest store never moves to a farther one` |
| Saturate reservation slots and the customer pool | `TestLoadShedding/a saturated reservation group leaves other work running`, `/waiting for a connection spends the wait budget`; `TestCartRequestsLeaveRoomForReservations` |
| 100 successes, 8,900 sold out, 900 overloaded, 100 failures interleaved without a failure streak | `TestSoldOutAndOverloadKeepItClosed` (`internal/resilience`) |
| Trip each opening condition separately | `TestTenConsecutiveFailuresOpen`, `TestHalfOfTwentyOutcomesFailingOpens`, `TestOneProbeFailureReopens`, `TestThreeProbeSuccessesClose` (`internal/resilience`); live in `TestGatewayBreakers` |
| Lose a response after a commit | `TestGatewayBreakers` |
| Lose Redis during a sale | `TestDiscoveryUnavailableKeepsCatalogReadsOpen`; `TestRateLimitRefillIdleTTLAndRedisRecovery`; `TestCatalogReadsStopAskingAFailedStore`, `TestCatalogReadsGiveUpOnAHangingStore` (`services/gateway`); `TestServicesStartWithoutRedis` |
| Oversized, malformed, forged and duplicate webhook deliveries | `TestWebhookProtection`; `TestWebhookConfirmation` for duplicates |

## Flow 10 §10.6: Checkout and payment correctness

Every row is mapped to a test. `make load-local` also runs `checkout` and `mixed`
with the `success` payment profile; their gates reject duplicate, unmatched and
unaccounted records under any profile, and each report names the profile and the
scenarios that the payment provider ran.

| Test | Proved by |
| --- | --- |
| Concurrent same-key `POST /api/checkout` and lost response | `TestCheckoutRaces/provisional state commits before Inventory is called and no tx stays open`, `/transient Inventory outage and mid-saga crash recover cleanly with same attempt and payment`; `TestCheckoutCrashRecovery` |
| Same key, different reservation | `TestCheckout/request retries, conflicting keys, and new keys on pending or confirmed orders` |
| Delayed success or duplicate delivery | `TestProviderConfirmation`; `TestWebhookConfirmation`; `TestConfirmationRecovery` |
| Failure before reservation expiry | `TestPaymentFailure/failure before original deadline restores reservation to ACTIVE without stock movement`; `TestPaymentRetry/new key after failure creates new attempt with fresh snapshot while keeping earlier attempt unchanged` |
| Missing callback or timeout | `TestPaymentReconciliation`; `TestPaymentTimeoutAndRaces` |
| Late capture after stock has returned | `TestRefundOutcomes/a capture after the units were sold elsewhere`; `TestLateSuccess` |
| Invalid signature, stale timestamp, replay | `TestWebhookProtection`; `TestWebhookConfirmation` |

## Flows 08–10: operations

"Rehearsal" is a scenario of `deploy/rehearsal/scenarios`, run by
`make rehearse`, not by `make test`. A name in `code` under "On the deployment"
is a file of the [runbook's checklist](runbook.md#11-evidence-checklist).

### Flow 08: Observability and AI ops

| Acceptance exercise | Built and rehearsed locally | On the deployment |
| --- | --- | --- |
| Follow one purchase through payment and notification | `TestPurchaseTrace`; `TestCustomerJourney`; `TestCollectorMapsContainerLogs`, `TestCollectorRedactsBeforeExport`; rehearsal `60-telemetry` | `correlated-logs.md` |
| Replay a keyed reservation and duplicate webhook | `TestReservationMetrics`; `TestCheckoutMetrics` | `replay.md` |
| Overload a hot product | `TestOutcomeCodes`; `TestWaitingRoomMetrics` | `overload.md` |
| Interrupt collection and restore it | `TestCollectorResumesFromSavedOffsets`, `TestCollectorUnavailableReceiverDoesNotBlockOthers`; `TestTelemetryOutage`; rehearsal `60-telemetry` | `collector-outage.md` |
| Import dashboards and exercise an alert | No automated test against SigNoz | `dashboards/`, `alerts.md` |
| Inject Inventory latency and investigate | Rehearsal `70-faults` covers the fault command only | `investigation.md` |

### Flow 09: Deployment

| Acceptance scenario | Built and rehearsed locally | On the deployment |
| --- | --- | --- |
| Bootstrap, then an ordinary release | Rehearsals `10-bootstrap`, `20-rerun` (release by `make bootstrap`) | Runbook §5 |
| Concurrent deploy, missing volume, failed backup, insufficient overlap budget | Lock in `20-rerun`; missing volume and both budgets in `10-bootstrap`. A failed backup stopping a release: **not built** (no deploy command) | Runbook §5 |
| New replica alive but not ready fails verification | `TestReadiness`; bootstrap waits for every replica's `/readyz`. No rehearsal of a release that never becomes ready | Runbook §5 |
| Failed smoke test after partial rollout returns to the previous release | **Not built** (no release smoke test, no rollback) | None |
| Container replacements and host reboot | Rehearsals `40-replace-containers`, `50-restart-node` | `reboot.md` |
| Restore rehearsal | Rehearsal `60-backup-restore` | `restore.md` |
| Public ingress | Rehearsal `60-public-ingress` | `ingress.md` |

### Flow 10: Load, degradation and chaos

§10.6 is above. `make test-load` tests the load scripts, and `make load-local`
(`TestLoadScenarios`) runs every scenario at `small` against a local stack.

| §10.7 fault and §10.8 chaos | Built and rehearsed locally | On the deployment |
| --- | --- | --- |
| Slow Inventory | `TestCheckoutBreakers`, `TestGatewayBreakers`; `TestHeartbeatsDegradeAndRecover`; rehearsal `70-faults` | `degradation.md` |
| Reservation saturation | `TestLoadShedding`; `TestWaitingRoom` | `overload.md` |
| Redis unavailable | `TestServicesStartWithoutRedis`; `TestRateLimitRefillIdleTTLAndRedisRecovery`; rehearsal `40-replace-containers` | Not exercised there |
| RabbitMQ unavailable | `TestRelayBrokerOutage`; `TestNotificationBrokerOutage` | Not exercised there |
| Collector interrupted | `TestTelemetryOutage`; rehearsal `60-telemetry` | `collector-outage.md` |
| Consumer killed mid-flow (G1) | `TestCatalogProjectorFailover`; rehearsal `70-faults` | `consumer-kill.md` |
| Dead-letter inspection and replay | `TestDeadLetters` and the `TestReplay…` tests | `dead-letters.md` |

The [§10.10 submission checklist](flows/10-load-testing-and-evaluation.md#1010-submission-checklist)
needs the deployment throughout and is covered by the runbook's checklist.
