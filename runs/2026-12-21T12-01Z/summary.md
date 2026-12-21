# Drips Stellar Wave 11 — snapshot

**Run at (UTC):** 2026-12-21T12:01:34+00:00  
**Window:** 2026-11-18T14:00:35.145Z → 2026-11-25T14:00:55.830Z  
**Status:** ended  **Budget:** $75,000  
**In window now?** NO

## Points (Σ points × pointsMultiplier per issue)

- Open issues: 6,925,300 pts across 35,316 issues
- Closed in Wave 11: 1,970,500 pts across 9,940 rewarded issues
- **Max total:** 8,895,800   **Scored:** 1,970,500   **Remaining claimable:** 6,925,300
- Closed but paid below full value: 0

## Distribution

| Complexity | Base | Open | Share | Multipliers | Contribution |
|:--|--:|--:|--:|---|--:|
| small | 100 | 2,747 | 7.78% | ×1=2257, ×2=429, ×4=61 | 335,900 |
| medium | 150 | 1,363 | 3.86% | ×1=1280, ×2=58, ×4=25 | 224,400 |
| large | 200 | 31,206 | 88.36% | ×1=30755, ×2=367, ×4=84 | 6,365,000 |

## New issues since last run: 281

| Repo | Title | Complexity | Total pts |
|---|---|:--:|--:|
| `TrusTrove/TrusTrove-contract` | pool: _burn writes a zero LPShares entry instead of removing it | small | 100 |
| `TrusTrove/TrusTrove-contract` | pool: handle_default leaves the FundedInvoiceBuyer entry behind and adds the los | small | 100 |
| `TrusTrove/TrusTrove-contract` | contracts: pause does not cover invoice.cancel or pool.backfill_cumulative_funde | small | 100 |
| `TrusTrove/TrusTrove-contract` | invoice: CreatedAtIndexEntry key truncates the u64 invoice counter to u32 | small | 100 |
| `TrusTrove/TrusTrove-contract` | pool: replace unchecked deposits - funded subtractions with typed errors | small | 100 |
| `TrusTrove/TrusTrove-contract` | pool: deposit amounts above i128::MAX wrap when cast for the token transfer | small | 100 |
| `TrusTrove/TrusTrove-contract` | invoice: an expired attestation blocks listing forever because it can never be r | small | 100 |
| `TrusTrove/TrusTrove-contract` | invoice: set_default_grace_seconds has no upper bound and can disable defaults | small | 100 |
| `TrusTrove/TrusTrove-app` | feat(web): explain why an invoice cannot be listed or funded yet | small | 100 |
| `TrusTrove/TrusTrove-contract` | pool_factory: instance TTL is never extended and the asset registry grows in ins | small | 100 |
| `TrusTrove/TrusTrove-app` | feat(web): pick the invoice funding asset from the contract's supported assets | small | 100 |
| `TrusTrove/TrusTrove-app` | docs: document how contract events map to indexer handlers and webhook types | small | 100 |
| `TrusTrove/TrusTrove-contract` | escrow: the admin key cannot be rotated (transfer_ownership missing, event unuse | small | 100 |
| `TrusTrove/TrusTrove-app` | feat(cli): add invoice get and events commands | small | 100 |
| `TrusTrove/TrusTrove-contract` | registry: transfer_admin and transfer_ownership skip the propose/accept delay | small | 100 |
| `TrusTrove/TrusTrove-contract` | pause: ContractPaused uses error code #1, the same code as AlreadyInitialized in | small | 100 |
| `TrusTrove/TrusTrove-app` | feat(cli): add webhook create, list, delete and rotate-secret commands | small | 100 |
| `TrusTrove/TrusTrove-contract` | escrow: release_after_timeout sends principal to the pool without updating pool  | small | 100 |
| `TrusTrove/TrusTrove-app` | feat(cli): add trusttrove auth login to get a JWT | small | 100 |
| `TrusTrove/TrusTrove-contract` | escrow: final release_to_pool panics on invoices whose history was written befor | small | 100 |

## Top contributors (Wave 11)

| # | Contributor | Points | Issues |
|--:|---|--:|--:|
| 1 | dreamgene-netizen | 7,000 | 35 |
| 2 | adelekevictor12 | 6,400 | 32 |
| 3 | daniel6yi8-gif | 6,200 | 31 |
| 4 | imagene-gene | 6,200 | 31 |
| 5 | precious-hub19 | 6,200 | 31 |
| 6 | esthercodes9 | 5,600 | 28 |
| 7 | favournuhu | 5,600 | 28 |
| 8 | meetestherpeter | 5,600 | 28 |
| 9 | mercyyaks80 | 5,600 | 28 |
| 10 | Onomebello | 5,600 | 28 |
| 11 | praise-d-dev | 5,600 | 28 |
| 12 | quartune | 5,600 | 28 |
| 13 | rejoicetukura-blip | 5,600 | 28 |
| 14 | titilope12 | 5,600 | 28 |
| 15 | vincentpeter0041-art | 5,600 | 28 |
| 16 | wanda8028379 | 5,600 | 28 |
| 17 | rudeus112266 | 5,400 | 27 |
| 18 | talktokyleallan-sudo-blessing | 5,400 | 27 |
| 19 | blesship | 5,200 | 26 |
| 20 | chiprime | 5,200 | 26 |

## Data quality

Closed-in-wave basis used: **resolved** (requested: auto)

| Definition | Issues | Rewarded | Points scored | Total points |
|:--|--:|--:|--:|--:|
| resolved | 9,942 | 9,940 | 1,970,500 | 1,970,500 |
| closed | 309 | 306 | 55,650 | 55,650 |
| completed | 458 | 458 | 85,500 | 85,500 |

resolvedInWave values seen: [("{'id': 'd77cf445-68e1-4f24-b4b2-6c0f1759c2ef', 'waveProgramId': 'fdc01c95-806f-4", 48073), ("{'id': '36ee4785-3a2c-4cde-a893-25fa48f0931e', 'waveProgramId': 'fdc01c95-806f-4", 9942), ("{'id': '4927b67c-6bfc-4bad-8cee-bf29702b16ee', 'waveProgramId': 'fdc01c95-806f-4", 398), ("{'id': '25c87af5-ed75-4a77-a932-f7f135d52881', 'waveProgramId': 'fdc01c95-806f-4", 224), ("{'id': 'd2b15ecf-e1f6-4999-a671-39c660d8c846', 'waveProgramId': 'fdc01c95-806f-4", 117), ("{'id': '0ce1fc63-8654-4cab-8ae2-6f4e785fc5ce', 'waveProgramId': 'fdc01c95-806f-4", 81)]

- prReview: {'prsReferenced': 175, 'fetchedThisRun': 48, 'pending': 0, 'skipped': None, 'rateRemaining': 4999}
- paginationCursorPages: 599
- openFetched: 35316
- openReportedTotal: 35327
- openDuplicatesRemoved: 0
- closedScanned: 60000
- closedPagesScanned: 600
- closedScanStoppedEarly: False
- enrollments: 969
- countsStale: False
- ⚠ open issues: fetched 35316 but API reported 35327
- ⚠ closed scan hit the page limit; closed-in-wave totals may be incomplete
- ⚠ 5 rewarded issues (1,000 pts) have no assignee and are excluded from contributor tables
- ⚠ scored points differ by definition of "closed in wave": resolved=1,970,500, closed=55,650, completed=85,500; using resolved