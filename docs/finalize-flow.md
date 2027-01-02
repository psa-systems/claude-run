# `finalize` state machine

`src/native/youtrack.rs::finalize` runs on every path and is the only place external mutations happen (SPEC-3.3.1 through SPEC-3.3.25). This page is the overview a reader can glance at before opening the ~700 lines of Rust; keep it in sync when a `Finalized` variant is added, removed, or routed to a different branch (`scripts/check-claude-md.nu` enforces the variant/node count match).

The diagram separates ordinary happy-path edges (solid) from blocker edges (dashed red) so a WIP PR triage reader can see at a glance which path fired.

```mermaid
flowchart TD
    Start([finalize]) --> QMarker{needs_review<br/>marker present?}

    QMarker -- yes --> NRPush{final_push ok?}
    NRPush -- yes --> NeedsReview([NeedsReview])
    NRPush -- no, checkpoint<br/>push also rejected --> DB_PushRejected([DeliveryBlocked<br/>PushRejected])
    NRPush -- no --> Failed_Push([Failed pr_step=push])

    QMarker -- no --> QNoCode{no_code marker +<br/>claude_result.ok?}
    QNoCode -- yes --> NCPush{final_push ok?}
    NCPush -- yes --> NoCodeChange([NoCodeChange])
    NCPush -- no, checkpoint<br/>push also rejected --> DB_PushRejected
    NCPush -- no --> Failed_Push

    QNoCode -- no --> QOk{claude_result.ok?}

    Start -. split-only attempt,<br/>run ok, no needs_review marker<br/>(finalize_split) .-> QSplit{2+ new pieces,<br/>all fit the timeout?}
    QSplit -- yes --> Split([Split])
    QSplit -- no --> NeedsReview

    QOk -- yes --> QCreatePR{create_pr_with_draft ok?}
    QCreatePR -- yes --> QGate{SPEC-3.3.20 through SPEC-3.3.25<br/>verification gate pass?}
    QGate -- no, non-zero exit<br/>or SPEC-3.3.35<br/>incomplete configuration --> Failed_Verify([Failed pr_step=verify])
    QGate -- yes --> QReview{post-success<br/>review verdict?}
    QReview -- Pass or None<br/>or audit Fail with a<br/>filed follow-up --> QGreen{automerge on and PR<br/>green + mergeable + not behind<br/>base or branch_up_to_date false<br/>within timeout?}
    QGreen -- yes --> CodeReviewMerged([CodeReview merged=true])
    QGreen -- no --> CodeReview([CodeReview])
    QReview -- NoVerdict names<br/>read-only contract --> DB_ReviewWD([DeliveryBlocked<br/>ReviewModifiedWorkdir])
    QReview -- Fail or other<br/>NoVerdict, or audit Fail<br/>with no follow-up filed --> ReviewFailed([ReviewFailed])

    QCreatePR -- no, diverged final push:<br/>conflict pass failed<br/>(SPEC-3.12.5) --> NeedsReview
    QCreatePR -- no, other --> QLoc{work_location?}
    QLoc -- None<br/>clean + no commits --> DB_NoCommits([DeliveryBlocked<br/>NoCommitsAhead])
    QLoc -- RemoteBranch --> Failed_PrCreate([Failed pr_step=pr_create])
    QLoc -- Preserved or<br/>UncommittedChanges --> Failed_Push

    QOk -- no --> QTimeout{claude_result.timed_out?}
    QTimeout -- yes --> QSalvage{salvage_timeout_work<br/>result?}
    QSalvage -- nothing_to_salvage<br/>+ no PR --> DB_Timeout([DeliveryBlocked<br/>TimeoutNothingMergeable])
    QSalvage -- commits or<br/>salvaged PR --> TimedOut([TimedOut])

    QTimeout -- no --> Failed_Crash([Failed pr_step=None])

    classDef terminal fill:#1c3d5a,color:#fff,stroke:#1c3d5a
    classDef blocker fill:#4a1c1c,color:#fff,stroke:#d94f4f,stroke-width:3px,stroke-dasharray:5 5
    class NeedsReview,NoCodeChange,Split,CodeReview,CodeReviewMerged,ReviewFailed,TimedOut,Failed_Push,Failed_Verify,Failed_PrCreate,Failed_Crash terminal
    class DB_PushRejected,DB_ReviewWD,DB_NoCommits,DB_Timeout blocker
```

## Terminal states

Each terminal variant in [`Finalized`](../src/native/youtrack.rs):

- `NeedsReview`: the agent parked the job (left `.claude-run-needs-review`), OR the final push found the remote branch diverged, the local merge conflicted, and the bounded conflict-resolution pass (SPEC-3.12.5, `CliBackend::with_conflict_resolver`) either failed or left the merge unresolved, so the merge was aborted and the issue is parked for a human decision rather than routed through the generic push/PR-create failure path. The comment names the conflicting files and both SHAs, and names the one action the human must take, resolve the conflict by hand or re-queue the issue (SPEC-3.12.7). No PR in the conflict case. AI Agent = `states.needs_review`.
- `NoCodeChange`: a successful run deliberately produced no commits and left `.claude-run-no-code-change`. No PR. AI Agent = `states.no_code_label()`.
- `Split { pieces }`: a split-only attempt (an issue whose `Estimation` exceeds the session timeout, SPEC-3.12.8) ran to a result and `finalize_split` found two or more pieces, all fitting the timeout, among the issue's children that did not exist before the attempt. No PR. The runner set the issue's `Type` to `Story` and `AI Agent` to `states.queued` on each piece. AI Agent on the issue = `states.no_code_label()`. A split with under two pieces, or a piece over the timeout, returns `NeedsReview` from `finalize_split` instead, with `Needs-Info` and a comment naming the cause. A split attempt whose run failed, timed out or left the needs-review marker takes the ordinary paths above.
- `CodeReview { pr_url, pr_number, head_branch, merged }`: success. PR opened and promoted to ready. AI Agent = `states.code_review`. `merged` is `true` (outcome `Merged`) when automerge is enabled and the one bounded status read after promotion found the PR green and mergeable, and either not behind base or behind base with `automerge.branch_up_to_date` resolving to `false` for it (see [Branch up-to-date setting](conventions/merge.md#branch-up-to-date-setting)), so finalize merged it in the same tick; `process_job` then marks its `agent_pull_requests` row `merged`. Either way, `process_job` also marks the row `ready`: the run's own completion criteria are met, so a `ready` PR is still evaluated for automerge by the reconciler and the Action-Run webhook decision path (behind-base branch updates and status comments continue exactly as for any other open PR) rather than being left untouched for a human to merge.
- `Failed { cause, pr_step, requeued }`: a hard failure in the agent's own run or in finalize's post-agent push/PR-create/verify path. AI Agent = `states.failed` (or `states.queued` when `requeued`). `pr_step=verify` covers both an ordinary non-zero exit from the action's resolved check command and a SPEC-3.3.35 incomplete configuration (the command could not start, or a `*_env` key names an unset variable): either way the PR stays a draft, the cause is logged at `error`, recorded as a run event, and posted on the PR and the tracker comment (`run_verification_gate`, `gate_failure_comment` in [`src/native/youtrack.rs`](../src/native/youtrack.rs)). A disabled check command (SPEC-3.3.34, neither the action's `*_env` key nor its default variable set) is not a gate failure: the gate runs nothing, logs at `info`, and the attempt can still succeed.
- `RepeatedFailure { cause, pr_step, previous_attempt }`: a push or PR-create failure whose path (`push` or `pr_create`), redacted cause text and tip commit all equal the previous attempt's recorded failure (SPEC-3.12.11, `attempt_failures`). It is checked before the re-queue decision, so it applies with or without a recorded PR and at any attempt count. AI Agent = `states.needs_review` when still Working, left untouched otherwise. The comment names both attempts, the cause, the tip SHA and the one action. Any difference in path, cause or tip, or no record for the immediately previous attempt, is not a repeat and takes the `Failed` branch above.
- `TimedOut { pr_number, head_branch }`: the agent hit its wall-clock limit and some work was salvaged as a draft PR. AI Agent = `states.needs_review` when still Working, left untouched otherwise.
- `ReviewFailed { pr_url, pr_number, head_branch, requeued }`: the post-success review session gave a `Fail` verdict, or a `NoVerdict` that is NOT the read-only-contract case (a timeout or missing marker that survived the SPEC-3.12.10 retry without ever naming a workdir modification). PR stays a draft. An audit action's `Fail` does not land here when its follow-up issue is filed: it takes the `CodeReview` path with the PR promoted and the follow-up key named in the comment (docs/conventions/claude-runtime.md). It lands here only when it is itself a follow-up (the summary-prefix loop guard) or when filing the follow-up failed, and then it parks at `states.needs_review` regardless of the attempt count when filing failed. AI Agent = `states.queued` below the attempt cap, `states.needs_review` at it. The comment names exactly one action matching `requeued`: that the issue is being re-queued for another attempt, or that it is parked at the attempt cap for a human decision (SPEC-3.12.7); per the SPEC-3.12.1 through SPEC-3.12.10 table neither case is tagged Needs-Info.
- `DeliveryBlocked { reason, pr_url, pr_number, head_branch }`: the runner itself detected a reason the run cannot deliver a mergeable PR. One variant per reason:
  - `TimeoutNothingMergeable`: timeout with `salvage.nothing_to_salvage && salvage.pr.is_none()`.
  - `PushRejected`: a rejected checkpoint push followed by a failing final push.
  - `ReviewModifiedWorkdir`: a `NoVerdict` whose cause names the "read-only by contract" invariant. By the time `finalize` sees this, the review has already been retried once (SPEC-3.12.10, `run_review_session_with_retry` in `src/native/youtrack.rs`, called before `finalize`): a first session that modifies the workdir has its changes discarded (`discard_review_changes`) and a fresh session runs; this reason fires only when that retry also gave no verdict (another modification, a timeout, or no marker), and the cause then names both sessions' findings.
  - `NoCommitsAhead`: `create_pr_with_draft` failed with `work_location == WorkLocation::None`.
  - `CiFixCeiling`: driven by the CI-failure webhook path (`src/web/webhooks.rs`), not `finalize` itself. Included here for a complete inventory of the terminal states a run can reach, including the webhook-driven ones. Its two `Needs Review` writes (the loop-breaker that stops a repeated failure, and the hard-cap park) both name the one action and write `mint.needs_info_tag` (default `Needs-Info`), matching the SPEC-3.12.4 "CI remediation ceiling reached" row.
    AI Agent = `states.delivery_blocked_label()` (falls back to `states.needs_review` when `delivery_blocked` is unset).

## Guards threaded through `finalize`

- `checkpoint_push_rejected`: when a periodic checkpoint-push watcher's own push was rejected (typically by a pre-push hook), finalize notes the rejection in whichever outcome comment it produces AND, on the `needs_review` and `no_code` branches, promotes a subsequent final-push failure to `DeliveryBlocked::PushRejected` rather than generic `Failed`.
- `resume_pr_url`: drives a resume onto an open PR. In the `create_pr_with_draft` error arm, a push/PR-create failure with a resume URL below the attempt cap re-queues to `states.queued` instead of parking at `states.failed`. An exact repeat of the previous attempt's failure parks at `states.needs_review` instead (`RepeatedFailure`).
- Human-override preservation: the timeout path reads AI Agent before writing and leaves it untouched when a human has advanced it off Working (set Done, Code Review, ...). The delivery-blocked path on the same branch preserves this guard.
- `review`: not computed by `finalize` itself. Its caller runs `run_review_session_with_retry` (SPEC-3.12.10) before calling `finalize`, so a single workdir-modifying review never reaches this state machine as-is; `finalize` only ever sees the retry's own final verdict.
- Bounded conflict-resolution pass (SPEC-3.12.5): when the final push's local merge of a diverged `origin/<branch>` conflicts, `CliBackend::merge_remote_branch` dispatches one `claude` pass (`FinalPushConflictResolver` in `src/native/youtrack.rs`) in the same clone before falling back to aborting the merge. The pass is capped at one attempt per `create_pr_with_draft` call (`CliBackend::conflict_resolve_spent`); a second divergence in the same call, or a failed pass, aborts the merge exactly as it would with no resolver configured. On a claimed success, the resolver's own SPEC-3.3.20 through SPEC-3.3.25 verification gate run and the caller's independent re-check that no conflict markers remain gate whether the push proceeds; a failure surfaces as `Error::ConflictResolutionFailed` rather than the generic divergence error, which `finalize` routes to `NeedsReview` above instead of the `QLoc` branch.

## See also

- SPEC-3.3.1 through SPEC-3.3.25, SPEC-3.3.32 through SPEC-3.3.37, SPEC-3.12.1 through SPEC-3.12.10 in [docs/specification.md](specification.md).
- [docs/conventions/](conventions/) for the `CLAUDE-*` convention indices the enum call sites cite.
- `finalized_outcomes_cover_every_spec_3_12_row` (`src/native/youtrack.rs` tests) exhaustively matches every `Finalized` variant, including every `DeliveryBlockedReason`, against its SPEC-3.12.4 table row; adding a variant without a row fails to compile.
