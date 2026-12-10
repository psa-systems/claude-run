# Specification

## The specification is normative

`docs/specification.md` states what claude-run must do, and code that disagrees with it is a defect. Requirements that code relies on carry a `SPEC-<chapter>.<section>.<n>` identifier (for example `SPEC-3.3.8`): `<chapter>.<section>` is the number of the `###` heading the requirement sits under. A comment on code that implements or enforces one cites it, and a change to behavior a requirement covers updates the specification in the same PR. A comment in an SQL migration keeps the numbering in force when the migration was written, because editing an applied migration changes its checksum.

## Every attempt with commits ends with a pushed branch

`SPEC-3.3.8` through `SPEC-3.3.19`: on every finalize path, success or not, an attempt's commits are pushed to a branch on the forge before the run is recorded finished. A failed push is a failure, never a success.

## The `specification` branch flow

`docs/specification.md` section 11.2 (`SPEC-11.2.1` through `SPEC-11.2.9`) is this repository's form of the shared `common` standard on specification changes (`PSTD-1.1.4` through `PSTD-1.1.14`). A requirement is decided by a person first, on the long-lived `specification` branch, and merged to `main` before any implementing change starts. A commit on `specification` changes only `docs/specification.md` and `docs/standards.md`; the branch is protected so only a person can push to it, open a pull request from it, or merge one, and no workflow of this repository triggers on a push to it.

A pull request to `main` runs `.forgejo/workflows/check.yml`'s `specification` and `spelling` jobs (calling the shared `check-specification` and `check-spelling` actions) and its `secrets` job. The workflow also triggers on the `edited`, `labeled` and `unlabeled` activity types (`PSTD-1.1.14`); on such a run only `specification` runs and every other job is skipped, so a title or label correction re-evaluates the scope check. For a pull request whose head branch is `specification`, every other job in that workflow (`changes`, `claude-md`, `check`) is skipped rather than run, so the workflow still posts a status for each required check.

## Agents never edit the specification

`SPEC-11.2.1` (a specification change is made only on the `specification` branch) and `SPEC-11.2.9` (an implementing issue is filed only after its ids are on `main`; a missing or wrong requirement stops the work, edits neither document, and is reported to a person) bind every runner agent, not only the person who edits `docs/specification.md` or `docs/standards.md` directly. `common/docs/profile-standards.md` chapter 1 restates the same rule as `PSTD-1.1.5` and `PSTD-1.1.12` (`SPEC-12.1.1` adopts that chapter).

A runner agent never edits `docs/specification.md`, `docs/standards.md`, or any other profile specification document in a job's clone, whatever the triggering issue asks for. An issue whose acceptance criteria call for a new or renumbered specification id names a missing or wrong requirement: the agent stops short of filing a follow-up for it, edits neither document, and records the gap in a comment on the triggering issue so a person can decide it on the `specification` branch first. This closes the path a prior incident took: an engineering run filed a deferred-item follow-up whose acceptance criteria required new specification ids, and the queued follow-up then edited `docs/specification.md` directly, which the `check-specification` job correctly rejected. The built-in engineering prompts (`default_youtrack_prompt` and `default_youtrack_prompt_tracker_free` in `src/native/youtrack.rs`) and the bot agent memory (`deploy/bot-CLAUDE.md`) both state this rule, so it reaches every repository the runner works, not only this one.

To read a requirement, or to check whether a specification id exists, an agent reads the document on the default branch of `origin`, not its working tree, which is branched from the develop branch and can lag it: `git fetch origin`, then `git show origin/main:docs/specification.md`. The same applies to `docs/standards.md`, `docs/profile-specification.md` and `docs/profile-standards.md`; a profile document may instead live in the `common` submodule (`git -C common fetch origin`, then `git -C common show origin/main:docs/<file>`). An id present on `origin/main` exists even when the agent's checkout lacks it, so the agent stops only when the id is absent from `origin/main`.
