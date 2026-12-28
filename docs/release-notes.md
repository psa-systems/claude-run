# Example action: weekly release notes as a blog post or a newsletter edition

`actions/examples/release-notes.yml` turns the week's releases into one draft for customers. On Mondays from 09:00 UTC it reads the releases published in the last 7 days in the repos you list, through the Forgejo API (with the token fj already holds for your forge), and has Claude write one customer-facing draft from them. `RELEASE_NOTES_TARGET` picks where the draft goes:

- `storefront-blog` (the default): an AI-drafted post on the storefront blog, created with `POST <BLOG_URL>/api/v1/content`. A person reviews and publishes it there; the newsletter email then comes from the blog, not from this action (see [The email](#the-email)).
- `newsletter`: a draft edition straight into a newsletter system, created with `POST <NEWSLETTER_URL>/api/v1/editions`. This is the earlier behavior, kept for [rollback](#rollback).

Either way it only creates a draft: it never publishes, sends or schedules. A week without releases runs nothing; a week with nothing customer-facing creates no draft.

It is an example, so a new install does not get it: `actions/examples/` is not seeded.

## Setup

Everything is done in the web UI; the deployment needs no change.

### The blog target

1. On the blog host (for example `https://blog.psa.systems`, or `https://blog.a8n.systems` on staging), a super admin creates a storefront API token under **Account**, **API tokens**. A token made on the blog host is bound to the blog site with scope `content`, which can create draft posts.
2. On claude-run's **Secrets** page, store the token as `storefront-blog-token`. It is never written to an issue, the action file or a log.
3. **New action**, raw YAML (`/actions/new/raw`): paste the example and replace the placeholders in its `env` block, with `RELEASE_NOTES_TARGET: storefront-blog` and `BLOG_URL` set to the blog host's base URL.

### The newsletter target

1. In your newsletter system, require approval before a draft can be sent, if it can, so nothing goes out unreviewed.
2. Create an API token that can create drafts, and store it on the **Secrets** page as `newsletter-api-token`.
3. Paste the example as above, with `RELEASE_NOTES_TARGET: newsletter`, `NEWSLETTER_URL` and `NEWSLETTER_LIST`. The post step expects an API that takes `{"list", "subject", "preview_text", "body_md"}` with a bearer token and answers `201`; change that step for another newsletter system.

### Both secrets must exist

The `secrets` block names both `storefront-blog-token` and `newsletter-api-token`, and an unknown secret name stops the run before anything is gathered, which shows on the action page's Events card and `/logs` as a `pre-run` error naming the secret, not as a failed run ([actions/SCHEMA.md](../actions/SCHEMA.md#env-and-secrets-maps-optional-kind-scripted-only)). Store both, or delete the line of the target you do not use from `secrets`.

### Settings

Until the settings the chosen target needs are yours and its token is stored, each check stops with a message naming what is left. Settings of the other target are not checked. An unknown `RELEASE_NOTES_TARGET` stops the check too.

| Variable               | Value                                                                                 |
| ---------------------- | ------------------------------------------------------------------------------------- |
| `FORGE_HOST`           | your Forgejo host; fj must hold a token for it                                        |
| `RELEASE_SOURCES`      | one `owner/repo = Product` per line (a JSON list of `{"repo", "product"}` also works) |
| `PRODUCT_NOTES`        | one line per product: what it is, as a customer sees it                               |
| `SENDER_NAME`          | your company's name, as customers know it                                             |
| `RELEASE_NOTES_TARGET` | `storefront-blog` or `newsletter`                                                     |
| `BLOG_URL`             | the blog host's base URL, for the blog target                                         |
| `BLOG_CONTENT_TYPE`    | the slug of the blog's content type for posts; `article` unless yours differs         |
| `NEWSLETTER_URL`       | your newsletter system's base URL, for the newsletter target                          |
| `NEWSLETTER_LIST`      | the list to draft into, for the newsletter target                                     |
| `DRAFT_ANY_DAY`        | `"true"` to draft outside Mondays from 09:00 UTC, for a test; otherwise `"false"`     |

Then trigger it once from the action's page and read the draft.

## The blog post

The post step first looks up the content type with `GET <BLOG_URL>/api/v1/content-types` (same token) and picks the one whose `slug` is `BLOG_CONTENT_TYPE`. A blog without it creates nothing, and the run fails with ``no draft: the blog has no `article` content type``. Then it creates the post with `POST <BLOG_URL>/api/v1/content`:

| Field             | Value                                                                                                                       |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `content_type_id` | the id found above                                                                                                          |
| `title`           | the most useful change, under 70 characters                                                                                 |
| `slug`            | `release-notes-<ISO week, lowercase>`, for example `release-notes-2026-w50`                                                 |
| `summary`         | one sentence under 200 characters; the text of the email and landing page                                                   |
| `data`            | `{"body": <HTML>}`: `h2`, `p`, `ul`, `li`, `strong` and `em` only, under 300 words, no `h1`, since the blog shows the title |
| `newsletter`      | `true`: "Send to newsletter subscribers" is on                                                                              |
| `provenance`      | `"ai"`                                                                                                                      |
| `provenance_note` | `release-notes action, week <ISO week>`                                                                                     |
| `tags`            | `[{"slug": "announcement", "name": "Announcement"}]`                                                                        |

No `status` is sent, so the post lands as a draft. The run log prints `draft post <id> created: <BLOG_URL>/manage/posts/<id> (<title>)`. The token is sent only in the `Authorization` header and never printed.

### The Announcement tag needs a storefront change

A blog-host token is `content`-scoped, and the storefront today takes tags on create only as existing term ids. Taking `tags` by `{slug, name}` on create is a storefront change that is not merged yet. Until it is, the action still sends `tags`; check that the storefront accepts it before turning the blog target on, since a create it refuses fails the run.

## Review on the blog

An AI-drafted post cannot reach `published` until a signed-in person confirms review in the blog admin; any earlier attempt is refused. Open the URL from the run log, check the wording and that the changes are live on production (a release is not always deployed when the draft is written), confirm the review and publish. Keep "Send to newsletter subscribers" on.

## The email

With the blog target, this action drafts no newsletter edition. Once the post is published, it is listed in the blog's newsletter feed, and the email is drafted from there: Mirzam's own feed module watching that feed (PSA does this), or the [blog-newsletter](blog-newsletter.md) example. That email waits for its own approval in the newsletter system.

## Rollback

Set `RELEASE_NOTES_TARGET` to `newsletter` on the action's **Environment** card and save. The next run drafts an edition into `NEWSLETTER_URL` as before, with `newsletter-api-token`. The marker of the blog host stays, so switching back later picks up where the blog left off.

## Changing the repos or any other setting

Open the action, **Edit**: the **Environment** card at the top lists every `env` value, a long one in a box. Change `RELEASE_SOURCES` (add or remove a line) or any other value and **Save environment**; only those values change in the file, and the next run uses them. Adding or removing a setting is still a YAML edit, below the card.

## When it runs

The cron line makes the action due at Monday 09:00 UTC, but a Monday with no releases starts no run, so the action stays due and is checked every `regather_interval` (default 60s). So that it does not draft when the first release of the week appears, the example's `input.command` also gates on the time: on Mondays from 09:00 UTC it reads the releases, and at any other time it yields no job and makes no API call. A Monday the instance was down carries over to the next one.

To draft at another time, for a test, set `DRAFT_ANY_DAY` to `"true"` in the action's `env` block, trigger it, and set it back. Mind the one draft per week below.

## Rotating the token

Replace the secret on the Secrets page; the next run uses it, with no restart.

To try it against another site without touching the stored action, run a copy of the file with its `env` values changed and `secrets` pointing at a secret for that site:

```nushell
docker compose exec --user appuser claude-bot claude-run run /tmp/release-notes.yml
```

## One draft per week

Each ISO week is one job (`dedup_key: week`) with `max_attempts_per_key: 1`, so a second trigger in the same week does nothing, a failure included. To redraft a week, reset it and trigger again:

```nushell
docker compose exec --user appuser claude-bot claude-run action reset-attempts release-notes 2026-W44
```

On the blog, the slug `release-notes-<week>` is unique per site and content type. When the blog answers a conflict (`409`, or an error naming a duplicate or unique slug), the week counts as already drafted: the run logs `already drafted for <week>`, moves the marker and does not fail. To redraft a week on the blog, delete or rename its post there first.

## A failed week carries over

The input looks back 7 days, or to the last draft or skip for the target's site if that is earlier. The post step records that time in `$CLAUDE_RUN_DATA_DIR/release-notes/<host>.last-draft`, where `<host>` is the host of `BLOG_URL` or `NEWSLETTER_URL`, so a week that failed leaves its releases for the next draft. Any other refusal from the blog (for example `422`) fails the run and leaves the marker. The file is per site, so a run against staging does not move production's window.

## Products

Each repo in `RELEASE_SOURCES` carries the product customers know it as, and the draft has one section per product. Repos sharing a product, such as a UI and a server, are written as one: a change is described once however many repos it touched, and a server change with no visible effect is dropped.

## What the draft leaves out

The prompt keeps only what a subscribed customer would notice and care about. It leaves out internal work, consent and mailing mechanics, signup promotion, fixes that make readers doubt past behavior, and anything the changelog does not show from a customer's side. One or two items is a normal draft.
