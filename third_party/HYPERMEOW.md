# hypermeow instead of whatsmeow

This branch builds the bridge on [hypermeow](https://github.com/polymorfa/hypermeow), a whatsmeow
fork. It is an option, not the plan: the recommendation of 2026-12-21 is **not to switch**. The call
bridge doesn't need it, as meowcaller works on whatsmeow.

## Why not

- **No difference you would notice.** Measured on Postgres 17 with the bridge's pool limits and three
  logins, without a network (medians):

  | | whatsmeow | hypermeow |
  |---|---|---|
  | send to a group of 8 members | 10 ms, 54 queries | 1.3 ms, 5 queries |
  | send to a group of 128 members | 125–149 ms, 774 queries | 6.6 ms, 10 queries |
  | send to a group of 256 members | 255–300 ms, 1542 queries | 13 ms, 11 queries |
  | receive a direct message | 1.9 ms | 1.9 ms |
  | receive a group message | 0.9–1.1 ms | 1.1–1.2 ms |
  | idle memory, startup | 5.9 MB, 11 ms | 5.8 MB, 11 ms |

- **It is not a drop-in replacement.** The bridge compiles, but see [our changes](#our-changes).
- **It lags.** One maintainer, no releases (every version tag is retracted), and 32 whatsmeow commits
  behind what bridge v0.2612.0 needs. Every bridge release means a merge by hand.

Reconsider if sending to groups of several hundred members becomes slow, if a feature we want exists
only there, or if hypermeow fixes [#82](https://github.com/polymorfa/hypermeow/issues/82) and merges
whatsmeow within days for a few bridge releases in a row.

## How it is wired

`third_party/hypermeow` is hypermeow with the missing whatsmeow commits merged in and the module path set
back to `go.mau.fi/whatsmeow`. `hypermeow.lock` records both commits. One line in `go.mod` selects it:

```
replace go.mau.fi/whatsmeow => ./third_party/hypermeow
```

So no bridge file changes its imports, upstream bridge merges stay clean, and `third_party/meowcaller`
follows without an edit. Rewriting the imports to `github.com/polymorfa/hypermeow` instead works too
(`whatsmeow-path.sh <dir> hypermeow`, and `whatsmeow` to go back), but it touches 48 bridge files on every
merge. Plain upstream hypermeow through `replace` doesn't compile with v0.2612.0.

## Our changes

All are marked `homestacks:` in `third_party/hypermeow`, except the calls to `UnwrapMessageFully` in `send.go`.

| File | Change | Without it |
|---|---|---|
| `types/events/events.go`, `send.go` | `UnwrapRaw` leaves associated child and group status wrappers in place, as whatsmeow does | HD versions of photos and videos are silently dropped |
| `store/sqlstore/store.go` | prefix ranges compare bytes on Postgres | on a database not in the `C` locale, sessions are neither deleted nor moved to the LID, and messages from those contacts can't be decrypted |
| `client.go` | incoming queue of 2048 instead of 256 | a full queue drops the connection, for example while catching up after downtime |
| `cache.go` | 1024 cached groups instead of 8 | extra requests to WhatsApp when sending to more than 8 groups |

Known differences left alone:

- A message from a phone number without a known LID makes hypermeow ask WhatsApp for the LID. If that
  fails, it asks the sender to retry, where whatsmeow decrypts with the phone number's session.
- When the incoming queue is full, hypermeow reconnects. whatsmeow continues with messages out of order.
- Status sessions are stored under separate addresses, which whatsmeow doesn't look up after a rollback.

## Switching

Back up the database first. No configuration changes. At startup `pkg/hypermeowdb` moves the whatsmeow v16
schema to hypermeow's numbering and hypermeow upgrades it to v22, all without changing existing data.
A database that already failed at `v18->v19` is repaired the same way. The bridge refuses to start on a
schema it doesn't recognise.

## Going back

whatsmeow opens a v22 database as it is, because the compat version is unchanged, but it would then skip its
own future v17–v22 upgrades. So roll back properly:

1. Stop the bridge and back up the database.
2. `psql --single-transaction -v ON_ERROR_STOP=1 "$DB" < pkg/hypermeowdb/rollback.sql` (Postgres only)
3. Start the previous image, or remove the `replace`, `pkg/hypermeowdb`, its hook in `connector.go` and
   `pkg/connector/hypermeow_test.go`, then run `go mod tidy`.

Messages received while on hypermeow stay readable: sessions and sender keys are stored in the same format.

## Keeping up

`TestHypermeowMatchesWhatsmeowPin` fails when a bridge merge moves the whatsmeow version in `go.mod`, so
`upstream-sync` stops instead of shipping an old library. Then:

```sh
third_party/sync-hypermeow.sh start <hypermeow-commit> <whatsmeow-commit>  # merges; resolve conflicts
third_party/sync-hypermeow.sh finish                                       # tests and copies back
go test -tags goolm ./...
```

Edits made directly in `third_party/hypermeow` survive this. The first merge, of 32 commits, conflicted in 9
files, mostly `send.go`, `message.go` and `client.go`. If whatsmeow adds a schema version, extend
`pkg/hypermeowdb` too: its v17 will collide with hypermeow's numbering again.

## Checking the migration

`hypermeow-check/run.sh` runs the upgrade, both directions of messages between the libraries, and the
rollback on a throwaway Postgres with synthetic data. Run it for both locales:

```sh
docker run -d --name pg -p 127.0.0.1:55432:5432 -e POSTGRES_USER=test -e POSTGRES_PASSWORD=test postgres:17
for l in C en_US.utf8; do
  LOCALE=$l third_party/hypermeow-check/run.sh postgres://test:test@127.0.0.1:55432 'docker exec -i pg psql -U test'
done
```
