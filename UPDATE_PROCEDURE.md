# Update & release procedure

## Bumping MyXQL

MyXQL is pinned to an exact version in `mix.exs` because the MariaDB adapter
uses `MyXQL.Client`, which is not a documented interface. To move the pin:

```sh
# edit {:myxql, "x.y.z"} in mix.exs
mix deps.update myxql
just test
```

Only `lib/marionettedb/adapter/mariadb/conn.ex` touches `MyXQL.Client`; read
MyXQL's changes to `client.ex` and `protocol/` before trusting a green run.

## Bumping MariaDB

The server version is named in `test/support/db.sh` and
`examples/quickstart/server.sh`. The isolation and limit behaviour the library
relies on was established by experiment on 12.3 (see `spike/RESULTS.md`), so a
new server version needs the full suite, the fuzz run and the spike's isolation
script, not only a green `mix test`.

## Cutting a release

1. **Bump version + roll the CHANGELOG.**

   ```sh
   just release        # or: elixir scripts/release.exs
   ```

   Picks patch/minor/major, edits `@version` in `mix.exs`, folds the CHANGELOG
   `[Unreleased]` section, then commits, tags `vX.Y.Z`, and pushes, which
   triggers `.github/workflows/release.yml`.

2. **Wait for the `test` + `release` jobs.** The tests run against a real
   MariaDB in Docker; the `release` job then creates the GitHub release.

3. **The `publish` job is gated by the `hex` environment.** Approve the
   deployment in the Actions tab when you're ready. This is the irreversible
   outward step: it runs `mix hex.publish`.

## Requirements (one-time)

- A `hex` GitHub **environment** with a required reviewer (gates the publish),
  limited to `v*` tags.
- A `HEX_API_KEY` secret on that environment with publish rights.
