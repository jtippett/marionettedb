# Project commands. Run `just --list` to see them all.

# Interactive release: pick patch/minor/major, roll the CHANGELOG, tag & push.
release:
    elixir scripts/release.exs

# Start the MariaDB server the tests need (Docker, 127.0.0.1:3307).
db:
    test/support/db.sh

# Run the test suite.
test: db
    mix test

# Format.
fmt:
    mix format

# The throwaway server and tour in examples/quickstart.
quickstart:
    examples/quickstart/server.sh
    elixir examples/quickstart/quickstart.exs
