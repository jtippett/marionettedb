# Drops leftovers of interrupted runs from the first 100 benchmark databases.
import Bench
start()

for {ctx, db} <- tenants(100) do
  {:ok, _} = MarionetteDB.query(db, ctx, "DROP TABLE IF EXISTS junk")
end

IO.puts("clean")
