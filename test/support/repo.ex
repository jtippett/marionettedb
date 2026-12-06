defmodule VirtualDB.TestRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :virtualdb, adapter: Ecto.Adapters.MyXQL
end

defmodule VirtualDB.TestRepo.CreateRegistry do
  @moduledoc false
  use Ecto.Migration
  def up, do: VirtualDB.Registry.Ecto.Migration.up()
  def down, do: VirtualDB.Registry.Ecto.Migration.down()
end
