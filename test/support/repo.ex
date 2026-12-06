defmodule MarionetteDB.TestRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :marionettedb, adapter: Ecto.Adapters.MyXQL
end

defmodule MarionetteDB.TestRepo.CreateRegistry do
  @moduledoc false
  use Ecto.Migration
  def up, do: MarionetteDB.Registry.Ecto.Migration.up()
  def down, do: MarionetteDB.Registry.Ecto.Migration.down()
end

defmodule MarionetteDB.TestRepo.CreateAudit do
  @moduledoc false
  use Ecto.Migration
  def up, do: MarionetteDB.Audit.Ecto.Migration.up()
  def down, do: MarionetteDB.Audit.Ecto.Migration.down()
end

defmodule MarionetteDB.TestSupport.FailingAudit do
  @moduledoc false
  @behaviour MarionetteDB.Audit
  @impl true
  def record(_, _), do: {:error, :down}
end
