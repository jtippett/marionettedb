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

defmodule VirtualDB.TestRepo.CreateAudit do
  @moduledoc false
  use Ecto.Migration
  def up, do: VirtualDB.Audit.Ecto.Migration.up()
  def down, do: VirtualDB.Audit.Ecto.Migration.down()
end

defmodule VirtualDB.TestSupport.FailingAudit do
  @moduledoc false
  @behaviour VirtualDB.Audit
  @impl true
  def record(_, _), do: {:error, :down}
end
