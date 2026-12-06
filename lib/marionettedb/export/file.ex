defmodule MarionetteDB.Export.File do
  @moduledoc """
  Writes exports as files in one directory: `{MarionetteDB.Export.File, dir: path}`.

  The dump is written under a temporary name and renamed when complete, so a
  file with the final name is always a whole export. Files are created readable
  by their owner only.
  """
  @behaviour MarionetteDB.Export

  @impl true
  def open(opts, filename) do
    dir = Keyword.fetch!(opts, :dir)
    final = Path.join(dir, filename)
    partial = final <> ".partial"

    with :ok <- File.mkdir_p(dir),
         # Created empty and made private before anything is written to it.
         :ok <- File.write(partial, "", [:exclusive]),
         :ok <- File.chmod(partial, 0o600),
         {:ok, device} <- File.open(partial, [:append, :binary]) do
      {:ok, %{device: device, partial: partial, final: final}}
    end
  end

  @impl true
  def write(%{device: device}, data), do: :file.write(device, data)

  @impl true
  def commit(%{device: device, partial: partial, final: final}) do
    with :ok <- :file.sync(device),
         :ok <- File.close(device),
         :ok <- File.rename(partial, final) do
      {:ok, final}
    end
  end

  @impl true
  def abort(%{device: device, partial: partial}) do
    _ = File.close(device)
    _ = File.rm(partial)
    :ok
  end
end
