defmodule RabbitmqKatas.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    port = String.to_integer(System.get_env("PORT") || "4000")

    children = [
      RabbitmqKatas.Connection,
      {Bandit, plug: RabbitmqKatas.Http.Router, port: port}
    ]

    opts = [strategy: :one_for_one, name: RabbitmqKatas.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
