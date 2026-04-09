defmodule RabbitmqKatas.MixProject do
  use Mix.Project

  def project do
    [
      app: :rabbitmq_katas,
      version: "0.1.0",
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {RabbitmqKatas.Application, []}
    ]
  end

  defp deps do
    [
      {:amqp, "~> 4.1"},
      {:bandit, "~> 1.5"},
      {:jason, "~> 1.4"},
      {:plug, "~> 1.15"}
    ]
  end
end
