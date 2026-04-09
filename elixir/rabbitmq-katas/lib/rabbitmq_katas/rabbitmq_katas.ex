defmodule RabbitmqKatas do
  @moduledoc """
  Main module for RabbitMQ Katas.
  """

  alias RabbitmqKatas.Connection

  @doc "Ping RabbitMQ by opening a channel and declaring a test queue."
  def ping do
    with {:ok, chan} <- Connection.get_channel(),
         {:ok, _info} <- AMQP.Queue.declare(chan, "rabbitmq_katas_ping", auto_delete: true) do
      AMQP.Channel.close(chan)
      :ok
    else
      {:error, reason} -> {:error, reason}
    end
  end
end
