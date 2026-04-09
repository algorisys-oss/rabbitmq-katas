defmodule RabbitmqKatas.Observability do
  @moduledoc "Management, monitoring, and observability patterns."

  alias RabbitmqKatas.Connection

  def get_overview do
    # The management overview requires the HTTP management API.
    # This stub returns connection status from the AMQP client.
    case Connection.get_connection() do
      {:ok, _conn} -> %{status: "connected"}
      {:error, _} -> %{status: "disconnected"}
    end
  end

  def list_queues do
    # Listing queues requires the management HTTP API.
    # Stub returns an empty list.
    case Connection.get_channel() do
      {:ok, chan} ->
        AMQP.Channel.close(chan)
        {:ok, []}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def check_health do
    case Connection.get_channel() do
      {:ok, chan} ->
        AMQP.Channel.close(chan)
        %{healthy: true}

      {:error, _} ->
        %{healthy: false}
    end
  end
end
