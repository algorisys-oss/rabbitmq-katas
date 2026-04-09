defmodule RabbitmqKatas.PubSub do
  @moduledoc "Publish/Subscribe pattern using fanout exchanges."

  alias RabbitmqKatas.Connection

  def publish_event(exchange, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Exchange.declare(chan, exchange, :fanout)
    AMQP.Basic.publish(chan, exchange, "", message)
    AMQP.Channel.close(chan)
    :ok
  end

  def subscribe(exchange, callback) when is_function(callback, 1) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Exchange.declare(chan, exchange, :fanout)
    {:ok, %{queue: queue}} = AMQP.Queue.declare(chan, "", exclusive: true)
    AMQP.Queue.bind(chan, queue, exchange)
    {:ok, _consumer_tag} = AMQP.Basic.consume(chan, queue, nil, no_ack: true)

    spawn(fn ->
      subscribe_loop(chan, callback)
    end)
  end

  defp subscribe_loop(chan, callback) do
    receive do
      {:basic_deliver, payload, _meta} ->
        callback.(payload)
        subscribe_loop(chan, callback)

      {:basic_cancel, _} ->
        :ok
    end
  end
end
