defmodule RabbitmqKatas.Routing do
  @moduledoc "Direct exchange routing with routing keys."

  alias RabbitmqKatas.Connection

  def publish_with_key(exchange, routing_key, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Exchange.declare(chan, exchange, :direct)
    AMQP.Basic.publish(chan, exchange, routing_key, message)
    AMQP.Channel.close(chan)
    :ok
  end

  def bind_with_key(queue, exchange, routing_key) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Exchange.declare(chan, exchange, :direct)
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Queue.bind(chan, queue, exchange, routing_key: routing_key)
    AMQP.Channel.close(chan)
    :ok
  end

  def consume_routed(queue, routing_key) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)

    case AMQP.Basic.get(chan, queue, no_ack: true) do
      {:ok, message, meta} ->
        AMQP.Channel.close(chan)

        if meta.routing_key == routing_key do
          message
        else
          nil
        end

      {:empty, _} ->
        AMQP.Channel.close(chan)
        nil
    end
  end
end
