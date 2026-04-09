defmodule RabbitmqKatas.Exchanges do
  @moduledoc "Exchange declaration and binding operations."

  alias RabbitmqKatas.Connection

  def declare_direct(exchange) do
    {:ok, chan} = Connection.get_channel()
    :ok = AMQP.Exchange.declare(chan, exchange, :direct)
    AMQP.Channel.close(chan)
    :ok
  end

  def declare_fanout(exchange) do
    {:ok, chan} = Connection.get_channel()
    :ok = AMQP.Exchange.declare(chan, exchange, :fanout)
    AMQP.Channel.close(chan)
    :ok
  end

  def declare_topic(exchange) do
    {:ok, chan} = Connection.get_channel()
    :ok = AMQP.Exchange.declare(chan, exchange, :topic)
    AMQP.Channel.close(chan)
    :ok
  end

  def declare_headers(exchange) do
    {:ok, chan} = Connection.get_channel()
    :ok = AMQP.Exchange.declare(chan, exchange, :headers)
    AMQP.Channel.close(chan)
    :ok
  end

  def bind(queue, exchange, routing_key) do
    {:ok, chan} = Connection.get_channel()
    :ok = AMQP.Queue.bind(chan, queue, exchange, routing_key: routing_key)
    AMQP.Channel.close(chan)
    :ok
  end

  def unbind(queue, exchange, routing_key) do
    {:ok, chan} = Connection.get_channel()
    :ok = AMQP.Queue.unbind(chan, queue, exchange, routing_key: routing_key)
    AMQP.Channel.close(chan)
    :ok
  end
end
