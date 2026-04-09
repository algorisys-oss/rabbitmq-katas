defmodule RabbitmqKatas.Topics do
  @moduledoc "Topic exchange routing with wildcard patterns."

  alias RabbitmqKatas.Connection

  def publish_topic(exchange, routing_key, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Exchange.declare(chan, exchange, :topic)
    AMQP.Basic.publish(chan, exchange, routing_key, message)
    AMQP.Channel.close(chan)
    :ok
  end

  def subscribe_pattern(exchange, pattern) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Exchange.declare(chan, exchange, :topic)
    {:ok, %{queue: queue}} = AMQP.Queue.declare(chan, "", exclusive: true)
    AMQP.Queue.bind(chan, queue, exchange, routing_key: pattern)
    {:ok, _consumer_tag} = AMQP.Basic.consume(chan, queue, nil, no_ack: true)
    {:ok, chan, queue}
  end
end
