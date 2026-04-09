defmodule RabbitmqKatas.Streams do
  @moduledoc "RabbitMQ Streams (RabbitMQ 3.9+)."

  alias RabbitmqKatas.Connection

  def declare_stream(stream) do
    {:ok, chan} = Connection.get_channel()

    {:ok, info} =
      AMQP.Queue.declare(chan, stream,
        durable: true,
        arguments: [
          {"x-queue-type", :longstr, "stream"}
        ]
      )

    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def publish(stream, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Basic.publish(chan, "", stream, message)
    AMQP.Channel.close(chan)
    :ok
  end

  def consume_from_offset(stream, offset) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Basic.qos(chan, prefetch_count: 10)

    {:ok, _consumer_tag} =
      AMQP.Basic.consume(chan, stream, nil,
        no_ack: false,
        arguments: [
          {"x-stream-offset", :longstr, to_string(offset)}
        ]
      )

    {:ok, chan}
  end
end
