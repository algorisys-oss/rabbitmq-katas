defmodule RabbitmqKatas.Ttl do
  @moduledoc "Time-to-live for messages and queues."

  alias RabbitmqKatas.Connection

  def publish_with_ttl(queue, message, ttl_ms) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message, expiration: Integer.to_string(ttl_ms))
    AMQP.Channel.close(chan)
    :ok
  end

  def declare_with_ttl(queue, ttl_ms) do
    {:ok, chan} = Connection.get_channel()

    {:ok, info} =
      AMQP.Queue.declare(chan, queue,
        durable: true,
        arguments: [
          {"x-message-ttl", :signedint, ttl_ms}
        ]
      )

    AMQP.Channel.close(chan)
    {:ok, info}
  end
end
