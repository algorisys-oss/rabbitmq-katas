defmodule RabbitmqKatas.Persistence do
  @moduledoc "Message persistence and durable queue patterns."

  alias RabbitmqKatas.Connection

  def publish_persistent(queue, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message, persistent: true)
    AMQP.Channel.close(chan)
    :ok
  end

  def declare_durable_queue(queue) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Channel.close(chan)
    {:ok, info}
  end
end
