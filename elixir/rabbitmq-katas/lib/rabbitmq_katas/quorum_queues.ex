defmodule RabbitmqKatas.QuorumQueues do
  @moduledoc "Quorum queue declaration and operations (RabbitMQ 3.8+)."

  alias RabbitmqKatas.Connection

  def declare_quorum(queue) do
    {:ok, chan} = Connection.get_channel()

    {:ok, info} =
      AMQP.Queue.declare(chan, queue,
        durable: true,
        arguments: [
          {"x-queue-type", :longstr, "quorum"}
        ]
      )

    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def publish(queue, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Basic.publish(chan, "", queue, message, persistent: true)
    AMQP.Channel.close(chan)
    :ok
  end

  def consume(queue) do
    {:ok, chan} = Connection.get_channel()

    case AMQP.Basic.get(chan, queue, no_ack: true) do
      {:ok, message, _meta} ->
        AMQP.Channel.close(chan)
        message

      {:empty, _} ->
        AMQP.Channel.close(chan)
        nil
    end
  end
end
