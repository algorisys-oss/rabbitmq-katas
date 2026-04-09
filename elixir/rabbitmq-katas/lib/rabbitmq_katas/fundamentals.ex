defmodule RabbitmqKatas.Fundamentals do
  @moduledoc "Basic publish/consume operations with RabbitMQ."

  alias RabbitmqKatas.Connection

  def publish(queue, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message)
    AMQP.Channel.close(chan)
    :ok
  end

  def consume(queue) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)

    case AMQP.Basic.get(chan, queue, no_ack: true) do
      {:ok, message, _meta} ->
        AMQP.Channel.close(chan)
        message

      {:empty, _} ->
        AMQP.Channel.close(chan)
        nil
    end
  end

  def list_queues do
    {:ok, chan} = Connection.get_channel()
    # Note: listing all queues requires the management API.
    # This is a stub that returns an empty list.
    AMQP.Channel.close(chan)
    []
  end
end
