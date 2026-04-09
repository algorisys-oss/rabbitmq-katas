defmodule RabbitmqKatas.MessageProperties do
  @moduledoc "Publishing and consuming messages with custom properties."

  alias RabbitmqKatas.Connection

  def publish_with_props(queue, message, props) when is_list(props) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message, props)
    AMQP.Channel.close(chan)
    :ok
  end

  def consume_with_props(queue) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)

    case AMQP.Basic.get(chan, queue, no_ack: true) do
      {:ok, message, meta} ->
        AMQP.Channel.close(chan)
        {message, meta}

      {:empty, _} ->
        AMQP.Channel.close(chan)
        nil
    end
  end
end
