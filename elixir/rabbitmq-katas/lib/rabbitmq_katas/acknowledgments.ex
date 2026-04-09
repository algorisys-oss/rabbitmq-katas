defmodule RabbitmqKatas.Acknowledgments do
  @moduledoc "Publisher confirms and consumer acknowledgments."

  alias RabbitmqKatas.Connection

  def publish_confirmed(queue, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Confirm.select(chan)
    AMQP.Basic.publish(chan, "", queue, message, persistent: true)

    result =
      if AMQP.Confirm.wait_for_confirms(chan, 5_000) do
        :ok
      else
        {:error, :nack}
      end

    AMQP.Channel.close(chan)
    result
  end

  def consume_with_ack(queue, callback) when is_function(callback, 1) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.qos(chan, prefetch_count: 1)
    {:ok, _consumer_tag} = AMQP.Basic.consume(chan, queue)

    spawn(fn ->
      ack_loop(chan, callback)
    end)
  end

  defp ack_loop(chan, callback) do
    receive do
      {:basic_deliver, payload, meta} ->
        case callback.(payload) do
          :ok -> AMQP.Basic.ack(chan, meta.delivery_tag)
          :reject -> AMQP.Basic.reject(chan, meta.delivery_tag, requeue: false)
          :requeue -> AMQP.Basic.reject(chan, meta.delivery_tag, requeue: true)
        end

        ack_loop(chan, callback)

      {:basic_cancel, _} ->
        :ok
    end
  end
end
