defmodule RabbitmqKatas.WorkQueues do
  @moduledoc "Work queue pattern with fair dispatch and prefetch."

  alias RabbitmqKatas.Connection

  def publish_task(queue, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message, persistent: true)
    AMQP.Channel.close(chan)
    :ok
  end

  def start_worker(queue, callback) when is_function(callback, 1) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.qos(chan, prefetch_count: 1)
    {:ok, _consumer_tag} = AMQP.Basic.consume(chan, queue)

    spawn(fn ->
      receive_loop(chan, callback)
    end)
  end

  defp receive_loop(chan, callback) do
    receive do
      {:basic_deliver, payload, meta} ->
        callback.(payload)
        AMQP.Basic.ack(chan, meta.delivery_tag)
        receive_loop(chan, callback)

      {:basic_cancel, _} ->
        :ok
    end
  end
end
