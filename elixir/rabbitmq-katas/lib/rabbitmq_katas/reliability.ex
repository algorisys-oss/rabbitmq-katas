defmodule RabbitmqKatas.Reliability do
  @moduledoc "Reliable publishing and idempotent consumption patterns."

  alias RabbitmqKatas.Connection

  def publish_reliable(queue, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Confirm.select(chan)
    AMQP.Basic.publish(chan, "", queue, message, persistent: true, message_id: generate_id())

    result =
      if AMQP.Confirm.wait_for_confirms(chan, 5_000) do
        :ok
      else
        {:error, :nack}
      end

    AMQP.Channel.close(chan)
    result
  end

  def consume_idempotent(queue, handler) when is_function(handler, 2) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.qos(chan, prefetch_count: 1)
    {:ok, _consumer_tag} = AMQP.Basic.consume(chan, queue)

    spawn(fn ->
      idempotent_loop(chan, handler, MapSet.new())
    end)
  end

  defp idempotent_loop(chan, handler, seen_ids) do
    receive do
      {:basic_deliver, payload, meta} ->
        message_id = meta.message_id

        if message_id && MapSet.member?(seen_ids, message_id) do
          AMQP.Basic.ack(chan, meta.delivery_tag)
          idempotent_loop(chan, handler, seen_ids)
        else
          case handler.(payload, meta) do
            :ok -> AMQP.Basic.ack(chan, meta.delivery_tag)
            :reject -> AMQP.Basic.reject(chan, meta.delivery_tag, requeue: false)
          end

          new_seen = if message_id, do: MapSet.put(seen_ids, message_id), else: seen_ids
          idempotent_loop(chan, handler, new_seen)
        end

      {:basic_cancel, _} ->
        :ok
    end
  end

  defp generate_id do
    :crypto.strong_rand_bytes(16) |> Base.hex_encode32(case: :lower, padding: false)
  end
end
