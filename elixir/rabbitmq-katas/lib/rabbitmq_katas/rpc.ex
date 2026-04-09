defmodule RabbitmqKatas.Rpc do
  @moduledoc "RPC (Remote Procedure Call) pattern over RabbitMQ."

  alias RabbitmqKatas.Connection

  @rpc_timeout 5_000

  def call(queue, message, timeout \\ @rpc_timeout) do
    {:ok, chan} = Connection.get_channel()
    {:ok, %{queue: reply_queue}} = AMQP.Queue.declare(chan, "", exclusive: true)
    correlation_id = generate_correlation_id()

    AMQP.Basic.consume(chan, reply_queue, nil, no_ack: true)

    AMQP.Basic.publish(chan, "", queue, message,
      reply_to: reply_queue,
      correlation_id: correlation_id
    )

    result =
      receive do
        {:basic_deliver, payload, %{correlation_id: ^correlation_id}} ->
          {:ok, payload}
      after
        timeout ->
          {:error, :timeout}
      end

    AMQP.Channel.close(chan)
    result
  end

  def start_server(queue, handler) when is_function(handler, 1) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.qos(chan, prefetch_count: 1)
    {:ok, _consumer_tag} = AMQP.Basic.consume(chan, queue)

    spawn(fn ->
      server_loop(chan, handler)
    end)
  end

  defp server_loop(chan, handler) do
    receive do
      {:basic_deliver, payload, meta} ->
        response = handler.(payload)

        AMQP.Basic.publish(chan, "", meta.reply_to, response,
          correlation_id: meta.correlation_id
        )

        AMQP.Basic.ack(chan, meta.delivery_tag)
        server_loop(chan, handler)

      {:basic_cancel, _} ->
        :ok
    end
  end

  defp generate_correlation_id do
    :crypto.strong_rand_bytes(16) |> Base.hex_encode32(case: :lower, padding: false)
  end
end
