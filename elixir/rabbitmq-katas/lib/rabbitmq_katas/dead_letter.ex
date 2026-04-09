defmodule RabbitmqKatas.DeadLetter do
  @moduledoc "Dead letter exchange (DLX) setup and consumption."

  alias RabbitmqKatas.Connection

  def setup_dlx(queue, dlx_exchange) do
    {:ok, chan} = Connection.get_channel()
    dlx_queue = "#{queue}.dlx"

    AMQP.Exchange.declare(chan, dlx_exchange, :fanout)
    AMQP.Queue.declare(chan, dlx_queue, durable: true)
    AMQP.Queue.bind(chan, dlx_queue, dlx_exchange)

    AMQP.Queue.declare(chan, queue,
      durable: true,
      arguments: [
        {"x-dead-letter-exchange", :longstr, dlx_exchange}
      ]
    )

    AMQP.Channel.close(chan)
    :ok
  end

  def consume_dead_letters(dlx_queue) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, dlx_queue, durable: true)

    case AMQP.Basic.get(chan, dlx_queue, no_ack: true) do
      {:ok, message, meta} ->
        AMQP.Channel.close(chan)
        {message, meta}

      {:empty, _} ->
        AMQP.Channel.close(chan)
        nil
    end
  end
end
