defmodule RabbitmqKatas.AlternateExchange do
  @moduledoc "Alternate exchange for handling unroutable messages."

  alias RabbitmqKatas.Connection

  def setup_alternate(exchange, alternate_exchange) do
    {:ok, chan} = Connection.get_channel()
    alternate_queue = "#{alternate_exchange}.queue"

    AMQP.Exchange.declare(chan, alternate_exchange, :fanout)
    AMQP.Queue.declare(chan, alternate_queue, durable: true)
    AMQP.Queue.bind(chan, alternate_queue, alternate_exchange)

    AMQP.Exchange.declare(chan, exchange, :direct,
      arguments: [
        {"alternate-exchange", :longstr, alternate_exchange}
      ]
    )

    AMQP.Channel.close(chan)
    :ok
  end

  def consume_unroutable(alternate_queue) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, alternate_queue, durable: true)

    case AMQP.Basic.get(chan, alternate_queue, no_ack: true) do
      {:ok, message, meta} ->
        AMQP.Channel.close(chan)
        {message, meta}

      {:empty, _} ->
        AMQP.Channel.close(chan)
        nil
    end
  end
end
