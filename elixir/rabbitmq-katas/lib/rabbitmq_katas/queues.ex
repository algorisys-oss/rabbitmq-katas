defmodule RabbitmqKatas.Queues do
  @moduledoc "Queue declaration and management operations."

  alias RabbitmqKatas.Connection

  def declare(queue, opts \\ []) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.declare(chan, queue, opts)
    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def declare_durable(queue) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def declare_exclusive(queue) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.declare(chan, queue, exclusive: true)
    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def declare_with_args(queue, args) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.declare(chan, queue, arguments: args)
    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def delete(queue) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.delete(chan, queue)
    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def purge(queue) do
    {:ok, chan} = Connection.get_channel()
    {:ok, info} = AMQP.Queue.purge(chan, queue)
    AMQP.Channel.close(chan)
    {:ok, info}
  end
end
