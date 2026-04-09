defmodule RabbitmqKatas.PriorityQueues do
  @moduledoc "Priority queue declaration and prioritized publishing."

  alias RabbitmqKatas.Connection

  def declare_priority(queue, max_priority \\ 10) do
    {:ok, chan} = Connection.get_channel()

    {:ok, info} =
      AMQP.Queue.declare(chan, queue,
        durable: true,
        arguments: [
          {"x-max-priority", :signedint, max_priority}
        ]
      )

    AMQP.Channel.close(chan)
    {:ok, info}
  end

  def publish_with_priority(queue, message, priority) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message, priority: priority)
    AMQP.Channel.close(chan)
    :ok
  end
end
