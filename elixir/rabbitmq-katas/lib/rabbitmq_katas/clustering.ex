defmodule RabbitmqKatas.Clustering do
  @moduledoc "Clustering and federation patterns (stubs for multi-node setups)."

  alias RabbitmqKatas.Connection

  def publish_to_node(queue, message, _node_url) do
    # In a real multi-node setup you would connect to a specific node.
    # This stub publishes to the default connection.
    {:ok, chan} = Connection.get_channel()
    AMQP.Queue.declare(chan, queue, durable: true)
    AMQP.Basic.publish(chan, "", queue, message, persistent: true)
    AMQP.Channel.close(chan)
    :ok
  end

  def setup_federation(_upstream_uri, _vhost) do
    # Federation setup requires the management HTTP API.
    # This is a placeholder stub.
    {:error, :not_implemented}
  end
end
