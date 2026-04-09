defmodule RabbitmqKatas.RealWorld do
  @moduledoc "Real-world integration patterns combining multiple RabbitMQ features."

  alias RabbitmqKatas.Connection

  # ---------------------------------------------------------------------------
  # Order Pipeline (topic exchange with DLX)
  # ---------------------------------------------------------------------------

  def setup_order_pipeline do
    {:ok, chan} = Connection.get_channel()

    # Main topic exchange for order events
    AMQP.Exchange.declare(chan, "orders", :topic, durable: true)

    # DLX for failed order processing
    AMQP.Exchange.declare(chan, "orders.dlx", :fanout, durable: true)
    AMQP.Queue.declare(chan, "orders.dead-letters", durable: true)
    AMQP.Queue.bind(chan, "orders.dead-letters", "orders.dlx")

    # Per-stage queues bound to routing key patterns
    for stage <- ["validation", "payment", "shipping"] do
      queue = "orders.#{stage}"

      AMQP.Queue.declare(chan, queue,
        durable: true,
        arguments: [
          {"x-dead-letter-exchange", :longstr, "orders.dlx"}
        ]
      )

      AMQP.Queue.bind(chan, queue, "orders", routing_key: "order.#{stage}.#")
    end

    AMQP.Channel.close(chan)
    :ok
  end

  def publish_order(routing_key, message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Basic.publish(chan, "orders", routing_key, message, persistent: true)
    AMQP.Channel.close(chan)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Notification Retry (priority queue + DLX retry loop + poison queue)
  # ---------------------------------------------------------------------------

  def setup_notification_retry do
    {:ok, chan} = Connection.get_channel()

    # Retry exchange routes expired messages back to main queue
    AMQP.Exchange.declare(chan, "notifications.retry", :direct, durable: true)

    # Poison queue for messages that exceed max retries
    AMQP.Queue.declare(chan, "notifications.poison", durable: true)

    # Retry wait queue — messages sit here until TTL expires, then DLX back
    AMQP.Queue.declare(chan, "notifications.retry-wait",
      durable: true,
      arguments: [
        {"x-message-ttl", :signedint, 5_000},
        {"x-dead-letter-exchange", :longstr, "notifications.retry"},
        {"x-dead-letter-routing-key", :longstr, "notifications"}
      ]
    )

    # Main notifications queue with priority and DLX to retry-wait
    AMQP.Queue.declare(chan, "notifications",
      durable: true,
      arguments: [
        {"x-max-priority", :signedint, 10},
        {"x-dead-letter-exchange", :longstr, ""},
        {"x-dead-letter-routing-key", :longstr, "notifications.retry-wait"}
      ]
    )

    AMQP.Queue.bind(chan, "notifications", "notifications.retry", routing_key: "notifications")

    AMQP.Channel.close(chan)
    :ok
  end

  def send_notification(queue, message, priority) do
    {:ok, chan} = Connection.get_channel()

    AMQP.Basic.publish(chan, "", queue, message,
      priority: priority,
      persistent: true
    )

    AMQP.Channel.close(chan)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Image Processing (work queue with reply-to)
  # ---------------------------------------------------------------------------

  def setup_image_pipeline do
    {:ok, chan} = Connection.get_channel()

    AMQP.Queue.declare(chan, "image-jobs",
      durable: true,
      arguments: [
        {"x-max-length", :signedint, 1_000}
      ]
    )

    AMQP.Queue.declare(chan, "image-results", durable: true)

    AMQP.Channel.close(chan)
    :ok
  end

  def submit_image_job(message, reply_to) do
    {:ok, chan} = Connection.get_channel()
    correlation_id = :crypto.strong_rand_bytes(16) |> Base.hex_encode32(case: :lower, padding: false)

    AMQP.Basic.publish(chan, "", "image-jobs", message,
      reply_to: reply_to,
      correlation_id: correlation_id,
      persistent: true
    )

    AMQP.Channel.close(chan)
    {:ok, correlation_id}
  end

  # ---------------------------------------------------------------------------
  # Audit Log (fanout exchange with multiple consumers including a stream)
  # ---------------------------------------------------------------------------

  def setup_audit_collector do
    {:ok, chan} = Connection.get_channel()

    AMQP.Exchange.declare(chan, "audit", :fanout, durable: true)

    # Classic queue for real-time alerting
    AMQP.Queue.declare(chan, "audit.alerts", durable: true)
    AMQP.Queue.bind(chan, "audit.alerts", "audit")

    # Classic queue for analytics processing
    AMQP.Queue.declare(chan, "audit.analytics", durable: true)
    AMQP.Queue.bind(chan, "audit.analytics", "audit")

    # Stream queue for long-term retention / replay
    AMQP.Queue.declare(chan, "audit.stream",
      durable: true,
      arguments: [
        {"x-queue-type", :longstr, "stream"}
      ]
    )

    AMQP.Queue.bind(chan, "audit.stream", "audit")

    AMQP.Channel.close(chan)
    :ok
  end

  def publish_audit_event(message) do
    {:ok, chan} = Connection.get_channel()
    AMQP.Basic.publish(chan, "audit", "", message, persistent: true)
    AMQP.Channel.close(chan)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Delayed Scheduler (TTL + DLX delay queues)
  # ---------------------------------------------------------------------------

  def setup_delayed_scheduler do
    {:ok, chan} = Connection.get_channel()

    # Target exchange receives messages after delay expires
    AMQP.Exchange.declare(chan, "scheduled.target", :direct, durable: true)

    # Delay tiers: 5s, 30s, 60s
    for {label, ttl} <- [{"5s", 5_000}, {"30s", 30_000}, {"60s", 60_000}] do
      delay_queue = "scheduled.delay.#{label}"

      AMQP.Queue.declare(chan, delay_queue,
        durable: true,
        arguments: [
          {"x-message-ttl", :signedint, ttl},
          {"x-dead-letter-exchange", :longstr, "scheduled.target"}
        ]
      )
    end

    # Ready queue receives messages after their delay expires
    AMQP.Queue.declare(chan, "scheduled.ready", durable: true)
    AMQP.Queue.bind(chan, "scheduled.ready", "scheduled.target", routing_key: "ready")

    AMQP.Channel.close(chan)
    :ok
  end

  def schedule_task(message, delay_queue, routing_key) do
    {:ok, chan} = Connection.get_channel()

    AMQP.Basic.publish(chan, "", delay_queue, message,
      persistent: true,
      headers: [{"x-dead-letter-routing-key", :longstr, routing_key}]
    )

    AMQP.Channel.close(chan)
    :ok
  end
end
