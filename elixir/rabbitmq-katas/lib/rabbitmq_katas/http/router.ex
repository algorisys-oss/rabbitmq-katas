defmodule RabbitmqKatas.Http.Router do
  @moduledoc """
  HTTP router for the RabbitMQ Katas API.
  Serves JSON responses via Plug.Router.
  """
  use Plug.Router

  plug(Plug.Logger)
  plug(:match)
  plug(Plug.Parsers, parsers: [:json], json_decoder: Jason)
  plug(:dispatch)

  @kata_modules %{
    "fundamentals" => RabbitmqKatas.Fundamentals,
    "queues" => RabbitmqKatas.Queues,
    "exchanges" => RabbitmqKatas.Exchanges,
    "work_queues" => RabbitmqKatas.WorkQueues,
    "pub_sub" => RabbitmqKatas.PubSub,
    "routing" => RabbitmqKatas.Routing,
    "topics" => RabbitmqKatas.Topics,
    "rpc" => RabbitmqKatas.Rpc,
    "message_properties" => RabbitmqKatas.MessageProperties,
    "acknowledgments" => RabbitmqKatas.Acknowledgments,
    "dead_letter" => RabbitmqKatas.DeadLetter,
    "ttl" => RabbitmqKatas.Ttl,
    "alternate_exchange" => RabbitmqKatas.AlternateExchange,
    "priority_queues" => RabbitmqKatas.PriorityQueues,
    "persistence" => RabbitmqKatas.Persistence,
    "reliability" => RabbitmqKatas.Reliability,
    "quorum_queues" => RabbitmqKatas.QuorumQueues,
    "streams" => RabbitmqKatas.Streams,
    "clustering" => RabbitmqKatas.Clustering,
    "observability" => RabbitmqKatas.Observability
  }

  get "/api/ping" do
    case RabbitmqKatas.ping() do
      :ok ->
        json(conn, 200, %{status: "ok", message: "Connected to RabbitMQ"})

      {:error, reason} ->
        json(conn, 500, %{status: "error", message: inspect(reason)})
    end
  end

  get "/api/:kata/:action" do
    dispatch_kata(conn, kata, action, %{})
  end

  post "/api/:kata/:action" do
    params = conn.body_params || %{}
    dispatch_kata(conn, kata, action, params)
  end

  match _ do
    json(conn, 404, %{status: "not_found"})
  end

  defp dispatch_kata(conn, kata, action, params) do
    case Map.get(@kata_modules, kata) do
      nil ->
        json(conn, 404, %{status: "error", message: "Unknown kata: #{kata}"})

      module ->
        func = String.to_existing_atom(action)
        args = if params == %{}, do: [], else: [params]

        try do
          result = apply(module, func, args)
          json(conn, 200, %{status: "ok", result: serialize(result)})
        rescue
          e in ArgumentError ->
            json(conn, 400, %{status: "error", message: Exception.message(e)})

          e ->
            json(conn, 500, %{status: "error", message: Exception.message(e)})
        end
    end
  end

  defp json(conn, status, body) do
    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(body))
  end

  defp serialize(:ok), do: "ok"
  defp serialize({:ok, val}), do: val
  defp serialize({:error, reason}), do: %{error: inspect(reason)}
  defp serialize(val) when is_binary(val), do: val
  defp serialize(val) when is_number(val), do: val
  defp serialize(val) when is_atom(val), do: Atom.to_string(val)
  defp serialize(val) when is_list(val), do: Enum.map(val, &serialize/1)
  defp serialize(val) when is_map(val), do: val
  defp serialize(val), do: inspect(val)
end
