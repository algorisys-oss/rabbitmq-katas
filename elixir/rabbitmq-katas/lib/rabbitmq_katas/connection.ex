defmodule RabbitmqKatas.Connection do
  @moduledoc """
  GenServer that manages the AMQP connection.
  Connects to the URL specified by the AMQP_URL environment variable.
  Handles automatic reconnection on failure.
  """
  use GenServer

  require Logger

  @reconnect_interval 5_000
  @default_url "amqp://guest:guest@localhost:5672"

  # --- Public API ---

  def start_link(_opts) do
    GenServer.start_link(__MODULE__, [], name: __MODULE__)
  end

  @doc "Returns the current AMQP connection."
  @spec get_connection() :: {:ok, AMQP.Connection.t()} | {:error, :not_connected}
  def get_connection do
    GenServer.call(__MODULE__, :get_connection)
  end

  @doc "Opens a new channel on the current connection."
  @spec get_channel() :: {:ok, AMQP.Channel.t()} | {:error, :not_connected}
  def get_channel do
    GenServer.call(__MODULE__, :get_channel)
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(_) do
    send(self(), :connect)
    {:ok, %{conn: nil}}
  end

  @impl true
  def handle_call(:get_connection, _from, %{conn: nil} = state) do
    {:reply, {:error, :not_connected}, state}
  end

  def handle_call(:get_connection, _from, %{conn: conn} = state) do
    {:reply, {:ok, conn}, state}
  end

  def handle_call(:get_channel, _from, %{conn: nil} = state) do
    {:reply, {:error, :not_connected}, state}
  end

  def handle_call(:get_channel, _from, %{conn: conn} = state) do
    case AMQP.Channel.open(conn) do
      {:ok, chan} -> {:reply, {:ok, chan}, state}
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_info(:connect, state) do
    url = System.get_env("AMQP_URL") || @default_url

    case AMQP.Connection.open(url) do
      {:ok, conn} ->
        Process.monitor(conn.pid)
        Logger.info("Connected to RabbitMQ at #{url}")
        {:noreply, %{state | conn: conn}}

      {:error, reason} ->
        Logger.error("Failed to connect to RabbitMQ: #{inspect(reason)}. Retrying in #{@reconnect_interval}ms...")
        Process.send_after(self(), :connect, @reconnect_interval)
        {:noreply, %{state | conn: nil}}
    end
  end

  def handle_info({:DOWN, _ref, :process, _pid, reason}, state) do
    Logger.warning("RabbitMQ connection lost: #{inspect(reason)}. Reconnecting...")
    Process.send_after(self(), :connect, @reconnect_interval)
    {:noreply, %{state | conn: nil}}
  end
end
