defmodule RabbitmqKatasTest do
  use ExUnit.Case

  test "module exists" do
    assert Code.ensure_loaded?(RabbitmqKatas)
  end

  test "ping function exists" do
    assert function_exported?(RabbitmqKatas, :ping, 0)
  end
end
