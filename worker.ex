defmodule Worker do

  def init(mapf, reducef, hash, master) do
    state = %{
      mapf: mapf,
      reducef: reducef,
      hash: hash,
      master: master
    }

    send(master, {:idle, self()})
    run(state)
  end

  def run(state) do
    state =
      receive do
        # Map task from the master
        {:map, n, file, nR} ->
          IO.puts("Got map task from master")

          contents = File.read!(file)
          intermediate = state.mapf.(file, contents)

          partitions = Enum.group_by(intermediate, fn {key, _value} ->
            state.hash.(key, nR)
          end)

          execution_id = System.unique_integer([:positive, :monotonic])

          files = Enum.map(partitions, fn {r, pairs} ->
            filename = "mr-map-#{n}-#{execution_id}-#{r}"

            output = Enum.map(pairs, fn pair ->
              inspect(pair, printable_limit: :infinity) <> "\n"
            end)

            File.write!(filename, output)

            {r, filename}
          end)

          send(state.master, {:map, self(), n, files})

          state


        # Reduce task from the master
        {:reduce, n, files} ->
          IO.puts("Got reduce task from master")

          intermediate = Enum.flat_map(files, fn file ->
            File.read!(file)
            |> String.split("\n", trim: true)
            |> Enum.map(fn line ->
              Code.eval_string(line) |> elem(0)
            end)
          end)

          output =
            intermediate
            |> Enum.sort_by(fn {key, _value} -> key end)
            |> Enum.chunk_by(fn {key, _value} -> key end)
            |> Enum.map(fn [{key, _} | _] = group ->
              values = Enum.map(group, fn {_key, value} -> value end)
              {key, state.reducef.(key, values)}
            end)

          execution_id = System.unique_integer([:positive, :monotonic])

          filename = "mr-out-#{n}-#{execution_id}"

          output_strings = Enum.map(output, fn pair ->
            inspect(pair, limit: :infinity, printable_limit: :infinity) <> "\n"
          end)

          File.write!(filename, output_strings)

          send(state.master, {:reduce, self(), n, filename})

          state
        end

    run(state)
  end
end
