defmodule Master do

  def start(files, nR) do
    spawn(Master, :init, [files, nR, self()])
  end

  def wait_until_done() do
    receive do
      m -> m
    end
  end

  def init(files, nR, parent) do

    map_tasks =
      files
      |> Enum.with_index()
      |> Enum.map(fn {file, n} -> {n, file} end)

    state = %{
      parent: parent,
      nR: nR,
      total_maps: length(files),
      phase: :map,
      pending_maps: map_tasks,
      completed_maps: %{},
      pending_reduces: [],
      completed_reduces: %{},
      idle_workers: [],
      busy_workers: %{}
    }

    run(state)
  end


  def run(state) do
    state =
      receive do
        # idle worker handshake
        {:idle, pid} ->
          IO.puts("Got idle from worker #{inspect(pid)}: handshake")
          Process.monitor(pid)

          state = %{state | idle_workers: state.idle_workers ++ [pid]}
          state = check_map_completion(state)
          schedule_tasks(state)

        # map worker completes
        {:map, pid, n, files} ->
          IO.puts("Got map task complete from worker #{inspect(pid)}")
          # TODO: add your code here
          # Don't forget to return state at the end

          state = %{state |
            completed_maps: Map.put_new(state.completed_maps, n, files),
            pending_maps: Enum.reject(state.pending_maps, fn {id, _file} -> id == n end),
            busy_workers: Map.delete(state.busy_workers, pid),
            idle_workers: state.idle_workers ++ [pid]
          }

          state = check_map_completion(state)
          schedule_tasks(state)

        # reduce worker completes
        {:reduce, pid, n, file} ->
          IO.puts("Got reduce task complete from worker #{inspect(pid)}")
          # TODO: add your code here
          # Don't forget to return state at the end

          state = %{state |
            completed_reduces: Map.put_new(state.completed_reduces, n, file),
            pending_reduces: Enum.reject(state.pending_reduces, fn {id, _files} -> id == n end),
            busy_workers: Map.delete(state.busy_workers, pid),
            idle_workers: state.idle_workers ++ [pid]
          }

          schedule_tasks(state)

        # failed worker
        {:DOWN, _, :process, pid, reason} ->
          IO.puts("worker #{inspect(pid)} is down")
          task = Map.get(state.busy_workers, pid)

          state = %{state |
            idle_workers: List.delete(state.idle_workers, pid),
            busy_workers: Map.delete(state.busy_workers, pid)
          }

          state =
            case task do
              {:map, n, file, _execution_ref} ->
                if Map.has_key?(state.completed_maps, n) or
                {n, file} in state.pending_maps do
                  state
                else
                  %{state | pending_maps: state.pending_maps ++ [{n, file}]}
                end

              {:reduce, n, files, _execution_ref} ->
                if Map.has_key?(state.completed_reduces, n) or
                {n, files} in state.pending_reduces do
                  state
                else
                  %{state | pending_reduces: state.pending_reduces ++ [{n, files}]}
                end

              nil ->
                state
            end

          schedule_tasks(state)
        
        # straggler
        {:timeout, pid, execution_ref} ->
          state =
            case Map.get(state.busy_workers, pid) do
              {:map, n, file, ^execution_ref} ->
                if Map.has_key?(state.completed_maps, n) or
                  {n, file} in state.pending_maps do
                  state
                else
                  %{state | pending_maps: state.pending_maps ++ [{n, file}]}
                end

              {:reduce, n, files, ^execution_ref} ->
                if Map.has_key?(state.completed_reduces, n) or
                  {n, files} in state.pending_reduces do
                  state
                else
                  %{state | pending_reduces: state.pending_reduces ++ [{n, files}]}
                end

              _ ->
                state
            end

          schedule_tasks(state)
        end # receive

    unless check_job_completion(state) do
      run(state)
    end
  end # run

  defp schedule_tasks(state) do
    cond do
      state.phase == :map and
      state.idle_workers != [] and
      state.pending_maps != [] ->

        [pid | remaining_workers] = state.idle_workers
        [{n, file} | remaining_tasks] = state.pending_maps

        execution_ref = make_ref()

        send(pid, {:map, n, file, state.nR})

        Process.send_after(self(), {:timeout, pid, execution_ref}, 5000)

        state = %{state |
          idle_workers: remaining_workers,
          pending_maps: remaining_tasks,
          busy_workers: Map.put(state.busy_workers, pid, {:map, n, file, execution_ref})
        }

        schedule_tasks(state)

      state.phase == :reduce and
      state.idle_workers != [] and
      state.pending_reduces != [] ->

        [pid | remaining_workers] = state.idle_workers
        [{n, files} | remaining_tasks] = state.pending_reduces

        execution_ref = make_ref()

        send(pid, {:reduce, n, files})

        Process.send_after(self(), {:timeout, pid, execution_ref}, 5000)

        state = %{state |
          idle_workers: remaining_workers,
          pending_reduces: remaining_tasks,
          busy_workers: Map.put(state.busy_workers, pid, {:reduce, n, files, execution_ref})
        }

        schedule_tasks(state)

      true ->
        state
    end
  end
  
  defp check_map_completion(state) do
    if state.phase == :map and
       map_size(state.completed_maps) == state.total_maps do

      intermediate_files =
        state.completed_maps
        |> Map.values()
        |> Enum.concat()

      grouped_files = Enum.group_by(
        intermediate_files,
        fn {r, _file} -> r end,
        fn {_r, file} -> file end
      )

      reduce_tasks = Enum.map(0..(state.nR - 1), fn r ->
        {r, Map.get(grouped_files, r, [])}
      end)

      %{state |
        phase: :reduce,
        pending_reduces: reduce_tasks
      }
    else
      state
    end
  end

  defp check_job_completion(state) do
  if state.phase == :reduce and
      map_size(state.completed_reduces) == state.nR do

    output_files =
      state.completed_reduces
      |> Enum.sort_by(fn {n, _file} -> n end)
      |> Enum.map(fn {_n, file} -> file end)

    send(state.parent, {:done, output_files})

    true
  else
    false
  end
end
# module

end