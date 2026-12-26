defmodule T3Code.SqliteStoreBackend do
  @moduledoc """
  Durable SQLite implementation of `T3Code.Orchestration.StoreBackend` using
  `Exqlite.Sqlite3`.

  Co-commits all four Orchestration V2 tables (`events`, `projections`,
  `receipts`, `outbox`) inside `BEGIN IMMEDIATE` ... `COMMIT` transactions with
  WAL journaling, `synchronous=FULL`, and `busy_timeout=5000`.
  """

  @behaviour T3Code.Orchestration.StoreBackend

  alias Exqlite.Sqlite3

  alias T3Code.Contracts.Domain.{
    CommandReceipt,
    DomainEvent,
    OutboxEffect,
    StoredEvent
  }

  alias T3Code.Contracts.Ids
  alias T3Code.Orchestration.{EffectOutbox, Projector}

  @default_replay_window 10_000

  defstruct [:conn, :path, :replay_window]

  @type t :: %__MODULE__{
          conn: Sqlite3.db(),
          path: String.t(),
          replay_window: non_neg_integer()
        }

  @schema_sql """
  CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS events (
    sequence INTEGER PRIMARY KEY,
    thread_id TEXT NOT NULL,
    payload BLOB NOT NULL
  );

  CREATE INDEX IF NOT EXISTS idx_events_thread_seq
    ON events (thread_id, sequence);

  CREATE TABLE IF NOT EXISTS projections (
    thread_id TEXT PRIMARY KEY,
    payload BLOB NOT NULL
  );

  CREATE TABLE IF NOT EXISTS receipts (
    command_id TEXT PRIMARY KEY,
    payload BLOB NOT NULL
  );

  CREATE TABLE IF NOT EXISTS outbox (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    lane TEXT NOT NULL,
    status TEXT NOT NULL,
    rowid_num INTEGER NOT NULL,
    payload BLOB NOT NULL
  );

  CREATE INDEX IF NOT EXISTS idx_outbox_status_rowid
    ON outbox (status, rowid_num);

  CREATE INDEX IF NOT EXISTS idx_outbox_thread_status
    ON outbox (thread_id, status);

  INSERT OR IGNORE INTO meta (key, value) VALUES ('sequence', 0);
  INSERT OR IGNORE INTO meta (key, value) VALUES ('effect_rowid', 0);
  """

  @impl true
  def init(opts) do
    preload_domain_atoms()
    path = Keyword.fetch!(opts, :path)
    replay_window = Keyword.get(opts, :replay_window, @default_replay_window)

    with :ok <- ensure_parent_dir(path),
         {:ok, conn} <- Sqlite3.open(path) do
      case configure_and_migrate(conn) do
        :ok ->
          {:ok, %__MODULE__{conn: conn, path: path, replay_window: replay_window}}

        {:error, _} = err ->
          _ = Sqlite3.close(conn)
          err
      end
    end
  end

  @impl true
  def close(%__MODULE__{conn: conn}) do
    _ = Sqlite3.close(conn)
    :ok
  end

  @impl true
  def commit(%__MODULE__{conn: conn} = state, input) when is_map(input) do
    with_immediate_tx(conn, fn ->
      command_id = Map.get(input, :command_id)

      case find_receipt(conn, command_id) do
        %CommandReceipt{} = receipt ->
          {:rollback, {{:duplicate, receipt}, state}}

        nil ->
          do_commit(state, input)
      end
    end)
  rescue
    e ->
      {{:error, e}, state}
  end

  @impl true
  def get_projection(%__MODULE__{conn: conn}, thread_id) when is_binary(thread_id) do
    case query_one(conn, "SELECT payload FROM projections WHERE thread_id = ?1 LIMIT 1", [
           thread_id
         ]) do
      [blob] -> decode(blob)
      nil -> nil
    end
  end

  @impl true
  def list_projections(%__MODULE__{conn: conn}) do
    conn
    |> query_all("SELECT payload FROM projections ORDER BY thread_id ASC", [])
    |> Enum.map(fn [blob] -> decode(blob) end)
  end

  @impl true
  def get_receipt(%__MODULE__{conn: conn}, command_id) when is_binary(command_id) do
    find_receipt(conn, command_id)
  end

  @impl true
  def list_events(%__MODULE__{conn: conn}, opts) do
    thread_id = Keyword.get(opts, :thread_id)
    after_seq = Keyword.get(opts, :after_sequence, 0)

    rows =
      if is_binary(thread_id) do
        query_all(
          conn,
          "SELECT payload FROM events WHERE sequence > ?1 AND thread_id = ?2 ORDER BY sequence ASC",
          [after_seq, thread_id]
        )
      else
        query_all(
          conn,
          "SELECT payload FROM events WHERE sequence > ?1 ORDER BY sequence ASC",
          [after_seq]
        )
      end

    Enum.map(rows, fn [blob] -> decode(blob) end)
  end

  @impl true
  def claim_next_effect(%__MODULE__{conn: conn} = state, worker_id, opts) do
    now = Keyword.get(opts, :now, DateTime.utc_now())

    with_immediate_tx(conn, fn ->
      unsettled =
        conn
        |> query_all(
          "SELECT payload FROM outbox WHERE status IN ('pending', 'running') ORDER BY rowid_num ASC",
          []
        )
        |> Enum.map(fn [blob] -> decode(blob) end)

      case EffectOutbox.select_next_claimable(unsettled, now, opts) do
        nil ->
          {:rollback, {nil, state}}

        %OutboxEffect{} = eff ->
          claimed = %{
            eff
            | status: :running,
              attempt_count: eff.attempt_count + 1,
              lease_owner: worker_id,
              updated_at: now,
              last_error: nil
          }

          exec_stmt!(
            conn,
            "UPDATE outbox SET status = 'running', payload = ?1 WHERE id = ?2",
            [encode(claimed), eff.id]
          )

          {claimed, state}
      end
    end)
  end

  @impl true
  def succeed_effect(%__MODULE__{conn: conn} = state, effect_id, worker_id) do
    now = DateTime.utc_now()

    update_running_effect(conn, state, effect_id, worker_id, fn eff ->
      %{
        eff
        | status: :completed,
          lease_owner: nil,
          updated_at: now,
          completed_at: now
      }
    end)
  end

  @impl true
  def retry_effect(%__MODULE__{conn: conn} = state, effect_id, worker_id, error, delay_ms) do
    now = DateTime.utc_now()

    update_running_effect(conn, state, effect_id, worker_id, fn eff ->
      %{
        eff
        | status: :pending,
          lease_owner: nil,
          available_at: DateTime.add(now, delay_ms, :millisecond),
          updated_at: now,
          last_error: error
      }
    end)
  end

  @impl true
  def fail_effect(%__MODULE__{conn: conn} = state, effect_id, worker_id, error) do
    now = DateTime.utc_now()

    update_running_effect(conn, state, effect_id, worker_id, fn eff ->
      %{
        eff
        | status: :failed,
          lease_owner: nil,
          updated_at: now,
          completed_at: now,
          last_error: error
      }
    end)
  end

  @impl true
  def get_effect(%__MODULE__{conn: conn}, effect_id) do
    case query_one(conn, "SELECT payload FROM outbox WHERE id = ?1 LIMIT 1", [effect_id]) do
      [blob] -> decode(blob)
      nil -> nil
    end
  end

  @impl true
  def list_effects(%__MODULE__{conn: conn}, opts) do
    thread_id = Keyword.get(opts, :thread_id)
    status = Keyword.get(opts, :status)
    lane = Keyword.get(opts, :lane)

    {clauses, params} =
      {[], []}
      |> maybe_filter("thread_id", thread_id)
      |> maybe_filter("status", status && Atom.to_string(status))
      |> maybe_filter("lane", lane && Atom.to_string(lane))

    where_sql =
      case clauses do
        [] -> ""
        _ -> " WHERE " <> Enum.join(Enum.reverse(clauses), " AND ")
      end

    sql = "SELECT payload FROM outbox" <> where_sql <> " ORDER BY rowid_num ASC"

    conn
    |> query_all(sql, Enum.reverse(params))
    |> Enum.map(fn [blob] -> decode(blob) end)
  end

  @impl true
  def cancel_unsettled_effects(%__MODULE__{conn: conn} = state, thread_id, opts) do
    types = Keyword.get(opts, :types)
    now = DateTime.utc_now()

    with_immediate_tx(conn, fn ->
      rows =
        query_all(
          conn,
          "SELECT id, payload FROM outbox WHERE thread_id = ?1 AND status IN ('pending', 'running') ORDER BY rowid_num ASC",
          [thread_id]
        )

      cancelled_ids =
        Enum.reduce(rows, [], fn [id, blob], acc ->
          eff = decode(blob)

          if is_nil(types) or eff.request.type in types do
            cancelled = %{
              eff
              | status: :cancelled,
                lease_owner: nil,
                updated_at: now,
                completed_at: now
            }

            exec_stmt!(
              conn,
              "UPDATE outbox SET status = 'cancelled', payload = ?1 WHERE id = ?2",
              [encode(cancelled), id]
            )

            [id | acc]
          else
            acc
          end
        end)

      {Enum.reverse(cancelled_ids), state}
    end)
  end

  @impl true
  def prune_settled_effects(%__MODULE__{conn: conn} = state) do
    with_immediate_tx(conn, fn ->
      :ok =
        Sqlite3.execute(conn, "DELETE FROM outbox WHERE status NOT IN ('pending', 'running');")

      {:ok, count} = Sqlite3.changes(conn)
      {count, state}
    end)
  end

  # --- Internal Commit & Helpers ---

  defp do_commit(%__MODULE__{conn: conn, replay_window: replay_window} = state, input) do
    now = Map.get(input, :now, DateTime.utc_now())
    raw_events = Map.get(input, :events, [])
    raw_effects = Map.get(input, :effects, [])
    command_id = Map.get(input, :command_id)
    command_type = Map.get(input, :command_type)
    primary_thread_id = Map.get(input, :thread_id)
    receipt_result = Map.get(input, :result)
    cancel_effects = Map.get(input, :cancel_effects)

    {cur_seq, cur_rowid} = read_meta(conn)

    # 1. Sequence domain events & persist
    {next_seq, stored_events_rev} =
      Enum.reduce(raw_events, {cur_seq, []}, fn %DomainEvent{} = ev, {seq, acc} ->
        seq = seq + 1

        normalized_ev = %{
          ev
          | id: ev.id || Ids.event_id(),
            command_id: ev.command_id || command_id,
            occurred_at: ev.occurred_at || now
        }

        stored = %StoredEvent{sequence: seq, event: normalized_ev}

        exec_stmt!(
          conn,
          "INSERT INTO events (sequence, thread_id, payload) VALUES (?1, ?2, ?3)",
          [seq, normalized_ev.thread_id, encode(stored)]
        )

        {seq, [stored | acc]}
      end)

    stored_events = Enum.reverse(stored_events_rev)

    # 2. Apply events to affected thread projections atomically
    projections_cache =
      Enum.reduce(stored_events, %{}, fn %StoredEvent{event: ev}, cache ->
        current =
          case Map.fetch(cache, ev.thread_id) do
            {:ok, proj} -> proj
            :error -> get_projection(state, ev.thread_id)
          end

        updated = Projector.apply_event(current, ev)
        Map.put(cache, ev.thread_id, updated)
      end)

    Enum.each(projections_cache, fn {tid, proj} ->
      exec_stmt!(
        conn,
        """
        INSERT INTO projections (thread_id, payload) VALUES (?1, ?2)
        ON CONFLICT(thread_id) DO UPDATE SET payload = excluded.payload
        """,
        [tid, encode(proj)]
      )
    end)

    # 3. Cancel any requested unsettled outbox effects atomically
    case cancel_effects do
      %{thread_id: tid} = cancel_spec ->
        types = Map.get(cancel_spec, :types)

        conn
        |> query_all(
          "SELECT id, payload FROM outbox WHERE thread_id = ?1 AND status IN ('pending', 'running')",
          [tid]
        )
        |> Enum.each(fn [id, blob] ->
          eff = decode(blob)

          if is_nil(types) or eff.request.type in types do
            cancelled = %{
              eff
              | status: :cancelled,
                lease_owner: nil,
                updated_at: now,
                completed_at: now
            }

            exec_stmt!(
              conn,
              "UPDATE outbox SET status = 'cancelled', payload = ?1 WHERE id = ?2",
              [encode(cancelled), id]
            )
          end
        end)

      _ ->
        :ok
    end

    # 4. Enqueue new outbox effects atomically
    {next_rowid, created_effects_rev} =
      Enum.reduce(raw_effects, {cur_rowid, []}, fn eff_spec, {rowid, acc} ->
        rowid = rowid + 1
        eff_id = Map.get(eff_spec, :id) || Ids.effect_id()
        request = Map.fetch!(eff_spec, :request)
        tid = Map.get(eff_spec, :thread_id) || primary_thread_id
        cid = Map.get(eff_spec, :command_id) || command_id || Ids.command_id()
        lane = EffectOutbox.lane_for_request(request)

        effect = %OutboxEffect{
          id: eff_id,
          command_id: cid,
          thread_id: tid,
          request: request,
          rowid: rowid,
          lane: lane,
          status: :pending,
          attempt_count: 0,
          available_at: Map.get(eff_spec, :available_at, now),
          created_at: now,
          updated_at: now
        }

        exec_stmt!(
          conn,
          """
          INSERT INTO outbox (id, thread_id, lane, status, rowid_num, payload)
          VALUES (?1, ?2, ?3, ?4, ?5, ?6)
          """,
          [eff_id, tid, Atom.to_string(lane), "pending", rowid, encode(effect)]
        )

        {rowid, [effect | acc]}
      end)

    created_effects = Enum.reverse(created_effects_rev)

    # 5. Persist monotonic counters
    if next_seq != cur_seq do
      exec_stmt!(conn, "UPDATE meta SET value = ?1 WHERE key = 'sequence'", [next_seq])
    end

    if next_rowid != cur_rowid do
      exec_stmt!(conn, "UPDATE meta SET value = ?1 WHERE key = 'effect_rowid'", [next_rowid])
    end

    # 6. Record command receipt if command_id is supplied
    receipt =
      if is_binary(command_id) do
        tid =
          primary_thread_id ||
            case stored_events do
              [%StoredEvent{event: %{thread_id: t}} | _] -> t
              _ -> ""
            end

        r = %CommandReceipt{
          command_id: command_id,
          thread_id: tid,
          command_type: command_type || :unknown,
          status: :accepted,
          result: receipt_result,
          event_sequences: Enum.map(stored_events, & &1.sequence),
          effect_ids: Enum.map(created_effects, & &1.id),
          created_at: now
        }

        exec_stmt!(
          conn,
          "INSERT INTO receipts (command_id, payload) VALUES (?1, ?2)",
          [command_id, encode(r)]
        )

        r
      else
        nil
      end

    # 7. Maintain bounded replay window on event log atomically
    trim_replay_window(conn, replay_window)

    # 8. Resolve primary projection
    primary_projection =
      if is_binary(primary_thread_id) do
        case Map.fetch(projections_cache, primary_thread_id) do
          {:ok, proj} -> proj
          :error -> get_projection(state, primary_thread_id)
        end
      else
        case stored_events do
          [%StoredEvent{event: %{thread_id: t}} | _] -> Map.get(projections_cache, t)
          _ -> nil
        end
      end

    reply =
      {:ok,
       %{
         stored_events: stored_events,
         effects: created_effects,
         projection: primary_projection,
         receipt: receipt
       }}

    {reply, state}
  end

  defp update_running_effect(conn, state, effect_id, worker_id, updater) do
    with_immediate_tx(conn, fn ->
      case query_one(
             conn,
             "SELECT payload FROM outbox WHERE id = ?1 AND status = 'running' LIMIT 1",
             [
               effect_id
             ]
           ) do
        [blob] ->
          eff = decode(blob)

          if eff.lease_owner == worker_id do
            updated = updater.(eff)

            exec_stmt!(
              conn,
              "UPDATE outbox SET status = ?1, payload = ?2 WHERE id = ?3",
              [Atom.to_string(updated.status), encode(updated), effect_id]
            )

            {true, state}
          else
            {:rollback, {false, state}}
          end

        nil ->
          {:rollback, {false, state}}
      end
    end)
  end

  defp ensure_parent_dir(":memory:"), do: :ok

  defp ensure_parent_dir(path) do
    if String.starts_with?(path, "file:") do
      :ok
    else
      File.mkdir_p(Path.dirname(path))
    end
  end

  defp configure_and_migrate(conn) do
    with :ok <- Sqlite3.execute(conn, "PRAGMA journal_mode=WAL;"),
         :ok <- Sqlite3.execute(conn, "PRAGMA synchronous=FULL;"),
         :ok <- Sqlite3.execute(conn, "PRAGMA busy_timeout=5000;") do
      Sqlite3.execute(conn, @schema_sql)
    end
  end

  defp find_receipt(_conn, nil), do: nil

  defp find_receipt(conn, command_id) when is_binary(command_id) do
    case query_one(conn, "SELECT payload FROM receipts WHERE command_id = ?1 LIMIT 1", [
           command_id
         ]) do
      [blob] -> decode(blob)
      nil -> nil
    end
  end

  defp read_meta(conn) do
    rows =
      query_all(conn, "SELECT key, value FROM meta WHERE key IN ('sequence', 'effect_rowid')", [])

    meta = Map.new(rows, fn [k, v] -> {k, v} end)
    {Map.get(meta, "sequence", 0), Map.get(meta, "effect_rowid", 0)}
  end

  defp trim_replay_window(conn, replay_window) when replay_window <= 0 do
    :ok = Sqlite3.execute(conn, "DELETE FROM events;")
  end

  defp trim_replay_window(conn, replay_window) do
    exec_stmt!(
      conn,
      """
      DELETE FROM events
      WHERE sequence <= (
        SELECT sequence FROM events
        ORDER BY sequence DESC
        LIMIT 1 OFFSET ?1
      )
      """,
      [replay_window]
    )
  end

  defp maybe_filter(acc, _col, nil), do: acc

  defp maybe_filter({clauses, params}, col, val) do
    idx = length(params) + 1
    {["#{col} = ?#{idx}" | clauses], [val | params]}
  end

  defp with_immediate_tx(conn, fun) do
    case Sqlite3.execute(conn, "BEGIN IMMEDIATE;") do
      :ok ->
        try do
          case fun.() do
            {:rollback, result} ->
              _ = Sqlite3.execute(conn, "ROLLBACK;")
              result

            result ->
              case Sqlite3.execute(conn, "COMMIT;") do
                :ok ->
                  result

                {:error, reason} ->
                  _ = Sqlite3.execute(conn, "ROLLBACK;")
                  raise "SQLite COMMIT failed: #{inspect(reason)}"
              end
          end
        rescue
          e ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            reraise e, __STACKTRACE__
        catch
          kind, reason ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            :erlang.raise(kind, reason, __STACKTRACE__)
        end

      {:error, reason} ->
        raise "SQLite BEGIN IMMEDIATE failed: #{inspect(reason)}"
    end
  end

  defp query_one(conn, sql, params) do
    case query_all(conn, sql, params) do
      [row | _] -> row
      [] -> nil
    end
  end

  defp query_all(conn, sql, params) do
    with_prepared(conn, sql, params, fn stmt ->
      case Sqlite3.fetch_all(conn, stmt) do
        {:ok, rows} -> rows
        {:error, reason} -> raise "SQLite fetch_all failed: #{inspect(reason)}"
      end
    end)
  end

  defp exec_stmt!(conn, sql, params) do
    with_prepared(conn, sql, params, fn stmt ->
      step_until_done(conn, stmt)
    end)
  end

  defp step_until_done(conn, stmt) do
    case Sqlite3.step(conn, stmt) do
      :done -> :ok
      {:row, _} -> step_until_done(conn, stmt)
      :busy -> raise "SQLite statement busy"
      {:error, reason} -> raise "SQLite step failed: #{inspect(reason)}"
    end
  end

  defp with_prepared(conn, sql, params, fun) do
    case Sqlite3.prepare(conn, sql) do
      {:ok, stmt} ->
        try do
          :ok = Sqlite3.bind(stmt, params)
          fun.(stmt)
        after
          _ = Sqlite3.release(conn, stmt)
        end

      {:error, reason} ->
        raise "SQLite prepare failed: #{inspect(reason)} for SQL: #{sql}"
    end
  end

  defp preload_domain_atoms do
    _ = Application.load(:t3_code)

    mods =
      (Application.spec(:t3_code, :modules) || []) ++
        [DateTime, NaiveDateTime, Date, Time, Calendar.ISO]

    Enum.each(mods, &Code.ensure_loaded/1)
  end

  defp encode(term), do: {:blob, :erlang.term_to_binary(term)}
  defp decode(blob) when is_binary(blob), do: :erlang.binary_to_term(blob, [:safe])
end
