defmodule Fathom.Shard.Provenance do
  @moduledoc """
  The etag provenance sidecar (expert review #1) — pure `<path>.etag` file I/O.

  Extracted verbatim from `Fathom.Shard` (2026-09-13, Phase 1 of the coordinator decomposition).

  `<path>.etag` records which stored-object version the live local file derives from — written on
  every pull promotion and successful flush, removed with the local copy. A warm restart compares
  it to the store's current etag: equal ⇒ the local file continues the stored lineage (and may hold
  newer un-flushed writes); different ⇒ the lineages FORKED (another node wrote and released while
  we were down) and serving or flushing our copy would clobber acknowledged writes.

  Three write paths, deliberately different (the reason each exists is on the function):

    * `write/2` — a plain `File.write`, for the OPEN paths (single writer, read only at open). Made
      durable by `make_durable/1` on the shard's first write (expert review 2026-09-29 #14).
    * `write_durable/2` — fsync+rename, for a stamp NOT preceded by an intent-recording PUT (`Fork`'s
      adoption, `make_durable/1`): the sidecar then names the object the tenant's fsynced commits
      descend from, and a torn value there is not recoverable.
    * `stamp_after_put/2` — pwrite WITHOUT fsync, for the post-PUT stamp of the PERIODIC flush
      (expert review 2026-10-17 #32) and of the DROP flush (2026-10-17 #13), both of which rely on
      the fsynced pre-PUT intent for crash recovery.

  `read/1` returns `{:ok, etag} | :no_object | :missing | :corrupt` — a zero-length or unreadable
  sidecar is `:corrupt` (the safe direction: a spurious but recoverable quarantine), an absent one
  is `:missing` (unknown provenance), and the `"-"` sentinel is `:no_object` (born locally against
  no stored object — a POSITIVE claim, distinct from an absent sidecar).

  ## The fixed-width record and the PUT intent (expert review 2026-10-10 #6)

  The durable flush used to stamp the sidecar with temp+rename, and a rename is not durable until
  its directory is fsynced (`Fathom.FS.sync_dir/1` now does that, expert review 2026-11-07 #27;
  this was written when the BEAM was believed unable to). A lost rename reverts the sidecar to
  the PREVIOUS etag while the object (already PUT) and the local `.db` hold newer, acked writes —
  `Fork` then read `{:diverged, old, new}` and quarantined a good copy. So the flush stamp is now a
  FIXED-WIDTH record overwritten IN PLACE (`pwrite` at offset 0 + `fsync`): no rename, nothing for a
  directory fsync to be missing, and a record far smaller than a sector is written whole or not at
  all. The first write over a legacy (variable-width) file converts it with temp+rename once.

      "FPV1 " <> etag (96) <> " " <> intent md5 (32) <> " " <> previous intent md5 (32) <> " " <> crc32 (8 hex) <> "\n"

  (every field but the crc space-padded to its width; the CRC32 covers all bytes before it, so a
  write torn between old and new bytes reads as `:corrupt` instead of parsing as a chimera —
  expert review 2026-10-10 R2-5). TWO intent slots, because a retry flush records its own
  intent BEFORE its PUT: a first flush whose PUT landed but whose result was never stamped, then a
  retry that overwrites the single slot and 412s (the object is still the first one's), then a
  crash — the surviving intent matched nothing and a good copy was quarantined (expert review
  2026-10-10 #R2-1 of the fix-review). Recording a NEW intent demotes the current one to "previous";
  `Fork` adopts on a match with EITHER. TWO slots are a WINDOW, not a guarantee: a third attempt
  drops the oldest (expert review 2026-11-07 #23). A landed-but-unacked PUT followed by two attempts
  that each record an intent and fail before reaching the store falls out of it, which `Fork` used to
  read as a fork and quarantine. The live coordinator therefore also remembers the md5s its flush
  attempts recorded (`Fork.put_origin/3`'s `attempted`); the sidecar stays the only thing that
  survives a crash, and its format is unchanged (more slots would need a version byte, since every
  existing 177-byte record would read `:corrupt`).

  The same record carries the PUT INTENT: the plaintext md5 of the bytes about to be PUT, recorded
  durably BEFORE the PUT. If the process dies after the object landed but before the sidecar learned
  the new etag (the coordinator handles the task result later, in its mailbox), the next open finds
  the stored object's `fathom-md5` equal to the recorded intent and ADOPTS it instead of
  quarantining (`Fathom.Shard.Fork`). Equal md5 means the stored bytes are exactly a snapshot of
  this node's own lineage, so adopting can never serve or flush over a peer's different data.

  `read/1` still reads the legacy format (a bare etag), so files written before this change keep
  working across an upgrade.
  """

  require Logger

  alias Fathom.Shard.Storage

  @record_magic "FPV1 "
  @etag_width 96
  @intent_width 32
  # magic + etag + " " + intent + " " + previous intent
  @crc_width 8
  @body_size 5 + 96 + 1 + 32 + 1 + 32
  # ... + " " + crc32 of everything before it (8 lowercase hex) + "\n"
  @record_size byte_size(@record_magic) + @etag_width + 1 + @intent_width + 1 + @intent_width + 1 +
                 @crc_width + 1

  @spec sidecar_path(String.t()) :: String.t()
  def sidecar_path(path), do: path <> ".etag"

  # "Derived from: no stored object." A real etag is a hex content hash, so this can never
  # collide with one. Written when a brand-new shard is born locally, so that "no object" is a
  # POSITIVE provenance claim rather than an absent sidecar (expert review 2026-08-01 #2).
  @no_object_sentinel "-"

  @spec write_no_object(String.t()) :: :ok | {:error, File.posix()}
  def write_no_object(path), do: write(path, @no_object_sentinel)

  @doc """
  Makes the sidecar read `:corrupt` (zero-length), so the next open quarantines the local copy and pulls
  the stored object instead of trusting the file. For a quarantine that moves the companions BEFORE the
  `.db` (`Quarantine.move_aside/2`): a crash between the two moves leaves a WAL-less `.db` at the live
  path, and a sidecar that still names the stored object would let the next open serve it warm
  (2026-12-04 review, the `Quarantine` lead). Best effort: a failed write only leaves things as they were.
  """
  @spec invalidate(String.t()) :: :ok | {:error, File.posix()}
  def invalidate(path), do: Fathom.FS.write(sidecar_path(path), "")

  # `:ok | {:error, posix}` (expert review 2026-11-07 #28). It always answered `:ok` and logged, so
  # `promote_pull/3` renamed a pulled `.db` into place with a stale or ABSENT sidecar (ENOSPC right
  # after a shard-sized pull is the realistic trigger) and a later warm open read `:corrupt` /
  # `:missing` / `{:diverged, ..}` and quarantined a lineage-correct copy. The result is the
  # caller's to act on: the open paths abort the open on `{:error, _}`.
  @spec write(String.t(), String.t() | nil) :: :ok | {:error, File.posix()}
  def write(_path, nil), do: :ok

  def write(path, etag) do
    # A plain write, deliberately NOT atomic_write ON THE PULL PATH: the sidecar has a single writer
    # (this coordinator) and is read only at open, before any writer exists, so no torn CONCURRENT
    # read is possible — and a torn PULL-path value after a crash merely reads as a mismatch ⇒ a
    # spurious, recoverable quarantine of an object with NO un-flushed local writes (the safe
    # direction). The temp+rename pattern costs ~5× more (two APFS-journaled metadata ops) on the
    # timed cold-open path. The FLUSH path uses write_durable/2 instead — see there for
    # why the same torn value is NOT recoverable once the local .db holds acked writes (#15).
    #
    # WRITES THE FIXED-WIDTH RECORD DIRECTLY (expert review 2026-10-12 #24). It used to write the
    # bare etag, so the first durable stamp after every open found a non-record file and converted
    # it with temp+rename — the very rename-loses-the-sidecar window the in-place format exists to
    # close, reopened on the first flush of each coordinator life. A record here makes every later
    # stamp a pwrite. Same one plain write, no fsync, so the cold-open cost is unchanged. An etag
    # that does not fit the record keeps the legacy bare form.
    bytes =
      case encode_record(etag, nil, nil) do
        {:ok, record} -> record
        :error -> etag
      end

    case Fathom.FS.write(sidecar_path(path), bytes) do
      :ok ->
        :ok

      {:error, reason} = error ->
        Logger.warning("etag sidecar write failed: #{inspect(reason)}")
        error
    end
  end

  # The DURABLE sidecar write, for the FLUSH path (expert review 2026-09-05 #15). The plain write
  # above is correct for the pull path, but after a periodic/drop flush PUT the sidecar names the
  # object the tenant's fsynced commits descend from. If it is still in the page cache when an OS
  # crash (kernel panic, power loss, hard VM reset) hits, the on-disk sidecar reverts to the OLD etag
  # (or empty) while the local .db holds NEWER acked writes — fork_evidence then reads a divergence
  # and quarantines the acked tail, serving the pre-PUT object. That is the RPO of node loss on the
  # one path durability.md documents as loss-free (disk intact). storage.ex applies this same
  # fsync+rename reasoning to every OBJECT file, but not to the file that decides whether the object
  # is trusted. Cost: two metadata ops and one fsync on a ~40-byte file, beside a full-object PUT.
  @spec write_durable(String.t(), String.t() | nil) :: :ok | {:error, File.posix()}
  def write_durable(_path, nil), do: :ok

  def write_durable(path, etag) do
    test_hook(:write_durable, path)
    durable_put(path, etag)
  end

  defp durable_put(path, etag) do
    case put_record(path, etag, nil) do
      :ok ->
        :ok

      {:error, reason} = error ->
        Logger.warning("durable etag sidecar write failed: #{inspect(reason)}")
        error
    end
  end

  @doc """
  The PERIODIC FLUSH's post-PUT stamp: names the new object and clears the intent, with a `pwrite`
  but NO fsync (expert review 2026-10-17 #32).

  The pre-PUT `record_intent/2` is already fsynced, so after any crash the sidecar on disk is at
  worst the record the flush wrote BEFORE its PUT: the previous etag plus an intent equal to the md5
  of the object that PUT stored. `Fork` adopts a stored object whose md5 matches a recorded intent,
  so a stamp lost to an OS crash is the SAME state the mailbox-gap crash already recovers from —
  adoption instead of quarantine. A second flush cannot leave the file behind its own PUT either: its
  intent record is an fsync of the SAME file, which persists whatever the first stamp left in the page
  cache, and it completes before the second PUT. (A crash-injection proof over two consecutive
  flushes is `Fathom.Shard.SidecarStampUnsyncedTest`.)

  The fsync is kept where the intent cannot ride: a sidecar that is not already an in-place
  fixed-width record, or an etag that does not fit one. Those take the durable path unchanged.
  Used by the flush task and, since expert review 2026-10-17 #13, the drop path's two post-PUT
  stamps (both drop routes record the same fsynced intent). `make_durable/1` and `Fork`'s adoption
  still fsync: neither follows an intent-recording PUT.
  """
  @spec stamp_after_put(String.t(), String.t() | nil) :: :ok
  def stamp_after_put(_path, nil), do: :ok

  def stamp_after_put(path, etag) do
    test_hook(:flush_stamp, path)
    sidecar = sidecar_path(path)

    with {:ok, record} <- encode_record(etag, nil, nil),
         true <- in_place_ok?(sidecar),
         :ok <- pwrite_nosync(sidecar, record) do
      :ok
    else
      _no_record_or_failed ->
        _ = durable_put(path, etag)
        :ok
    end
  end

  @doc """
  Durably record the plaintext md5 (hex) of the bytes about to be PUT, keeping the current etag
  (expert review 2026-10-10 #6). Called by the storage backend right before the PUT. A sidecar that
  is absent or corrupt is left alone — that open already fails closed, and an intent cannot make an
  unknown provenance known. Cleared by the next `write_durable/2`. An existing, different intent
  is kept as the "previous" slot (see the moduledoc: a retry must not erase an unresolved intent).
  """
  @spec record_intent(String.t(), String.t()) :: :ok
  def record_intent(path, md5_hex) when byte_size(md5_hex) == @intent_width do
    sidecar = sidecar_path(path)

    # Steady state (expert review 2026-10-10 #P5): the sidecar already holds a valid record, so ONE
    # read yields the etag, both intent slots and proof that the in-place pwrite is safe. The
    # general path below costs `read` + `read_intents` + `put_record`'s stat and read before the
    # write, on every flush. The pre-PUT fsync (pwrite_sync) and the demotion rule are unchanged,
    # and `encode_record` recomputes the CRC.
    case Fathom.FS.read(sidecar) do
      {:ok, @record_magic <> _ = bin} when byte_size(bin) == @record_size ->
        record_intent_in_place(sidecar, bin, md5_hex)

      _ ->
        record_intent_general(path, md5_hex)
    end
  end

  defp record_intent_in_place(sidecar, bin, md5_hex) do
    with {:ok, etag, intent, prev} <- parse_record(bin),
         demoted = demote(Enum.reject([intent, prev], &is_nil/1), md5_hex),
         {:ok, record} <- encode_record(etag, md5_hex, demoted),
         :ok <- pwrite_sync(sidecar, record) do
      :ok
    else
      # A record that does not parse (torn, bad CRC) is left alone, like an absent sidecar.
      :error ->
        :ok

      {:error, reason} ->
        Logger.warning("etag sidecar intent write failed: #{inspect(reason)}")
    end
  end

  # Legacy bare-format, absent, or otherwise non-record sidecar: the original read-then-put path.
  defp record_intent_general(path, md5_hex) do
    etag =
      case read(path) do
        {:ok, etag} -> etag
        :no_object -> @no_object_sentinel
        _ -> nil
      end

    with etag when is_binary(etag) <- etag,
         :ok <- put_record(path, etag, md5_hex, demoted_intent(path, md5_hex)) do
      :ok
    else
      nil ->
        :ok

      {:error, reason} ->
        Logger.warning("etag sidecar intent write failed: #{inspect(reason)}")
    end
  end

  # The intent a NEW intent displaces: the current one if it differs (it becomes "previous"), else
  # the existing previous (re-recording the same md5 must not lose an older unresolved one).
  defp demoted_intent(path, new_md5), do: demote(read_intents(path), new_md5)

  defp demote(intents, new_md5) do
    case intents do
      [^new_md5, prev] -> prev
      [^new_md5] -> nil
      [current | _] -> current
      [] -> nil
    end
  end

  @doc false
  # Test seam: only tests call this.
  @spec read_intent(String.t()) :: String.t() | nil
  def read_intent(path), do: path |> read_intents() |> List.first()

  @doc "Every unresolved PUT intent, newest first (at most two); `[]` for none or a legacy sidecar."
  @spec read_intents(String.t()) :: [String.t()]
  def read_intents(path) do
    case Fathom.FS.read(sidecar_path(path)) do
      {:ok, @record_magic <> _ = bin} ->
        case parse_record(bin) do
          {:ok, _etag, intent, prev} -> Enum.reject([intent, prev], &is_nil/1)
          :error -> []
        end

      _ ->
        []
    end
  end

  # Writes the fixed-width record. In place when the file already holds one (pwrite at 0 + fsync:
  # no rename to lose); otherwise temp+rename once, which converts a legacy sidecar. An etag that
  # does not fit the record (or has whitespace) falls back to the legacy bare format, which `read/1`
  # still understands — no intent can ride on it, so the gap stays open for such an etag only.
  defp put_record(path, etag, intent, prev_intent \\ nil) do
    case encode_record(etag, intent, prev_intent) do
      {:ok, record} ->
        sidecar = sidecar_path(path)

        if in_place_ok?(sidecar) do
          pwrite_sync(sidecar, record)
        else
          Storage.atomic_write(sidecar, record)
        end

      :error ->
        Storage.atomic_write(sidecar_path(path), etag)
    end
  end

  defp in_place_ok?(sidecar) do
    case Fathom.FS.stat(sidecar) do
      {:ok, %{size: @record_size}} -> match?({:ok, @record_magic <> _}, Fathom.FS.read(sidecar))
      _ -> false
    end
  end

  defp pwrite_sync(sidecar, record) do
    case :file.open(sidecar, [:read, :write, :raw, :binary]) do
      {:ok, fd} ->
        try do
          with :ok <- :file.pwrite(fd, 0, record), :ok <- :file.sync(fd) do
            # After the fsync: a test records "the durable image" here (see test_hook/2).
            test_hook(:synced, String.replace_suffix(sidecar, ".etag", ""))
          end
        after
          :file.close(fd)
        end

      {:error, _} = error ->
        error
    end
  end

  defp pwrite_nosync(sidecar, record) do
    case :file.open(sidecar, [:read, :write, :raw, :binary]) do
      {:ok, fd} ->
        try do
          :file.pwrite(fd, 0, record)
        after
          :file.close(fd)
        end

      {:error, _} = error ->
        error
    end
  end

  defp encode_record(etag, intent, prev_intent) do
    if byte_size(etag) in 1..@etag_width and etag =~ ~r/\A[^\s]+\z/ do
      {:ok,
       @record_magic <>
         String.pad_trailing(etag, @etag_width) <>
         " " <>
         String.pad_trailing(intent || "", @intent_width) <>
         " " <> String.pad_trailing(prev_intent || "", @intent_width)}
      |> with_crc()
    else
      :error
    end
  end

  defp with_crc({:ok, body}), do: {:ok, body <> " " <> crc_hex(body) <> "\n"}

  defp crc_hex(body) do
    body
    |> :erlang.crc32()
    |> Integer.to_string(16)
    |> String.downcase()
    |> String.pad_leading(@crc_width, "0")
  end

  # NEVER raises on a damaged record (expert review 2026-11-07 #70). The size guard alone is not
  # shape: the separator at byte 168 and the newline at byte 177 lie OUTSIDE the CRC's coverage
  # (it covers the 167-byte body), so damage to just those two bytes passed the guard and hit an
  # unguarded binary match — a `MatchError` out of `read/1`, which crash-looped the open (`{:open_failed,
  # %MatchError{}}` on every retry until an operator deleted `<id>.db.etag`) and killed the flush
  # task in `record_intent_in_place/3` every interval. A record that does not parse is `:error`,
  # which `read/1` maps to `:corrupt` (a recoverable quarantine, the safe direction) and
  # `record_intent/2` leaves alone (the stamp after the PUT then rewrites the whole record).
  defp parse_record(bin) when byte_size(bin) == @record_size do
    case bin do
      <<body::binary-size(@body_size), " ", crc::binary-size(@crc_width), "\n">> ->
        if crc_hex(body) == crc, do: parse_body(body), else: :error

      _damaged_separator_or_newline ->
        :error
    end
  end

  defp parse_record(_), do: :error

  defp parse_body(body) do
    case body do
      <<@record_magic, etag::binary-size(@etag_width), " ", intent::binary-size(@intent_width),
        " ", prev::binary-size(@intent_width)>> ->
        case String.trim_trailing(etag) do
          "" -> :error
          etag -> {:ok, etag, blank_nil(intent), blank_nil(prev)}
        end

      _not_a_record_body ->
        :error
    end
  end

  defp blank_nil(field) do
    case String.trim_trailing(field) do
      "" -> nil
      value -> value
    end
  end

  # A record that does not parse is a torn/garbled sidecar: same safe direction as an empty one.
  defp read_record(bin) do
    case parse_record(bin) do
      {:ok, @no_object_sentinel, _intent, _prev} -> :no_object
      {:ok, etag, _intent, _prev} -> {:ok, etag}
      :error -> :corrupt
    end
  end

  @doc """
  Re-write the sidecar DURABLY with whatever it currently says (expert review 2026-09-29 #14).

  The open paths write the sidecar with plain `write/2` — making every open pay the fsync was
  measured at +24–28% cold_open_p50. That plain write is safe only while the local `.db` holds
  nothing newer than the object it names; the coordinator calls this on the shard's FIRST write
  after open, so the sidecar is on disk before acked writes can depend on it. An absent/corrupt
  sidecar is left alone (the open path already decided what that means).
  """
  @spec make_durable(String.t()) :: :ok
  def make_durable(path) do
    test_hook(:make_durable, path)

    # The write's failure is logged by `durable_put/2`; there is no open to abort here (the first
    # write is already acked), so the result is dropped.
    _ =
      case read(path) do
        {:ok, etag} -> write_durable(path, etag)
        :no_object -> write_durable(path, @no_object_sentinel)
        _ -> :ok
      end

    :ok
  end

  # TEST SEAM (expert review 2026-10-17 #5): the durable sidecar writes now run OFF the coordinator
  # (the flush task, and the first-write `sidecar_task`), so the only way to prove the coordinator
  # keeps answering while one is in flight is to hold it there. A test sets
  # `:provenance_write_hook` to a function of `(stage, path)`; it runs BEFORE the write and may
  # block. One env read beside an fsync; unset in every real run. Stages: `:write_durable`,
  # `:make_durable`, `:flush_stamp` (the unsynced post-PUT stamp, which runs AFTER the PUT landed) and
  # `:synced` (right after an fsync'd in-place write; lets a test capture the durable image).
  defp test_hook(stage, path) do
    case Application.get_env(:fathom, :provenance_write_hook) do
      fun when is_function(fun, 2) -> fun.(stage, path)
      _ -> :ok
    end

    :ok
  end

  @spec read(String.t()) :: {:ok, String.t()} | :no_object | :missing | :corrupt
  def read(path) do
    case Fathom.FS.read(sidecar_path(path)) do
      # A zero-length sidecar is a TORN WRITE, not "no provenance" (expert review
      # #12): File.write is O_TRUNC and power loss classically leaves the truncated
      # empty file. Mapping it to :missing fell through to the legacy adopt-current
      # branch — the exact clobber the sidecar exists to prevent. Corrupt routes to
      # quarantine instead (spurious but recoverable, the safe direction).
      {:ok, ""} -> :corrupt
      # An explicit "born locally against no stored object" claim (2026-08-01 #2) — distinct
      # from an absent sidecar, which means unknown provenance.
      {:ok, @no_object_sentinel} -> :no_object
      {:ok, @record_magic <> _ = bin} -> read_record(bin)
      {:ok, etag} -> {:ok, etag}
      # A truly ABSENT sidecar is now UNKNOWN provenance, not "legacy, trust it". Every file
      # this node creates carries a sidecar — a pulled object gets the object's etag, a
      # born-empty shard gets the sentinel — so an absent one is a file fathom did not write
      # here: a pre-provenance legacy copy, or a planted one.
      {:error, :enoent} -> :missing
      # Unreadable (eacces/eio/...) is unknown provenance, same safe direction.
      {:error, _} -> :corrupt
    end
  end
end
