import os, glob
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

def read_csv_fast(filename):
    """
    Fast CSV loader with tolerant fallback.
    - Try pyarrow with usecols (fast path).
    - If columns differ / pyarrow not available, fall back to C engine and normalize.
    """
    # filename = Path(filename)
    usecols = ["timestamp", "reason", "arg"]

    # Fast path: pyarrow + usecols
    try:
        df = pd.read_csv(filename)
    except Exception:
        # Fallback: C engine; read whole CSV, then select/normalize
        df = pd.read_csv(
            filename,
        )
        # Case-insensitive mapping to expected columns
        lower_map = {c.lower(): c for c in df.columns}
        missing = [c for c in usecols if c not in lower_map]
        if missing:
            raise ValueError(
                f"{filename} missing required columns {missing}. Found: {list(df.columns)}"
            )
        df = df[[lower_map[c] for c in usecols]]

    # Enforce numeric dtypes and drop bad rows
    df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce")
    df["arg"]       = pd.to_numeric(df["arg"], errors="coerce")
    df = df.dropna(subset=["timestamp", "arg"])
    df["timestamp"] = df["timestamp"].astype("int64")
    df["arg"]       = df["arg"].astype("int64")

    return df
def load(path):
    """
    Always pass a CSV path.
    - If <path>.parquet exists and is up-to-date, load it.
    - Otherwise read CSV, write <path>.parquet (i.e., filename.csv.parquet), and return the CSV DataFrame.
    """
    path = Path(path)  # CSV path
    # print("Loading", path)
    parquet_path = Path(str(path) + ".parquet")  # e.g., file.csv.parquet

    csv_mtime = path.stat().st_mtime if path.exists() else None
    pq_mtime  = parquet_path.stat().st_mtime if parquet_path.exists() else None

    # Prefer parquet if present and at least as new as the CSV
    if pq_mtime and (not csv_mtime or pq_mtime >= csv_mtime):
        try:
            print("Loading parquet", parquet_path)
            return pd.read_parquet(parquet_path, engine="pyarrow")
        except Exception:
            # If parquet is corrupted or engine missing, fall back to CSV -> (re)write parquet
            pass
    print("Loading CSV", path)
    # CSV path is the source of truth here
    df = read_csv_fast(path)
    print("OK", df)

    # Try to persist a parquet sidecar for next runs
    try:
        df.to_parquet(parquet_path, engine="pyarrow", compression="zstd", index=False)
    except Exception:
        try:
            df.to_parquet(parquet_path, engine="pyarrow", compression="snappy", index=False)
        except Exception:
            try:
                df.to_parquet(parquet_path, engine="fastparquet", compression="zstd", index=False)
            except Exception:
                # last resort: uncompressed parquet
                df.to_parquet(parquet_path, index=False)
    return df




# --- Generic operation latency analysis -----------------------------------
def create_operation_config(
    start_reason: str,
    end_reason: str,
    filename_prefix: str,
    phase_defs: list = None
):
    """
    Create a configuration dictionary for analyzing a specific operation type.
    
    Args:
        start_reason: Reason string marking operation start (e.g., "SubscribeBrokerStarted")
        end_reason: Reason string marking operation end (e.g., "SubscribeBrokerDone")
        filename_prefix: Prefix for trace files (e.g., "subscribe_", "climembership_")
        phase_defs: Optional list of (start_reason, end_reason, tag) tuples for micro-phases
    
    Returns:
        dict with operation configuration
    """
    return {
        "start_reason": start_reason,
        "end_reason": end_reason,
        "filename_prefix": filename_prefix,
        "phase_defs": phase_defs or []
    }


# Predefined operation configurations
SUBSCRIBE_CONFIG = create_operation_config(
    start_reason="SubscribeBrokerStarted",
    end_reason="SubscribeBrokerDone",
    filename_prefix="subscribe_",
    phase_defs=[
        ("SubscribeBrokerChkNewMerkleTreeStarted", "SubscribeBrokerChkNewMerkleTreeDone", "new_merkle_ms"),
        ("SubscribeBrokerChkMerkleTreeStarted", "SubscribeBrokerChkMerkleTreeDone", "merkle_ms"),
        ("SubscribeBrokerChkUpdateTTPStarted", "SubscribeBrokerChkUpdateTTPDone", "update_ttp_ms"),
    ]
)



def filename_parser(fname: str, filename_prefix: str | list[str], param_names: list = None):
    """
    Generic filename parser.
    Supports either:
      - a single prefix (str): returns one file per match
      - a list of prefixes (list[str]): intended for correlated files (pub/sub/broker) that
        share the same suffix; grouping is handled by filter_operation_files.

    Args:
        fname: Full file path
        filename_prefix: Expected prefix or list of prefixes
        param_names: Parameter names to extract from the shared suffix
                     Default for subscribe: ["pre_count"]
                     For climembership: ["n_sub", "n_topics"]

    Returns:
        dict with {filename, chk:bool, **params} or None if not matching.
        For single-prefix use: filename is a str.
        For multi-prefix grouping: filename will be a list[str] (set by filter_operation_files).
    """
    if param_names is None:
        param_names = ["pre_count"]  # default for subscribe
    
    if not os.path.basename(fname).endswith(".csv") or not os.path.basename(fname).endswith(".bin.csv"):
        return None
    base = os.path.basename(fname).replace(".bin.csv", "").replace(".csv", "")

    # Single prefix mode: parse one file
    if isinstance(filename_prefix, str):
        if not base.startswith(filename_prefix):
            return None
        tail = base[len(filename_prefix):]
        if tail.startswith("chk_") or tail.startswith("_chk_"):
            chk = True
            tail = tail[4:]
        else:
            chk = False
        parts = tail.split("_")
        if len(parts) < len(param_names):
            return None

        result = {"filename": fname, "chk": chk}
        try:
            for i, param_name in enumerate(param_names):
                result[param_name] = int(parts[i])
        except (ValueError, IndexError):
            return None
        # suffix_key is useful for grouping even in single mode
        result["_suffix_key"] = "_".join(parts)
        return result

    # List-of-prefixes mode: just check this file matches one of the prefixes,
    # and return its suffix_key. Actual grouping across all files happens in filter_operation_files.
    if isinstance(filename_prefix, list):
        matched = None
        for pfx in filename_prefix:
            if base.startswith(pfx):
                matched = pfx
                break
        if not matched:
            return None

        tail = base[len(matched):]
        if tail.startswith("chk_") or tail.startswith("_chk_"):
            chk = True
            tail_no_chk = tail[4:]
        else:
            chk = False
            tail_no_chk = tail

        parts = tail_no_chk.split("_")
        if len(parts) < len(param_names):
            return None
        # Parse params from the shared suffix (tail without prefix and chk_)
        result = {"filename": fname, "chk": chk}
        try:
            for i, param_name in enumerate(param_names):
                result[param_name] = int(parts[i])
        except (ValueError, IndexError):
            return None

        # Store keys used to group correlated files later
        # result["_prefix_used"] = matched
        # result["_suffix_key"] = tail  # keep chk_ in key so CHK/non-CHK group separately
        return result
    return None

def aggregate_runs(run_props):
    """
    Given all per-file properties for a run, build a single 'run' dict with:
    - aggregated n_pub / n_sub
    - one representative set of other parameters
    - list of filenames belonging to the run
    """
    base = dict(run_props[0])  # copy
    # Aggregate client counts however you define them
    base["filename"] = [p["filename"] for p in run_props]

    return base
def run_matches(run, filters):
    return all(run.get(k) == v for k, v in filters.items())

def extract_operation_latencies(params: dict, config: dict, include_phases: bool = False, group_by_arg: bool = False):
    """
    Single-file latency extractor.
    - No filtering here. Caller must pre-filter the file list.
    - Returns per-op latencies (start_reason → end_reason) and optional subphase durations.
    """
    # Optional metadata (do not filter on it)
    # Infer common param names from known prefixes when available
    if config["filename_prefix"] == "subscribe_":
        param_names = ["pre_count"]
    elif config["filename_prefix"] == "climembership_":
        param_names = ["n_sub", "n_topics"]
    elif config["filename_prefix"] == "climultiack_":
        param_names = ["n_sub"]
    else:
        param_names = None
    path = params["filename"]
    if type(path) is list:
        #load df and merge content
        df_list = [load(p) for p in path]
        df = pd.concat(df_list, ignore_index=True).sort_values("timestamp", kind="stable").reset_index(drop=True)
    else:
        # meta = filename_parser(path, config["filename_prefix"], param_names) or {"filename": path, "chk": False}
        df = load(path).sort_values("timestamp", kind="stable").reset_index(drop=True)
    reasons = df["reason"].to_numpy()
    ts = df["timestamp"].to_numpy()

    start_r = config["start_reason"]
    end_r   = config["end_reason"]

    starts_idx = np.flatnonzero(reasons == start_r)
    ends_idx   = np.flatnonzero(reasons == end_r)

    latencies_ms: list[float] = []
    phases: dict[str, list[float]] = {}

    # Always compute phases if requested and provided (for both CHK and non-CHK)
    if include_phases and config.get("phase_defs"):
        phases = {p[2]: [] for p in config["phase_defs"]}

    if not group_by_arg:
        # Sequential pairing
        end_cursor = 0
        for si in starts_idx:
            while end_cursor < ends_idx.size and ends_idx[end_cursor] <= si:
                end_cursor += 1
            if end_cursor >= ends_idx.size:
                break
            ei = ends_idx[end_cursor]
            end_cursor += 1

            latencies_ms.append((ts[ei] - ts[si]) / 1_000_000.0)

            if include_phases and config.get("phase_defs"):
                phase_slice = df.iloc[si:ei+1]
                for s_r2, e_r2, tag in config["phase_defs"]:
                    try:
                        ps = phase_slice.loc[phase_slice["reason"] == s_r2, "timestamp"].iloc[0]
                        pe = phase_slice.loc[phase_slice["reason"] == e_r2, "timestamp"].iloc[0]
                        phases[tag].append((pe - ps) / 1_000_000.0)
                    except (IndexError, KeyError):
                        phases[tag].append(np.nan)
    else:
        # Arg-based pairing (robust to interleaving). Align phases to main latency order.
        needed = {start_r, end_r}
        if include_phases and config.get("phase_defs"):
            for s_r2, e_r2, _ in config["phase_defs"]:
                needed.add(s_r2); needed.add(e_r2)

        sub = df.loc[df["reason"].isin(needed), ["arg", "reason", "timestamp"]].copy()
        sub["timestamp"] = pd.to_numeric(sub["timestamp"], errors="coerce")
        sub["arg"]       = pd.to_numeric(sub["arg"], errors="coerce")
        sub = sub.dropna(subset=["timestamp", "arg"])
        if sub.empty:
            result = {"latencies_ms": [], "phases": phases, "n_samples": 0}
            result.update(params)
            return result
        sub["arg"] = sub["arg"].astype("int64")

        sub = sub.sort_values(["arg", "timestamp"], kind="stable")
        wide = sub.pivot_table(index="arg", columns="reason", values="timestamp", aggfunc="first", observed=False)
        
        # #fix for message ID wrap-around
        # sub = sub.sort_values(["timestamp"], kind="stable")
        # sub["arg"] = sub["arg"].astype("int64")
        # # Detect wrap-arounds: when arg decreases vs previous arg in time
        # arg_diff = sub["arg"].diff()
        # wrap_points = (arg_diff < 0)  # True when we wrapped
        # # cycle = 0,1,2,... increments every time arg jumps backwards
        # cycle = wrap_points.cumsum()
        # sub["arg_cycle"] = sub["arg"] + cycle * (sub["arg"].max() + 1)
        # print(sub["arg_cycle"])
        
        # # Now pivot on arg_cycle instead of arg
        # wide = sub.pivot_table(
        #     index="arg_cycle",
        #     columns="reason",
        #     values="timestamp",
        #     aggfunc="first",
        #     observed=False,
        # )


        # main latency
        if start_r in wide.columns and end_r in wide.columns:
            full_ns = wide[end_r] - wide[start_r]
            full_ns = full_ns.dropna()
            args_order = full_ns.index  # only args with both start & end
            latencies_ms = (full_ns / 1_000_000.0).to_numpy().tolist()
        else:
            args_order = wide.index
            latencies_ms = []

        # aligned phases
        if include_phases and config.get("phase_defs"):
            for s_r2, e_r2, tag in config["phase_defs"]:
                if s_r2 in wide.columns and e_r2 in wide.columns:
                    ns = (wide[e_r2] - wide[s_r2]).reindex(args_order) / 1_000_000.0
                    phases[tag] = ns.to_numpy().tolist()
                else:
                    phases[tag] = [np.nan] * len(latencies_ms)
    result = {
        **params,
        "latencies_ms": latencies_ms,
        "phases": phases,
        "n_samples": len(latencies_ms),
    }
    return result

def filter_operation_files(dir_pattern: str, filename_prefix: str | list[str], param_names: list | None, where: dict | None = None):
    """
    Filtering helper using filename_parser.
    - Single-prefix: returns list of metadata dicts with filename:str
    - Multi-prefix (correlated): groups files that share the same suffix; returns one dict per group
      with filename:list[str] ordered by filename_prefix order.

    Example (single):
      metas = filter_operation_files('.../subscribe_*.csv', 'subscribe_', ['pre_count'], where={'chk': True})

    Example (correlated):
      metas = filter_operation_files('.../*N_*.csv', ['pubN_', 'subN_', 'broker_'], ['n_pub','n_sub','msg_size'],
                                     where={'chk': True})
    """
    files = sorted(glob.glob(dir_pattern))
    if not files:
        return []

    # Single-prefix mode
    if isinstance(filename_prefix, str):
        metas = []
        for f in files:
            m = filename_parser(f, filename_prefix, param_names)
            if not m:
                continue
            if where and any(m.get(k) != v for k, v in where.items()):
                continue
            metas.append(m)
        return metas

    # Multi-prefix mode
    if not isinstance(filename_prefix, list) or len(filename_prefix) == 0:
        return []

    # Parse all files and bucket by suffix_key
    buckets: dict[str, list[dict]] = {}
    for f in files:
        m = filename_parser(f, filename_prefix, param_names or [])
        if not m:
            continue
        key = m["_suffix_key"]
        buckets.setdefault(key, []).append(m)

    metas: list[dict] = []
    required = filename_prefix  # order matters
    required_set = set(required)

    for key, members in buckets.items():
        prefixes_present = {m["_prefix_used"] for m in members if "_prefix_used" in m}
        # Require all correlated roles present
        if prefixes_present != required_set:
            continue

        # Consistent chk across members (derived from suffix_key)
        chk = members[0]["chk"]
        if any(m["chk"] != chk for m in members):
            continue

        # Take params from first member (parsed from shared suffix)
        params = {k: v for k, v in members[0].items() if k not in {"filename", "chk", "_prefix_used", "_suffix_key"}}

        # Apply filters on the group-level metadata
        group_meta = {"chk": chk, **params}
        if where and any(group_meta.get(k) != v for k, v in where.items()):
            continue

        # Order filenames by the filename_prefix list order
        ordered_files = []
        # Build prefix->filename map
        by_prefix = {m["_prefix_used"]: m["filename"] for m in members}
        try:
            for p in required:
                ordered_files.append(by_prefix[p])
        except KeyError:
            # Missing required file; skip
            continue

        metas.append({
            "filename": ordered_files,  # list[str] of correlated files
            "chk": chk,
            **params,
        })

    return metas
def collect_operation_records(
    dir_pattern: str,
    config: dict,
    include_phases: bool = False,
    where: dict | None = None,
    group_by_arg: bool = False,
):
    """
    Collect records using filename-based filtering, then compute per-file latencies.

    Args:
        dir_pattern: Glob pattern for trace files
        config: Operation configuration dict
        include_phases: Whether to compute micro-phase durations
        where: Optional filename-based filters (e.g., {'chk': True, 'n_sub': 127})
        group_by_arg: Pair start/end by message id (arg) instead of sequential indices
    """
    # Infer param names for filtering from the same rules used by extract_operation_latencies
    if config["filename_prefix"] == "subscribe_":
        param_names = ["pre_count"]
    elif config["filename_prefix"] == "climembership_":
        param_names = ["n_sub", "n_topics"]
    elif config["filename_prefix"] == "climultiack_":
        param_names = ["n_sub"]
    else:
        param_names = None

    metas = filter_operation_files(dir_pattern, config["filename_prefix"], param_names, where=where)
    records = []
    for m in metas:
        rec = extract_operation_latencies(m["filename"], config, include_phases=include_phases, group_by_arg=group_by_arg)
        if rec:
            records.append(rec)
    return records

def get_throughputs(paths, timeframe, sort_by_ts: bool = False):
    """
    Compute (offered, achieved) throughput over a time window, possibly merging
    multiple CSV files (pub, sub, broker) belonging to the same run.

    Params
    ------
    paths : str or list[str]
        Path to a single CSV file, or list of CSVs to be merged.
    timeframe : float
        Number of seconds to measure after warmup cut.
    sort_by_ts : bool
        Set True if CSV rows may be unsorted by timestamp.

    Returns
    -------
    (offered_msgs_per_s, achieved_msgs_per_s)
    or (None, None) if no usable data.
    """

    timeframe_ns = int(timeframe * 1_000_000_000)

    # ---- 1) Load and merge ----
    if isinstance(paths, (list, tuple)):
        dfs = []
        for fname in paths:
            try:
                df_i = pd.read_csv(fname)
                # print(fname,
                #     "tmin", df_i["timestamp"].min(),
                #     "tmax", df_i["timestamp"].max(),
                #     "PublishFired", (df_i["reason"]=="PublishFired").sum(),
                #     "PubAckSent", (df_i["reason"]=="PubAckSent").sum())

            except Exception as e:
                print(f"Error loading {fname}: {e}")
                continue
            if not df_i.empty:
                dfs.append(df_i)

        if not dfs:
            return None, None

        df = pd.concat(dfs, ignore_index=True)
    else:
        try:
            df = pd.read_csv(paths)
        except Exception as e:
            print(f"Error loading {paths}: {e}")
            return None, None

    if df.empty:
        return None, None

    if sort_by_ts:
        df = df.sort_values("timestamp", kind="stable").reset_index(drop=True)

    # ---- 2) Warmup cut: drop first 100 PublishFired ----
    reason_np = df["reason"].to_numpy()
    pub_start_idx = np.flatnonzero(reason_np == "PublishFired")
    if pub_start_idx.size < 101:
        return None, None  # not enough warmup events

    cut_start_idx = int(pub_start_idx[100])
    df = df.iloc[cut_start_idx:]
    if df.empty:
        return None, None

    # ---- 3) Clip to timeframe window ----
    t0 = int(df["timestamp"].iat[0])
    cutoff = t0 + timeframe_ns
    df = df[df["timestamp"] <= cutoff]
    if df.empty:
        return None, None

    # Actual window length (ns → s)
    t_start = int(df["timestamp"].iat[0])
    t_end   = int(df["timestamp"].iat[-1])
    actual_s = (t_end - t_start) / 1_000_000_000.0
    if actual_s <= 0:
        return None, None

    # ---- 4) Count events ----
    sent_count     = ((df["reason"] == "PublishFired") | (df["reason"] == "PublishDropped")).sum()
    actual_count   = (df["reason"] == "PublishStarted").sum()
    received_count = (df["reason"] == "PubAckSent").sum()
    dropped_count  = (df["reason"] == "PublishDropped").sum()

    # You may want to use actual_count as "achieved";
    # for now I keep PubAckSent as in your original logic.
    offered  = sent_count    / actual_s
    achieved = received_count / actual_s

    # Debug if needed:
    print("Attempts:", sent_count, "Duration:", actual_s, "Offered THR:", sent_count / actual_s, 
          "Received:", received_count, "Achieved THR:", received_count / actual_s,
          "Dropped:", dropped_count, "Actual count:", actual_count)
    return offered, achieved

def max_sustainable_rate(
    series_dict,
    threshold: float = 0.95,
    use_achieved: bool = True,
):
    """
    series_dict: {msg_size: {set_rate: (offered, achieved)}}

    For each msg_size:
      - sort runs by set_rate ascending
      - walk them in order
      - keep the last run where achieved/offered >= ratio_threshold
      - stop at the first run where that ratio falls below threshold
      - return a dict {msg_size: max_sustainable_throughput},
        where throughput is the *actual* measured throughput
        (achieved or offered, depending on use_achieved).

    ratio_threshold: e.g. 0.95 means "achieved within 95% of offered"
    """
    result = {}

    for msg_size, rate_map in series_dict.items():
        # Collect (set_rate, offered, achieved)
        runs = []
        for set_rate, (offered, achieved) in rate_map.items():
            runs.append((float(set_rate), float(offered), float(achieved)))

        if not runs:
            continue

        # Sort by configured (set) rate
        runs.sort(key=lambda x: x[0])

        chosen_value = None

        for set_rate, offered, achieved in runs:
            if offered <= 0:
                continue
            ratio = achieved / offered

            if ratio >= threshold:
                # still in "good" region, update candidate
                chosen_value = achieved if use_achieved else offered
            else:
                # first time we see a bad ratio -> stop;
                # previous chosen_value is the max sustainable
                break

        if chosen_value is not None:
            result[msg_size] = chosen_value

    return result


def get_cpu_memory_overhead(
    folder_pattern: str = "0212_test_*",
    measurement_overhead_mb: float = 110.0,
    target_msg_size: int = 1000,
    target_rate: int = 100,
    pairs: list = (1, 5, 10, 20),
):
    """
    Aggregate multiple benchmark runs and plot maximum CPU time and memory usage
    for a fixed (msg_size, rate) configuration, comparing "chk" vs "non-chk"
    for different numbers of publishers/subscribers.

    Assumptions:
    - Each *node* has its own CPU log file (e.g., sub1, sub2, ..., pub1, ...).
    - Brokers are single nodes per run/scenario.
    - Subscriber-only runs: n_pub == 0, varying n_sub.
    - Publisher-only runs: n_sub == 0, varying n_pub.
    - Broker runs:
        * broker_pub: n_pub in {1,5,10,20}, n_sub == 1
        * broker_sub: n_sub in {1,5,10,20}, n_pub == 1

    The function:
    - Takes each node's CPU and memory as a separate sample
    - Flattens samples across runs and nodes
    - Computes mean and 95% CI
    - Produces a 4x2 grid of bar plots

    Parameters
    ----------
    folder_pattern : str
        Glob pattern for run folders (e.g. "1911_run_*").
    measurement_overhead_mb : float
        Constant memory overhead (in MB) to subtract from measured heap usage.
    target_msg_size : int
        Message size filter (bytes).
    target_rate : int
        Message rate filter (messages/second).
    verbose : bool
        If True, print basic progress information.

    Returns
    -------
    matplotlib.figure.Figure | None
        The created figure, or None if no matching folders are found.
    """
    from typing import Dict, List, Tuple

    import numpy as np
    import pandas as pd
    import matplotlib.pyplot as plt
    from scipy import stats

    BASE_LABEL = "Standard MQTT"
    CHK_LABEL = "MQTT-Chk"

    # ------------------------------------------------------------------
    # Helper functions
    # ------------------------------------------------------------------
    def _get_max_cpu_per_role(df: pd.DataFrame, role_prefix: str):
        """
        From a CPU dataframe, return a list of max CPU times (user+system) per node
        whose role starts with the given prefix (e.g., 'subscriber', 'publisher', 'broker').
        Each element of the list corresponds to one node (e.g., subscriber1, subscriber2, ...).
        """
        if "role" not in df.columns:
            return []
        sub_df = df[df["role"].astype(str).str.startswith(role_prefix)]
        if sub_df.empty:
            return []
        g = sub_df.groupby("role")
        cpu_cum = sub_df["user_time_s"].astype(float) + sub_df["system_time_s"].astype(float)
        cpu_delta = g.apply(lambda x: (x["user_time_s"].astype(float) + x["system_time_s"].astype(float)).iloc[-1]
                    - (x["user_time_s"].astype(float) + x["system_time_s"].astype(float)).iloc[0])

        wall_delta = g["ts_ns"].apply(lambda s: (float(s.iloc[-1]) - float(s.iloc[0])) / 1e9)
        return list(zip(cpu_delta.values, wall_delta.values))

    def _get_max_memory(csv_path: str) -> float:
        """Return adjusted max heap allocation in KB (measurement overhead subtracted)."""
        try:
            df = pd.read_csv(csv_path)
            if df.empty:
                return 0.0
            max_mem_mb = df["heap_alloc_bytes"].max() / (1024**2)
            return max(0.0, max_mem_mb - measurement_overhead_mb)
        except Exception as exc:
            print(f"[WARN] Error reading memory file {csv_path}: {exc}")
            return 0.0

    # def _compute_stats(values: List[Tuple[float, float]]):
    #     """
    #     Compute (mean_cpu, mean_mem) and half-width of 95% CI
    #     for a list of (cpu, mem) tuples. Empty lists -> zeros.
    #     """
    #     if not values:
    #         return (0.0, 0.0), (0.0, 0.0)

    #     cpu_vals = [v[0] for v in values if v[0] is not None]
    #     mem_vals = [v[1] for v in values if v[1] is not None]

    #     cpu_mean = float(np.mean(cpu_vals)) if cpu_vals else 0.0
    #     mem_mean = float(np.mean(mem_vals)) if mem_vals else 0.0

    #     cpu_ci = 0.0
    #     mem_ci = 0.0

    #     if len(cpu_vals) > 1:
    #         ci_low, ci_high = stats.t.interval(
    #             0.95, len(cpu_vals) - 1, loc=cpu_mean, scale=stats.sem(cpu_vals)
    #         )
    #         cpu_ci = ci_high - cpu_mean

    #     if len(mem_vals) > 1:
    #         ci_low, ci_high = stats.t.interval(
    #             0.95, len(mem_vals) - 1, loc=mem_mean, scale=stats.sem(mem_vals)
    #         )
    #         mem_ci = ci_high - mem_mean

    #     return (cpu_mean, mem_mean), (cpu_ci, mem_ci)

    def _attach_mem(samples: List[List[float]], mem_val: float):
        """
        Attach a memory value to the first sample with mem == None;
        if none is available, append a new (None, mem_val) sample.
        """
        for s in samples:
            if s[1] is None:
                s[1] = mem_val
                return
        samples.append([None, mem_val, None])

    def parse_benchmark_filename(filename):
        basename = os.path.basename(filename).replace(".bin.csv", "").replace(".csv", "")
        parts = basename.split("_")
        
        # Determine if it's a CPU file or memory file
        if parts[0] == "cpu":
            # cpu_1_5_100000_1000_1.csv or cpu_chk_1_5_100000_1000_1.csv
            chk = "chk" in basename
            offset = 2 if chk else 1
            return {
                "type": "cpu",
                "chk": chk,
                "n_pub": int(parts[offset]),
                "n_sub": int(parts[offset + 1]),
                "msg_size": int(parts[offset + 2]),
                "rate": int(parts[offset + 3]),
                "iterations": int(parts[offset + 4]),
                "filename": filename
            }
        elif parts[0] in ["pub", "sub", "broker"] or parts[0].startswith("pub") or parts[0].startswith("sub"):
            # New format: pub1_mem_1_1_10000_50_1.csv or pub1_chk_mem_1_1_10000_50_1.csv
            # or: broker_mem_1_1_10000_50_1.csv or broker_chk_mem_1_1_10000_50_1.csv
            
            # Extract node type and ID
            node_str = parts[0]
            if node_str.startswith("pub"):
                node_type = "pub"
                node_id = int(node_str[3:]) if len(node_str) > 3 else 0
            elif node_str.startswith("sub"):
                node_type = "sub"
                node_id = int(node_str[3:]) if len(node_str) > 3 else 0
            elif node_str == "broker":
                node_type = "broker"
                node_id = 0
            else:
                return None
            
            chk = "chk" in basename
            
            # Find where the numbers start (after "mem" or "chk_mem")
            if chk:
                offset = 3  # pub1_chk_mem_...
            else:
                offset = 2  # pub1_mem_...
            
            return {
                "type": "memory",
                "node_type": node_type,
                "node_id": node_id,
                "chk": chk,
                "n_pub": int(parts[offset]),
                "n_sub": int(parts[offset + 1]),
                "msg_size": int(parts[offset + 2]),
                "rate": int(parts[offset + 3]),
                "filename": filename
            }
        
        return None
    def _mean_cpu_mem_cpu_pct(samples):
        """
        samples: list of [cpu_time, wall_time_s, mem_mb]
        Returns (cpu_mean, cpu_pct_mean, mem_mean).
        """
        cpu_vals = []
        mem_vals = []
        pct_vals = []

        for s in samples:
            if not s:
                continue
            cpu = s[0]
            wall = s[2] if len(s) > 2 else None
            mem = s[1] if len(s) > 1 else None

            if cpu is not None:
                cpu_vals.append(float(cpu))
            if mem is not None:
                mem_vals.append(float(mem))
            if cpu is not None and wall is not None and wall > 0:
                pct_vals.append(100.0 * cpu / wall)

        # Helper to compute stats
        def compute_stats(vals):
            if not vals or len(vals) == 0:
                return {"mean": 0.0, "median": 0.0, "ci": 0.0}
            mean = float(np.mean(vals))
            median = float(np.median(vals))
            ci = 0.0
            if len(vals) > 1:
                ci_low, ci_high = stats.t.interval(
                    0.95, len(vals) - 1, loc=mean, scale=stats.sem(vals)
                )
                ci = ci_high - mean  # half-width
            return {"mean": mean, "median": median, "ci": ci}       
    
        return {
            "cpu_time": compute_stats(cpu_vals),
            "cpu_pct": compute_stats(pct_vals),
            "mem": compute_stats(mem_vals),
        }        

    def _fit_linear(x, y):
        # x and y must be numpy arrays
        # deg=1 → linear fit: y = a*x + b
        slope, intercept = np.polyfit(x, y, 1)
        return float(intercept), float(slope)

    def print_summary_and_overheads(all_runs_data, pairs):
        """
        Print:
        - For each role/direction: CPU time, CPU %, mem vs n (chk & standard)
        - Overhead of CHK vs Standard: constant + per-client (CPU time, CPU %, mem)
        """

        row_configs = [
            ("publisher",  "n_sub", "pub_vs_sub",    "Publisher OVH vs #Subscribers"),
            ("subscriber", "n_pub", "sub_vs_pub",    "Subscriber OVH vs #Publishers"),
            ("broker_pub", "n_pub", "broker_vs_pub", "Broker OVH vs #Publishers"),
            ("broker_sub", "n_sub", "broker_vs_sub", "Broker OVH vs #Subscribers"),
        ]
        metric_extractors = {
            "cpu_time": lambda s: _mean_cpu_mem_cpu_pct(s)["cpu_time"]["mean"],
            "cpu_pct":  lambda s: _mean_cpu_mem_cpu_pct(s)["cpu_pct"]["mean"],
            "mem":      lambda s: _mean_cpu_mem_cpu_pct(s)["mem"]["mean"],
        }        
        overheads={}
        ns = list(pairs)

        for role, vary_col, keyname, title in row_configs:
            data = all_runs_data[role][vary_col]
            print("\n===", title, "===")


            # 1) Print per-n summaries
            print("n\tMode\tCPU_time_s\tCPU_pct\tMem_MB")
            for n in ns:
                for chk in (False, True):
                    mode = "CHK" if chk else "Std"
                    samples = data[chk][n]
                    stats = _mean_cpu_mem_cpu_pct(samples)
                    cpu_mean = stats["cpu_time"]["mean"]
                    cpu_ci = stats["cpu_time"]["ci"]
                    cpu_pct_mean = stats["cpu_pct"]["mean"]
                    cpu_pct_ci = stats["cpu_pct"]["ci"]
                    mem_mean = stats["mem"]["mean"]
                    mem_ci = stats["mem"]["ci"]
                    print(f"{n}\t{mode}\t{cpu_mean:.3f} +- {cpu_ci:.3f}\t{cpu_pct_mean:.1f} +- {cpu_pct_ci:.1f}\t{mem_mean:.2f} +- {mem_ci:.2f}")

            for metric_name, extractor in metric_extractors.items():
                ys_std = np.array([extractor(data[False][n]) for n in ns], dtype=float)
                ys_chk = np.array([extractor(data[True][n]) for n in ns], dtype=float)

                const_std, slope_std = _fit_linear(ns, ys_std)
                const_chk, slope_chk = _fit_linear(ns, ys_chk)

                const_over = const_chk - const_std
                slope_over = slope_chk - slope_std

                overheads[(keyname, metric_name)] = (const_over, slope_over)

                # ---- Human-readable prints ----
                print(f"\n  Standard-only fit ({metric_name}):")
                print(f"    Constant term:   {const_std:.4f}")
                print(f"    Per-client term: {slope_std:.6f}")

                print(f"\n  CHK-only fit ({metric_name}):")
                print(f"    Constant term:   {const_chk:.4f}")
                print(f"    Per-client term: {slope_chk:.6f}")

                print(f"\n  Overhead ({metric_name}): CHK - Standard")
                print(f"    Constant overhead:   {const_over:.4f}")
                print(f"    Per-client overhead: {slope_over:.6f}")

            # ---- Memory evolution plots ----
            # Extract statistics for each n
            mem_std_mean, mem_std_median, mem_std_ci = [], [], []
            mem_chk_mean, mem_chk_median, mem_chk_ci = [], [], []
            cpu_std_mean, cpu_std_median, cpu_std_ci = [], [], []
            cpu_chk_mean, cpu_chk_median, cpu_chk_ci = [], [], []

            for n in ns:
                std_stats = _mean_cpu_mem_cpu_pct(data[False][n])
                chk_stats = _mean_cpu_mem_cpu_pct(data[True][n])
                
                mem_std_mean.append(std_stats["mem"]["mean"])
                mem_std_median.append(std_stats["mem"]["median"])
                mem_std_ci.append(std_stats["mem"]["ci"])
                
                mem_chk_mean.append(chk_stats["mem"]["mean"])
                mem_chk_median.append(chk_stats["mem"]["median"])
                mem_chk_ci.append(chk_stats["mem"]["ci"])
                
                cpu_std_mean.append(std_stats["cpu_pct"]["mean"])
                cpu_std_median.append(std_stats["cpu_pct"]["median"])
                cpu_std_ci.append(std_stats["cpu_pct"]["ci"])
                
                cpu_chk_mean.append(chk_stats["cpu_pct"]["mean"])
                cpu_chk_median.append(chk_stats["cpu_pct"]["median"])
                cpu_chk_ci.append(chk_stats["cpu_pct"]["ci"])
            
            
            # Memory plot
            plt.figure(figsize=(6, 4))
            plt.errorbar(ns, mem_std_mean, yerr=mem_std_ci, marker="o", 
                        label="Standard (mean±95%CI)", capsize=4, capthick=2)
            plt.errorbar(ns, mem_chk_mean, yerr=mem_chk_ci, marker="o", 
                        label="CHK (mean±95%CI)", capsize=4, capthick=2)
            plt.plot(ns, mem_std_median, marker="s", linestyle="--", 
                    label="Standard (median)", alpha=0.6)
            plt.plot(ns, mem_chk_median, marker="s", linestyle="--", 
                    label="CHK (median)", alpha=0.6)
            plt.xlabel("Number of clients")
            plt.ylabel("Memory (MB)")
            plt.title(title + " - Memory Usage")
            plt.grid(alpha=0.3)
            plt.legend(fontsize=8)
            plt.tight_layout()
            plt.show()
            #CPU Plot
            plt.figure(figsize=(6, 4))
            plt.errorbar(ns, cpu_std_mean, yerr=cpu_std_ci, marker="x", 
                        label="Standard (mean±95%CI)", capsize=4, capthick=2)
            plt.errorbar(ns, cpu_chk_mean, yerr=cpu_chk_ci, marker="x", 
                        label="CHK (mean±95%CI)", capsize=4, capthick=2)
            plt.plot(ns, cpu_std_median, marker="d", linestyle="--", 
                    label="Standard (median)", alpha=0.6)
            plt.plot(ns, cpu_chk_median, marker="d", linestyle="--", 
                    label="CHK (median)", alpha=0.6)
            plt.xlabel("Number of clients")
            plt.ylabel("CPU Load (%)")
            plt.title(title + " - CPU Usage")
            plt.grid(alpha=0.3)
            plt.legend(fontsize=8)
            plt.tight_layout()
            plt.show()


        def get_ov(role_key, metric):
            # default (0,0) if something is missing
            return overheads.get((role_key, metric), (0.0, 0.0))

        def latex_row(metric_label, metric_key, unit):
            # constant overheads: publisher, subscriber, broker
            pubC, _ = get_ov("pub_vs_sub", metric_key)
            subC, _ = get_ov("sub_vs_pub", metric_key)
            broC, _ = get_ov("broker_vs_sub", metric_key)  # choose broker_vs_sub as reference

            # per-subscriber overheads: broker (vs subs), publisher (vs subs)
            _, bro_sub_s = get_ov("broker_vs_sub", metric_key)
            _, pub_sub_s = get_ov("pub_vs_sub", metric_key)

            # per-publisher overheads: broker (vs pubs), subscriber (vs pubs)
            _, bro_pub_s = get_ov("broker_vs_pub", metric_key)
            _, sub_pub_s = get_ov("sub_vs_pub", metric_key)

            return (
                f"{metric_label} [{unit}] & "
                f"{pubC:.2f} & {subC:.2f} & {broC:.2f} & "
                f"{bro_sub_s:.2f} & {pub_sub_s:.2f} & "
                f"{bro_pub_s:.2f} & {sub_pub_s:.2f} \\\\"
            )

        lines = []
        lines.append(r"\begin{table*}[t]")
        lines.append(r"\centering")
        lines.append(r"\small")
        lines.append(r"\begin{tabular}{lcccccccc}")
        lines.append(r"\toprule")
        lines.append(
            r"& \multicolumn{3}{c}{Constant overhead} & "
            r"\multicolumn{2}{c}{Per-subscriber overhead} & "
            r"\multicolumn{2}{c}{Per-publisher overhead} \\"
        )
        lines.append(
            r"\cmidrule(lr){2-4}\cmidrule(lr){5-6}\cmidrule(lr){7-8}"
        )
        lines.append(
            r"Role & Publisher & Subscriber & Broker & Broker & Publisher & Broker & Subscriber \\"
        )
        lines.append(r"\midrule")

        # rows for CPU time, CPU %, Memory
        lines.append(latex_row("CPU time", "cpu_time", "s"))
        lines.append(latex_row("CPU load", "cpu_pct", r"\%"))
        lines.append(latex_row("Memory",   "mem",     "MB"))
        lines.append(r"%NOTE: Paper uses Memory values that are manually derived from the library's additional data structures. Values from this experiment include runtime overhead that is not dependent on the protocol features.")

        lines.append(r"\bottomrule")
        lines.append(r"\end{tabular}")
        lines.append(r"\caption{Memory and CPU cost of the three parties.}")
        lines.append(r"\label{tab:mqtt_chk_overhead}")
        lines.append(r"\end{table*}")

        print("\n\n===== LATEX TABLE =====\n")
        print("\n".join(lines))

        
        

    # ------------------------------------------------------------------
    # Find all run folders
    # ------------------------------------------------------------------
    run_folders = sorted(glob.glob(folder_pattern))
    print(f"Found {len(run_folders)} run folders: {run_folders}")

    # ------------------------------------------------------------------
    # Global data layout:
    # all_runs_data[role][vary_col][chk][n] -> list[[cpu, mem], ...]
    # ------------------------------------------------------------------

    row_configs = [
        ("publisher", "n_sub", "Publisher", "Subscribers"),
        ("subscriber", "n_pub", "Subscriber", "Publishers"),
        ("broker_pub", "n_pub", "Broker", "Publishers"),
        ("broker_sub", "n_sub", "Broker", "Subscribers"),
    ]

    all_runs_data: Dict[str, Dict[str, Dict[bool, Dict[int, List[List[float]]]]]] = {}
    for role, vary_col, _, _ in row_configs:
        all_runs_data.setdefault(role, {})
        all_runs_data[role][vary_col] = {
            False: {n: [] for n in pairs},
            True: {n: [] for n in pairs},
        }

    # ------------------------------------------------------------------
    # Process each run folder
    # ------------------------------------------------------------------
    for folder in run_folders:
        print(f"\nProcessing folder: {folder}")

        cpu_files = glob.glob(os.path.join(folder, "cpu_*.csv"))
        # print(len(cpu_files))
        mem_files = glob.glob(os.path.join(folder, "*_mem_*.csv"))
        
        cpu_meta = [parse_benchmark_filename(f) for f in cpu_files]
        cpu_meta = [m for m in cpu_meta if m is not None]
        # for m in cpu_meta:
        #     print(m)
        mem_meta = [parse_benchmark_filename(f) for f in mem_files]    
        mem_meta = [m for m in mem_meta if m is not None]
        cpu_df = pd.DataFrame(cpu_meta)
        mem_df = pd.DataFrame(mem_meta)
        if not cpu_df.empty:
            cpu_df = cpu_df[
                (cpu_df["msg_size"] == target_msg_size)
                & (cpu_df["rate"] == target_rate)
            ]

        if not mem_df.empty:
            mem_df = mem_df[
                (mem_df["msg_size"] == target_msg_size)
                & (mem_df["rate"] == target_rate)
            ]
        # ---------------- CPU ----------------
        for _, row in cpu_df.iterrows():
            n_pub = int(row["n_pub"])
            n_sub = int(row["n_sub"])
            chk = bool(row["chk"])
            filename = row["filename"]

            try:
                df_cpu = pd.read_csv(filename)
            except Exception as exc:
                print(f"[WARN] Cannot read CPU file {filename}: {exc}")
                continue

            # Publisher nodes: vary n_sub, n_pub == 1
            if n_pub == 1 and n_sub in pairs:
                for (cpu_val, wall_time) in _get_max_cpu_per_role(df_cpu, "publisher"):
                    all_runs_data["publisher"]["n_sub"][chk][n_sub].append([cpu_val, None, wall_time])

            # Subscriber nodes: vary n_sub, n_pub == 0
            if n_sub == 1 and n_pub in pairs:
                for (cpu_val, wall_time) in _get_max_cpu_per_role(df_cpu, "subscriber"):
                    all_runs_data["subscriber"]["n_pub"][chk][n_pub].append([cpu_val, None, wall_time])

            # Broker when varying n_pub (broker_pub): n_sub fixed to 1
            if n_sub == 1 and n_pub in pairs:
                for (cpu_val, wall_time) in _get_max_cpu_per_role(df_cpu, "broker"):
                    all_runs_data["broker_pub"]["n_pub"][chk][n_pub].append([cpu_val, None, wall_time])

            # Broker when varying n_sub (broker_sub): n_pub fixed to 1
            if n_pub == 1 and n_sub in pairs:
                for (cpu_val, wall_time) in _get_max_cpu_per_role(df_cpu, "broker"):
                    all_runs_data["broker_sub"]["n_sub"][chk][n_sub].append([cpu_val, None, wall_time])

        # ---------------- Memory ----------------
        for _, row in mem_df.iterrows():
            node_type = row["node_type"]
            n_pub = int(row["n_pub"])
            n_sub = int(row["n_sub"])
            chk = bool(row["chk"])
            filename = row["filename"]
            
            mem_val = _get_max_memory(filename)
            # Publisher memory (vary n_pub, n_sub == 1)
            if node_type == "pub" and n_pub == 1 and n_sub in pairs:
                samples = all_runs_data["publisher"]["n_sub"][chk][n_sub]
                _attach_mem(samples, mem_val)

            # Subscriber memory (vary n_sub, n_pub == 1)
            if node_type == "sub" and n_sub == 1 and n_pub in pairs:
                samples = all_runs_data["subscriber"]["n_pub"][chk][n_pub]
                _attach_mem(samples, mem_val)

            # Broker memory when varying n_pub (n_sub == 1)
            if node_type == "broker" and n_pub in pairs and n_sub == 1:
                samples = all_runs_data["broker_pub"]["n_pub"][chk][n_pub]
                _attach_mem(samples, mem_val)

            # Broker memory when varying n_sub (n_pub == 1)
            if node_type == "broker" and n_sub in pairs and n_pub == 1:
                samples = all_runs_data["broker_sub"]["n_sub"][chk][n_sub]
                _attach_mem(samples, mem_val)
    for t, v in all_runs_data.items():
        print(t, v)

    print_summary_and_overheads(all_runs_data, pairs)


def timeseries(
    dir_pattern: str, 
    config: dict,
    group_by: str = "pre_count",
    operation_name: str = "Operation",
    par_included: list = None,
    include_phases: bool = False,
    where: dict | None = None,
    pair_by_msg_id: bool = False,
):
    """
    Generic time series plot for any operation type.

    Args:
        dir_pattern: Glob pattern for trace files
        config: Operation configuration dict
        group_by: Parameter to group subplots by (e.g., "pre_count", "n_sub")
        operation_name: Display name for the operation
        par_included: Optional list of group values to include
        include_phases: Whether to plot phase breakdowns
        where: Optional filename-based filters (parsed by filename_parser)
        pair_by_msg_id: Use arg-based pairing (robust to interleaving)
    """
    records = collect_operation_records(
        dir_pattern, config,
        include_phases=include_phases,
        where=where,
        group_by_arg=pair_by_msg_id,
    )
    if not records:
        print(f"No {operation_name} records found.")
        return None

    from collections import defaultdict
    grouped = defaultdict(list)
    for rec in records:
        if group_by in rec:
            grouped[rec[group_by]].append(rec)

    return grouped
def place_labels(ax, xs, ys, fmt="{:.3f}",
                 base_offset=6, step=4, max_tries=100):

    fig = ax.figure
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()

    placed = []

    y_range = ax.get_ylim()[1] - ax.get_ylim()[0]
    pixel_to_data = y_range / ax.bbox.height
    x_range = ax.get_xlim()[1] - ax.get_xlim()[0]
    pixel_to_xdata = x_range / ax.bbox.width
    for i, (x, y) in enumerate(zip(xs, ys)):

        # Try offsets in this order:
        # up small, down small, up bigger, down bigger, ...
        for k in range(max_tries):

            direction = 1 if k % 2 == 0 else -1
            magnitude = base_offset + (k // 2) * step

            y_new = y + direction * magnitude * pixel_to_data

            # --- horizontal nudge (earlier + edge-aware) ---
            x_span = (max(xs) - min(xs)) if max(xs) != min(xs) else 1.0

            # start nudging earlier for crowded points
            x_shift = 0.0
            if k >= 4:
                # grows slowly with attempts
                mag = (1 + (k - 4) // 2) * 0.015 * x_span

                # if we are near the left edge, prefer shifting left
                if x <= min(xs) + 0.15 * x_span:
                    x_shift = -mag
                # near right edge, prefer shifting right
                elif x >= max(xs) - 0.15 * x_span:
                    x_shift = +mag
                else:
                    # otherwise alternate left/right
                    x_shift = -mag if (k % 4 in (0, 1)) else +mag
            if i == 0:
                x_shift -= 6 * pixel_to_xdata  # 10 px left
            elif i == len(xs) - 1:
                x_shift -= 12 * pixel_to_xdata   # 8 px left
            txt = ax.text(
                x + x_shift,
                y_new,
                fmt.format(y),
                ha="center",
                va="bottom" if direction > 0 else "top",
                fontsize=10,
                zorder=20
            )

            fig.canvas.draw()
            bbox = txt.get_window_extent(renderer=renderer)

            if not any(bbox.overlaps(prev) for prev in placed):
                placed.append(bbox)
                break

            txt.remove()
        
            
def plot_operation_summary(
    records: list,
    config: dict,
    group_by: str = "n_topics",
    operation_name: str = "Operation",
    filter_percentile: int = 100,
    ax = None,
    extraline=None,
):
    """
    Stacked area plot showing phase contributions to total latency.
    
    Args:
        records: List of dicts from extract_operation_latencies (with phases)
        config: Operation configuration dict
        group_by: Parameter for x-axis (e.g., "n_topics", "pre_count", "msg_size")
        operation_name: Display name for the operation
        filter_percentile: Percentile cutoff for outliers (default 100 = no filtering)
    """
    import matplotlib.pyplot as plt
    import matplotlib.cm as cm
    import matplotlib as mpl
    mpl.rcParams['hatch.linewidth'] = 1.6 
    if not records:
        print(f"No {operation_name} records found.")
        return None

    # Sort records by group_by parameter
    records = sorted(records, key=lambda r: r.get(group_by, 0))
    
    # Extract x values and compute mean latencies
    x_vals = []
    total_means = []
    phase_data = {}  # {phase_tag: [mean1, mean2, ...]}
    
    phase_tags = [tag for _, _, tag in config.get("phase_defs", [])]
    for tag in phase_tags:
        phase_data[tag] = []
    
    for rec in records:
        x_val = rec.get(group_by)
        if x_val is None:
            continue
            
        # Total latency (filtered by percentile)
        lats = np.asarray(rec.get("latencies_ms", []), float)
        if lats.size == 0:
            continue
        cutoff = np.percentile(lats, filter_percentile)
        lats_filtered = lats[lats <= cutoff]
        total_mean = float(np.nanmean(lats_filtered))
        
        x_vals.append(x_val)
        total_means.append(total_mean)
        
        # Phase means
        phases = rec.get("phases", {})
        for tag in phase_tags:
            phase_vals = np.asarray(phases.get(tag, []), float)
            if phase_vals.size > 0:
                # Filter aligned with latencies if same size
                if phase_vals.size == lats.size:
                    phase_vals = phase_vals[lats <= cutoff]
                phase_mean = float(np.nanmean(phase_vals))
                print(tag, phase_mean)
            else:
                phase_mean = 0.0
            phase_data[tag].append(phase_mean)
    
    if not x_vals:
        print("No valid data to plot.")
        return None
    
    # Generate consistent colors for phases
    # cmap = cm.get_cmap('tab10')
    # phase_colors = {tag: cmap(i % 10) for i, tag in enumerate(phase_tags)}
    # Use CMRmap and pick two grayscale-distant positions
    cmap = cm.get_cmap("CMRmap")

    # Two distant points in the colormap (dark vs light)
    cmr_dark = cmap(0.12)   # dark purple/blue region
    cmr_light = cmap(0.65)  # yellow region

    phase_colors = {
        phase_tags[0]: cmr_dark,
        phase_tags[1]: cmr_light,
    }    

    import matplotlib.colors as mcolors

    def to_grayscale(c):
        r, g, b, a = mcolors.to_rgba(c)  # robust: accepts any matplotlib color spec
        y = 0.2126*r + 0.7152*g + 0.0722*b  # perceptual luminance
        return (y, y, y, a)    
    # phase_colors = {tag: to_grayscale(col) for tag, col in phase_colors.items()}   
    # Define per-phase hatch patterns (distinct + light)
    hatches = ['///', '\\\\', 'xx', '..', '++', '--', 'oo', '**', '||', '//']
    phase_hatch = {tag: hatches[i % len(hatches)] for i, tag in enumerate(phase_tags)}

    
    # Create plot
    if ax is None:
        fig, ax = plt.subplots(figsize=(6, 5))
    
    cumulative = sum(np.array(phase_data[tag]) for tag in phase_tags) 
    if not np.allclose(cumulative, total_means):
        print("CUmulative", cumulative, "total_means",total_means)
        tofill = np.array(total_means)-cumulative
        # cumulative = tofill
        # ax.fill_between(x_vals, 0, tofill, alpha=0.2, color=phase_colors[phase_tags[0]])
    # Stacked area plot
   
    cumulative = np.zeros(len(x_vals))
    for i, tag in enumerate(phase_tags):
        values = np.array(phase_data[tag])
        if i==0:
            values = values+tofill
        ax.fill_between(
            x_vals, cumulative, cumulative + values,
            label=tag,
            color=phase_colors[tag],
            alpha=0.4,
            edgecolor=(0, 0, 0, 0.55),
            linewidth=1.0,
            zorder=1
        )
        ax.plot(
            x_vals, cumulative + values,
            color=(0, 0, 0, 0.35),
            linewidth=1.0,
            zorder=2
        )
        cumulative += values
    
        # ax.plot(x_vals, cumulative, marker='o', linestyle='')
    
    # Total latency line on top
    # ax.plot(x_vals, total_means, marker='o', linestyle='-', linewidth=2, 
            # markersize=6, color='darkblue', label='Total Latency', zorder=10)

    # Add confidence interval if provided via extraline
    if extraline is not None and 'total_ci' in extraline:
        total_cis = extraline['total_ci']
        ax.errorbar(x_vals, total_means, yerr=total_cis, marker='o', linestyle='-', 
                   linewidth=1.5, markersize=6, color='darkblue', label='Total Latency', 
                   zorder=10, capsize=5, capthick=2)
    else:
        ax.plot(x_vals, total_means, marker='o', linestyle='-', linewidth=1.5, 
                markersize=6, color='darkblue', label='Total Latency', zorder=10)

    # Annotations for total latency values
    h = max(total_means) * 0.2  # offset for text
    for x, y in zip(x_vals, total_means):
        ax.text(x, y+h, f'{y:.3f}', ha='center', va='center', fontsize=10)
    # place_labels(ax, x_vals, total_means)

        # Plot extra line if provided
    if extraline is not None and 'x' in extraline and 'y' in extraline:
        label = extraline.get('label', 'Reference')
        zorder_val = extraline.get('zorder', 5)
        ax.plot(extraline['x'], extraline['y'], marker='s', linestyle='--', 
                linewidth=2, markersize=5, color='darkred', label=label, zorder=zorder_val)
    if extraline is not None:
        ax.set_ylim(0, max(total_means)*1.2)
    else:
        ax.set_ylim(0, max(total_means)*1.1)

    x_min = min(x_vals)
    x_max = max(x_vals)
    x_span = x_max - x_min
    # ax.set_xlim(x_min - 0.06 * x_span, x_max + 0.02 * x_span)    
    ax.set_xlabel("Number of Subscribers")
    ax.set_ylabel(f"{operation_name} Time (ms)")
    # ax.set_title(f"{operation_name} Time vs {group_by.replace('_', ' ').title()}")
    ax.legend(loc='lower right', fontsize=9)
    ax.grid(axis='y', alpha=0.3)
    ax.set_xticks(x_vals)
    return ax

# Backward compatibility: keep old function names as wrappers
def collect_subscribe_records(dir_pattern: str):
    return collect_operation_records(dir_pattern, SUBSCRIBE_CONFIG)

def plot_subscribe_timeseries(dir_pattern: str = "subscribe_*.csv", include_phases: bool = False):
    return timeseries_plotting(dir_pattern, SUBSCRIBE_CONFIG, "pre_count", "Subscribe", include_phases)

def plot_subscribe_summary(dir_pattern: str = "subscribe_*.csv", kind: str = "bar"):
    return plot_operation_summary(dir_pattern, SUBSCRIBE_CONFIG, "pre_count", "Subscribe", kind, n_samples=10)

def new_timeseries(
        records: list, 
        config: dict,
        operation_name: str = "Operation",
        pair_by_msg_id: bool = True,
        include_phases: bool=False,
        parameters: dict = {},
    ):
    phase_colors = {}
    if include_phases and config.get("phase_defs"):
        import matplotlib.cm as cm
        phase_tags = [tag for _, _, tag in config["phase_defs"]]
        cmap = cm.get_cmap('tab10')  # or 'Set3', 'Paired', etc.
        for i, tag in enumerate(phase_tags):
            phase_colors[tag] = cmap(i % 10)

    if isinstance(records, dict):
        records = [records]

    fig, axes = plt.subplots(len(records), 1, figsize=(10, 4*len(records)), sharex=False)
    for singlerec in records:
        ax = axes if len(records) == 1 else axes[records.index(singlerec)]
        y = singlerec["latencies_ms"]
        n_samples = len(y)
        if n_samples == 0:
            print("No samples to plot.")
        x = np.arange(1, n_samples + 1)

        is_chk = bool(singlerec.get("chk"))
        label = f"{'CHK' if is_chk else 'Standard'} ({n_samples} ops)"
        color = 'coral' if is_chk else 'lightblue'
        ax.plot(x, y, marker='.', linestyle='-', alpha=0.6, label=label, color=color, markersize=3)

        # Average line and annotation
        avg = float(np.nanmean(y)) if len(y) else np.nan
        if not np.isnan(avg):
            ax.axhline(y=avg, color=color, linestyle='--', linewidth=1.5, alpha=0.8)
            x_text = x[-1] + max(1, int(0.02 * n_samples))
            ax.text(x_text, avg, f"{avg:.2f}ms", color=color, va='center', ha='left', fontsize=9,
                    bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=color, alpha=0.8))

        # Optional phases
        if include_phases and singlerec.get("phases"):
            for phase_tag, phase_times in singlerec["phases"].items():
                phase_y = np.asarray(phase_times, dtype=float)
                if phase_y.size == 0:
                    continue
                x_phase = np.arange(1, phase_y.size + 1)
                phase_color = phase_colors.get(phase_tag, 'gray')
                phase_label = f"{phase_tag}"
                ax.plot(x_phase, phase_y, marker='x', linestyle='--', alpha=0.5,
                        label=phase_label, markersize=2, color=phase_color)
                phase_avg = float(np.nanmean(phase_y))
                if not np.isnan(phase_avg):
                    ax.axhline(y=phase_avg, color=phase_color, linestyle=':', linewidth=1.2, alpha=0.6)
                    x_text_p = x_phase[-1] + max(1, int(0.02 * x_phase.size))
                    ax.text(x_text_p, phase_avg, f"{phase_avg:.2f}ms", color=phase_color, va='center', ha='left',
                            fontsize=9, bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=phase_color, alpha=0.8))
        # ax.set_title(f"Size: {singlerec['msg_size']}, Rate: {singlerec['msg_rate']}, CHK: {singlerec['chk']}")
        ax.set_title(singlerec.keys())
        ax.legend(fontsize=9, loc='best')
        ax.set_ylabel(f"{operation_name} Latency (ms)")
        ax.grid(alpha=0.8)

    # fig.suptitle(f"{operation_name} Latency; {parameters}", fontsize=14, y=0.995)
    # plt.tight_layout()
    # plt.savefig(f"{operation_name.lower()}_timeseries_subplots.pdf", format="pdf", bbox_inches="tight")
    # plt.show()
    # return fig

def violin(        
    records: list,
    config: dict,
    operation_name: str = "Operation",
    include_phases: bool = False,
    parameters: dict = {},
    filter_percentile: int = 99,
):
    """
    Plot violin distributions of latency results across multiple runs.
    
    records: list of dicts returned by extract_operation_latencies(...)
    config:  same config used for timeseries (ignored except for consistency)
    parameters: optional dict of parameters to display in the title
    """

    fig, ax = plt.subplots(figsize=(7, 5))

    filtered_data = []
    labels = []

    for rec in records:
        y = rec.get("latencies_ms", [])
        if len(y) == 0:
            continue

        # percentile cutoff
        cutoff = np.percentile(y, filter_percentile)
        y_filtered = [v for v in y if v <= cutoff]
        filtered_data.append(y_filtered)

        # build same style label as in timeseries function
        lbl = f"{rec.get('n_pub', '?')}P-{rec.get('n_sub', '?')}S"
        labels.append(lbl)

    if not filtered_data:
        print("No valid data for violin plot.")
        return

    ax.violinplot(
        filtered_data,
        showmedians=True,
        showextrema=True,
    )

    ax.set_xticks(range(1, len(filtered_data) + 1))
    ax.set_xticklabels(labels, rotation=45, ha="right")

    ax.set_ylabel("Latency (ms)")

    # build title consistent with timeseries plots
    param_str = ", ".join([f"{k}={v}" for k, v in parameters.items()])
    if param_str:
        ax.set_title(f"Latency Distribution ({filter_percentile}th pct filter)\n{param_str}")
    else:
        ax.set_title(f"Latency Distribution ({filter_percentile}th pct filter)")

    plt.tight_layout()
    plt.show()

from matplotlib.gridspec import GridSpec

def violin_with_phase_bars(
    recs,
    config: dict,
    title_prefix: str = "Latency",
    filter_percentile: int = 99,
):
    """
    Left: violin plot(s) of total latency (filtered by percentile)
    Right: stacked bar(s) of phase means whose sum == mean total latency (per run).
           Any leftover time is added to 'protocol'; if phases overlap and sum > total,
           all phases are scaled down so the stack height equals the total.

    recs: dict or list[dict] from extract_operation_latencies(...)
    """

    # Normalize input to a list
    if isinstance(recs, dict):
        recs = [recs]

    phase_order = [tag for _, _, tag in config.get("phase_defs", [])]
    proto_tag = "Protocol"

    # ===== MINIMAL CHANGE: Group by chk status =====
    grouped_by_chk = defaultdict(lambda: {"latencies": [], "run_totals": [], "run_phase_means": defaultdict(list)})

    for rec in recs:
        chk = rec.get("chk", False)
        lat = np.asarray(rec.get("latencies_ms", []), float)
        
        if lat.size == 0:
            continue
        
        # Merge all latencies for violin
        grouped_by_chk[chk]["latencies"].extend(lat.tolist())
        
        # Store this run's total mean
        cutoff = np.percentile(lat, filter_percentile)
        lat_filtered = lat[lat <= cutoff]
        grouped_by_chk[chk]["run_totals"].append(float(np.nanmean(lat_filtered)))
        
        # Store this run's phase means
        phases = rec.get("phases", {})
        for tag in phase_order:
            vals = np.asarray(phases.get(tag, []), float)
            if vals.size == lat.size:
                vals = vals[lat <= cutoff]
            if vals.size > 0 and not np.all(np.isnan(vals)):
                grouped_by_chk[chk]["run_phase_means"][tag].append(float(np.nanmean(vals)))

    # Now process grouped data instead of individual recs
    recs = []
    for chk in sorted(grouped_by_chk.keys()):
        data = grouped_by_chk[chk]
        recs.append({
            "chk": chk,
            "latencies_ms": data["latencies"],
            "phases": {tag: vals for tag, vals in data["run_phase_means"].items()},
            "_run_totals": data["run_totals"],  # Store for later
            "_is_grouped": True
        })
    # ===== END MINIMAL CHANGE =====


    all_lat_filtered = []   # list of arrays for violins
    all_phase_means = []    # list of dicts {phase_tag: final_mean}
    all_totals = []         # list of total_mean (from filtered latencies)
    labels = []             # x-axis labels
    overshoot_flags = []    # whether phases overshot total

    for rec in recs:
        lat = np.asarray(rec.get("latencies_ms", []), float)
        phases = rec.get("phases", {})

        if lat.size == 0:
            continue

        # ---- 1) Filter latencies for violin + total target ----
        cutoff = np.percentile(lat, filter_percentile)
        mask = lat <= cutoff
        lat_filtered = lat[mask]
        if lat_filtered.size == 0:
            continue

        total_mean = float(np.nanmean(lat_filtered))  # bar must sum to this

        # ---- 2) Raw phase means (on same subset when possible) ----
        raw_means = {}
        for tag in phase_order:
            vals = np.asarray(phases.get(tag, []), float)
            # if phases are aligned with latencies, mask them too
            if vals.size == lat.size:
                vals = vals[mask]
            if vals.size == 0 or np.all(np.isnan(vals)):
                m = 0.0
            else:
                m = float(np.nanmean(vals))
            raw_means[tag] = max(m, 0.0)

        # ---- 3) Adjust phases so sum <= total_mean, preferring equality ----
        threshold = 0.01 # only include phase if > threshold
        non_proto_tags = [t for t in phase_order if t != proto_tag]
        base_proto = raw_means.get(proto_tag, 0.0)
        sum_non_proto = sum(raw_means[t] for t in non_proto_tags)
        sum_all = sum_non_proto + base_proto
        overshoot = 0
        if sum_all > total_mean + 1e-9:
            overshoot = sum_all-total_mean 

        final_means = {}

        if sum_all <= 0:
            # degenerate case: nothing measured
            for t in phase_order:
                final_means[t] = 0.0

        else: #if sum_all <= total_mean + 1e-9:
            # We have leftover time not in phases -> add to protocol
            print(total_mean, sum_all)
            leftover = max(total_mean - sum_all, 0.0)
            for t in phase_order:
                if raw_means[t] > threshold:
                    final_means[t] = raw_means[t]
            proto_val = base_proto + leftover
            if proto_val >= threshold:
                final_means[proto_tag] = proto_val
        
        if proto_tag not in phase_order and final_means.get(proto_tag, 0.0) > 0.0:
            phase_order.append(proto_tag)
        
        # ---- 4) Store per-run info ----
        all_lat_filtered.append(lat_filtered)
        all_phase_means.append(final_means)
        all_totals.append(total_mean)
        labels.append(f"{'MQTT' if not rec.get('chk') else 'PubSubChk'}")
        overshoot_flags.append(overshoot)


    if not all_lat_filtered:
        print("No valid latency data for plotting.")
        return
    
    # ---- Filter phase_order to only include phases that appear in any record ----
    phases_to_keep = set()
    for pm in all_phase_means:
        phases_to_keep.update(pm.keys())
    
    phase_order = [tag for tag in phase_order if tag in phases_to_keep]

    # ---- 5a) Plot VIOLIN separately ----
    fig_vio, ax_vio = plt.subplots(figsize=(5, 5))
    positions = np.arange(1, len(all_lat_filtered) + 1)
    ax_vio.violinplot(
        all_lat_filtered,
        positions=positions,
        showmedians=True,
        showextrema=True,
    )
    from matplotlib.patches import Rectangle
    dummy_legend = ax_vio.legend(
        handles=[Rectangle((0,0),1,1, visible=False)],
        labels=[''],
        loc="upper center", 
        bbox_to_anchor=(0.5, -0.1),
        ncol=2, 
        frameon=False
    )

    ax_vio.set_xticks(positions)
    ax_vio.set_xticklabels(labels, rotation=0, ha="center")
    ax_vio.set_ylabel("Latency (ms)")
    ax_vio.set_ylim(bottom=0,
                    top=max([arr.max() for arr in all_lat_filtered])*1.05)
    # ax_vio.set_title(f"{title_prefix} distribution")

    # Annotate violin means
    for xpos, arr in zip(positions, all_lat_filtered):
        mean_val = np.mean(arr)
        ax_vio.text(
            xpos,
            mean_val,
            f"{mean_val:.2f} ms",
            ha="center",
            va="bottom",
            fontsize=9,
            color="black"
        )
    
    plt.tight_layout()
    
    plt.savefig("violin_plot.pdf", format="pdf", bbox_inches="tight")
    plt.show()

    # ---- 5b) Plot STACKED BARS separately ----
    proto_tag = "Protocol"
    # Build plotting order: 'protocol' first, then all the others
    plot_order = []
    if proto_tag in phase_order:
        print(proto_tag)
        plot_order.append(proto_tag)
    plot_order.extend([t for t in phase_order if t != proto_tag])


    if not phase_order:
        print("No phase data to plot bar chart.")
    else:
        fig_bar, ax_bar = plt.subplots(figsize=(4.5, 5))
        
        n = len(all_phase_means)
        spacing = 0.6
        x = np.arange(n) * spacing  # one bar per rec
        crypto_cmap = plt.get_cmap("plasma")
        cmap = [crypto_cmap(0.1), crypto_cmap(0.88), "lightblue"]
        color_map = {tag: cmap[i] for i, tag in enumerate(phase_order)}
        print(all_phase_means)
        all_phase_means[0]["Broker-side Validation"] = 0.0
        bottom = np.zeros(len(all_phase_means))
        # stacked segments
        for tag in plot_order:
            heights = np.array([pm.get(tag, 0.0) for pm in all_phase_means])
            ax_bar.bar(
                x,
                heights,
                width=0.3,
                bottom=bottom,
                color=color_map[tag],
                label=tag
            )
            bottom += heights

        # ---- Annotation: total mean on top of each bar ----
        for xpos, total, ov in zip(x, all_totals, overshoot_flags):
            ax_bar.text(
                xpos,
                total,
                f"{total:.2f} ms",
                ha="center",
                va="bottom",
                fontsize=9,
                color="black"
            )
            # ---- Overshoot warning annotation ----
            if ov:
                ax_bar.text(
                    xpos,
                    total * 1.15,
                    f"scaled (phase overlap) of{ov} ",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    color="red", 
                )

        ax_bar.set_xticks(x)
        ax_bar.set_xticklabels(labels, rotation=0, ha="center")
        ax_bar.set_ylabel("Mean duration (ms)")
        # ax_bar.set_title("Mean latency decomposition")
        ax_bar.set_ylim(bottom=0,
                    top=max([arr.max() for arr in all_lat_filtered])*1.05)
        
        # Legend at bottom with 2 rows, 2 columns
        ax_bar.legend(loc="upper center", bbox_to_anchor=(0.5, -0.1), 
                     ncol=2, frameon=False)
        
        plt.tight_layout()
        plt.savefig("stacked_bar_plot.pdf", format="pdf", bbox_inches="tight")
        plt.show()
    
    # ---- 5c) Combined plot ----
    fig = plt.figure(figsize=(9, 4))
    gs = GridSpec(1, 2, width_ratios=[5, 3])
    ax_vio_combined = fig.add_subplot(gs[0])
    ax_bar_combined = fig.add_subplot(gs[1])
    
    # Violin
    ax_vio_combined.violinplot(
        all_lat_filtered,
        positions=positions,
        showmedians=True,
        showextrema=True,
    )
    ax_vio_combined.set_xticks(positions)
    ax_vio_combined.set_xticklabels(labels, rotation=0, ha="center")
    ax_vio_combined.set_ylabel("Latency (ms)")
    ax_vio_combined.set_ylim(bottom=0,
                    top=max([arr.max() for arr in all_lat_filtered])*1.05)
    ax_vio_combined.set_title(f"{title_prefix} distribution")

    for xpos, arr in zip(positions, all_lat_filtered):
        mean_val = np.mean(arr)
        ax_vio_combined.text(
            xpos,
            mean_val,
            f"{mean_val:.2f} ms",
            ha="center",
            va="bottom",
            fontsize=9,
            color="black"
        )

    # Bars
    if phase_order:
        x = np.arange(n) * spacing
        bottom = np.zeros(len(all_phase_means))

        for tag in plot_order:
            heights = np.array([pm.get(tag, 0.0) for pm in all_phase_means])
            ax_bar_combined.bar(
                x,
                heights,
                width=0.4,
                bottom=bottom,
                color=color_map[tag],
                label=tag
            )
            bottom += heights

        for xpos, total, ov in zip(x, all_totals, overshoot_flags):
            ax_bar_combined.text(
                xpos,
                total,
                f"{total:.2f} ms",
                ha="center",
                va="bottom",
                fontsize=9,
                color="black"
            )
            if ov:
                ax_bar_combined.text(
                    xpos,
                    total * 1.15,
                    f"scaled (phase overlap) of{ov} ",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    color="red", 
                )

        ax_bar_combined.set_xticks(x)
        ax_bar_combined.set_xticklabels(labels, rotation=0, ha="center")
        ax_bar_combined.set_ylabel("Mean duration (ms)")
        ax_bar_combined.set_title("Mean latency decomposition")
        ax_bar_combined.set_ylim(bottom=0,
                        top=max([arr.max() for arr in all_lat_filtered])*1.05)
        ax_bar_combined.legend(loc="center left", bbox_to_anchor=(1.0, 0.5))

    plt.tight_layout()
    plt.savefig("violin_bars_plot.pdf", format="pdf", bbox_inches="tight")
    plt.show()


from collections import defaultdict

def comparisons_barplots(async_folder: str, sync_folder: str, mqtt_folder: str):
    from matplotlib.patches import Patch
    from scipy import stats  # Already imported

    ASYNC_CONFIG = create_operation_config(
        start_reason="PublishStarted", #add multiple start reasons
        end_reason="PubAckSent",
        filename_prefix=["pub1_", "sub1_", "broker_"],
        phase_defs=[
            ("PublishChkMetadataGenerationStarted", "PublishChkMetadataGenerationDone", "Pub-side Signature Gen."),
            # ("BrokerPublishRecvChkMetadataStarted", "BrokerPublishClockChkDone", "broker-side-validation"),
            # ("PublishSent", "PublishRecvStarted", "protocol"),
            # ("PublishSigValidationStarted", "PublishClockChkDone", "validation"),
            ("PubAckSigGenStarted", "PubAckSigGenDone", "Subscriber Ack Signature Gen."),
            ]
    )
    SYNC_CONFIG = create_operation_config(
        start_reason="PublishStarted", #add multiple start reasons
        end_reason="PubAckSent",
        filename_prefix=["pub1_", "sub1_", "broker_"],
        phase_defs=[
            ("PublishChkMetadataGenerationStarted", "PublishChkMetadataGenerationDone", "Pub-side Signature Gen."),
            ("BrokerPublishRecvChkMetadataStarted", "BrokerPublishRecvChkMetadataDone", "Broker-side Validation"),
            ("PublishSigValidationStarted", "PublishClockChkDone", "Sub-side Validation"),
            ("PubAckSigGenStarted", "PubAckSigGenDone", "Subscriber Ack Signature Gen."),
            ]
    )
    MQTT_CONFIG = create_operation_config(
        start_reason="PublishStarted",
        end_reason="PubAckSent",
        filename_prefix=["pub1_", "sub1_", "broker_"],
        phase_defs=[]  # No crypto phases for standard MQTT
    )
    file_parameters = ["n_pub", "n_sub", "msg_size", "msg_rate"]
    bars = {}
    
    configs_and_folders = [
        ("PubSubChk", ASYNC_CONFIG, async_folder, {"n_pub": 1, "n_sub": 1, "msg_size": 1000, "msg_rate": 100, "chk": True}),
        ("PubSubChk \n(Synchronous)", SYNC_CONFIG, sync_folder, {"n_pub": 1, "n_sub": 1, "msg_size": 1000, "msg_rate": 100, "chk": True}),
        ("MQTT", MQTT_CONFIG, mqtt_folder, {"n_pub": 1, "n_sub": 1, "msg_size": 1000, "msg_rate": 100, "chk": False}),
    ]
    
    for name, CONFIG, folder, filters in configs_and_folders:
        file_list = glob.glob(folder)
        properties = []
        for f in file_list:
            p = filename_parser(f, CONFIG["filename_prefix"], file_parameters)
            if not p:
                continue
            run_folder = f.split(os.sep)[-2]
            p["run_folder"] = run_folder
            properties.append(p)

        #group per run (correlated parameters)
        group_key_fields = ["n_pub", "n_sub", "msg_size", "msg_rate", "chk", "run_folder"]
        runs = defaultdict(list)
        for p in properties:
            key = tuple(p.get(k) for k in group_key_fields)
            runs[key].append(p)
        run_list = [aggregate_runs(ps) for ps in runs.values()]
        filtered_runs = [r for r in run_list if run_matches(r, filters)]

        all_totals = []
        all_protocols = []
        all_cryptos = []
        all_crypto_steps = defaultdict(list)
        # records = []

        for r in filtered_runs:
            print("Processing run with files:", r["filename"])
            a = extract_operation_latencies(
                r,                # params dict, with filename = [pub_file, sub_file, ...]
                CONFIG,
                include_phases=True,
                group_by_arg=True
            )

            phase_order = [tag for _, _, tag in CONFIG.get("phase_defs", [])]
            lat = np.asarray(a.get("latencies_ms", []), float)
            phases = a.get("phases", {})
            if lat.size == 0:
                continue

            # filtering
            cutoff = np.percentile(lat, 99)
            mask = lat <= cutoff
            lat_filtered = lat[mask]
            if lat_filtered.size == 0:
                continue

            total_mean = float(np.nanmean(lat_filtered))

            # phase means ----
            raw_means = {}
            for tag in phase_order:
                vals = np.asarray(phases.get(tag, []), float)

                if vals.size == lat.size:
                    vals = vals[mask]
                if vals.size == 0 or np.all(np.isnan(vals)):
                    m = 0.0
                else:
                    m = float(np.nanmean(vals))
                raw_means[tag] = max(m, 0.0)

            crypto_lat = sum(raw_means[t] for t in phase_order)
            protocol = max(total_mean - crypto_lat, 0.0)
            all_totals.append(total_mean)
            all_protocols.append(protocol)
            all_cryptos.append(crypto_lat)
            for tag in phase_order:
                all_crypto_steps[tag].append(raw_means[tag])

        if len(all_totals) > 1:
            total_ci = stats.sem(all_totals) * stats.t.ppf(0.975, len(all_totals) - 1)
        else:
            total_ci = 0.0
        
        crypto_steps_mean = {tag: np.mean(vals) for tag, vals in all_crypto_steps.items()}
        
        bars[name] = {
            "protocol": np.mean(all_protocols) if all_protocols else 0.0,
            "crypto": np.mean(all_cryptos) if all_cryptos else 0.0,
            "crypto_steps": crypto_steps_mean,
            "total_ci": total_ci
        }

    # Ensure standard MQTT has exactly zero crypto overhead
    if "MQTT" in bars and not bars["MQTT"].get("crypto_steps"):
        bars["MQTT"]["crypto"] = 0.0
        bars["MQTT"]["protocol"] = bars["MQTT"]["protocol"] + bars["MQTT"]["crypto"]

    import json
    folder = "../../../Results/"
    mqtt_df = json.load(open(folder+"MQTTI_AWS/1000.json"))
    
    # Calculate CI for MQTT-I normal rounds
    normal_count = mqtt_df["normal_rounds"]["end_to_end"]["count"]
    normal_stddev_us = mqtt_df["normal_rounds"]["end_to_end"]["stddev_us"]
    normal_sem = normal_stddev_us / np.sqrt(normal_count)
    normal_t_val = stats.t.ppf(0.975, normal_count - 1)
    normal_ci_ms = (normal_sem * normal_t_val) / 1000.0  # Convert to ms
    
    bars["MQTT-I"] = {
        "protocol": mqtt_df["normal_rounds"]['communication']['mean_us'] / 1000.0,
        "crypto": (mqtt_df["normal_rounds"]['publisher_crypto']['mean_us'] / 1000.0) + (mqtt_df['normal_rounds']['subscriber_crypto']['mean_us'] / 1000.0),
        "total_ci": normal_ci_ms
    }
    
    # Calculate CI for MQTT-I signature rounds
    sig_count = mqtt_df["signature_rounds"]["end_to_end"]["count"]
    sig_stddev_us = mqtt_df["signature_rounds"]["end_to_end"]["stddev_us"]
    sig_sem = sig_stddev_us / np.sqrt(sig_count)
    sig_t_val = stats.t.ppf(0.975, sig_count - 1)
    sig_ci_ms = (sig_sem * sig_t_val) / 1000.0  # Convert to ms
    
    bars["MQTT-I \n(sig. rounds)"] = {
        "protocol": (mqtt_df["signature_rounds"]['communication']['mean_us'] / 1000.0 + mqtt_df["normal_rounds"]['communication']['mean_us']/1000), 
        "crypto": (mqtt_df["signature_rounds"]['publisher_crypto']['mean_us'] / 1000.0)+(mqtt_df['signature_rounds']['subscriber_crypto']['mean_us'] / 1000.0)+(mqtt_df["normal_rounds"]['publisher_crypto']['mean_us'] / 1000.0) + (mqtt_df['normal_rounds']['subscriber_crypto']['mean_us'] / 1000.0), 
        "total_ci": sig_ci_ms
    }

    jedi_count = mqtt_df["normal_rounds"]["end_to_end"]["count"]
    jedi_stddev_us = mqtt_df["normal_rounds"]["end_to_end"]["stddev_us"]
    jedi_sem = jedi_stddev_us / np.sqrt(jedi_count)
    jedi_t_val = stats.t.ppf(0.975, jedi_count - 1)
    jedi_ci_ms = (jedi_sem * jedi_t_val) / 1000.0  # Convert to ms

    jedi_cached_df = json.load(open(folder+"JEDI/jedi_all.json"))
    bars["JEDI"] = {
        "protocol": jedi_cached_df["1000"]["communication"]["mean_us"] / 1000.0,
        "crypto": jedi_cached_df["1000"]["crypto"]["mean_us"] / 1000.0,
        "total_ci": jedi_ci_ms
    }
    
    # Explicit order: MQTT first, then the rest
    labels = ["MQTT", "PubSubChk", "PubSubChk \n(Synchronous)", "MQTT-I", "MQTT-I \n(sig. rounds)", "JEDI"]
    protocol_vals = [bars[k]["protocol"] for k in labels]
    crypto_vals    = [bars[k]["crypto"]   for k in labels]

    total_cis = [bars[k]["total_ci"] for k in labels]
    print(bars)
    crypto_steps_vals = {}
    for k in labels:
        if "crypto_steps" in bars[k]:
            crypto_steps_vals[k] = bars[k]["crypto_steps"]
    x = [i*0.5  for i in range(len(labels))]
    fig, ax = plt.subplots(figsize=(6, 4))
    # Base colors
    protocol_color = "lightblue"
    crypto_color   = "coral"   
    
    # Sub-phase colors (same for both async/sync, consistent crypto theme)
    subphase_names = list(crypto_steps_vals["PubSubChk \n(Synchronous)"].keys())
    crypto_cmap = plt.get_cmap("CMRmap")
    # colors = [0.15, 0.3, 0.5, 0.67, 1.0] #hot
    colors = [0.15, 0.37, 0.47, 0.75, 1.0] #CMRMap
    # colors = [0.1, 0.3, 0.6, 0.88, 1.0] #plasma

    if len(subphase_names) > 1:
        subphase_colors = {
            name: crypto_cmap(colors[i])
            for i, name in enumerate(subphase_names)
        }
    else:
        subphase_colors = {subphase_names[0]: crypto_cmap(0.6)}
    
    # Hatch patterns for sub-phases (subtle for color prints, distinct for B&W)
    hatch_patterns = ['X', '\\', '|', 'O', 'oo', '|', '-']
    subphase_hatches = {name: hatch_patterns[i % len(hatch_patterns)] 
                        for i, name in enumerate(subphase_names)}
    # Stacked bars with hatches for black & white printing
    b1 = ax.bar(x, protocol_vals, 0.3, label="Protocol", color=protocol_color, 
                hatch='/', edgecolor='white', linewidth=0)
    print("Protocol vals:", protocol_vals)
    crypto_bar_vals = []
    for i, (c, p) in enumerate(zip(crypto_vals, protocol_vals)):
        if c > 0:
            ax.bar(x[i], c, 0.3, bottom=p, color=crypto_color,
                   hatch='', edgecolor='white', linewidth=0)
        crypto_bar_vals.append(c)
    
    # Add single legend entry for crypto if any bar has crypto
    if any(c > 0 for c in crypto_vals):
        # Create invisible bar for legend
        ax.bar([], [], 0.3, label="Crypto (total)", color=crypto_color,
               hatch='\\', edgecolor='white', linewidth=0)
    
    totals = [p + c for p, c in zip(protocol_vals, crypto_vals)]
    ax.errorbar(x, totals, yerr=total_cis, fmt='none', ecolor='black',
                capsize=5, capthick=1, linewidth=1, zorder=10)

    for i, (xi, total, ci) in enumerate(zip(x, totals, total_cis)):
        height = total + ci + 0.05
        ax.text(xi, height, f'{total:.2f}ms', ha='center', va='bottom', fontsize=9)

    # Labels etc.
    h = protocol_vals[1]
    for title, phase in crypto_steps_vals["PubSubChk"].items():
        ax.bar(x[1], phase, 0.3, bottom=h,
                color=subphase_colors[title],
                hatch=subphase_hatches[title],
                edgecolor='white',
                linewidth=0)
        h += phase
    print("")
    h = protocol_vals[2]
    print(crypto_steps_vals["PubSubChk \n(Synchronous)"])
    for title, phase in crypto_steps_vals["PubSubChk \n(Synchronous)"].items():
        ax.bar(x[2], phase, 0.3, bottom=h,
                color=subphase_colors[title],
                hatch=subphase_hatches[title],
                edgecolor='white',
                linewidth=0)
        h += phase
        print("Synchronous",title, phase)
    # Add bracket annotations for crypto sub-phases
    # For PubSubChk (second bar at x[1])
    
    if "PubSubChk" in crypto_steps_vals and crypto_steps_vals["PubSubChk"]:
        crypto_start = protocol_vals[1]
        crypto_end = protocol_vals[1] + crypto_vals[1]
        bracket_x = x[1] + 0.125 + 0.02  # Right edge of bar + small offset
        # Vertical line
        tick_len = 0.08           # horizontal tick length
        # vertical spine x (to the RIGHT of the ticks)
        spine_x = bracket_x + tick_len
        # Vertical line
        ax.annotate(
            '',
            xy=(spine_x-0.01, crypto_start-0.045),
            xytext=(spine_x-0.01, crypto_end+0.045),
            arrowprops=dict(arrowstyle='-', lw=1.5, color='darkgrey')
        )
        # Bottom horizontal tick: from bar side (bracket_x) to spine_x
        ax.annotate(
            '',
            xy=(bracket_x, crypto_start),
            xytext=(spine_x, crypto_start),
            arrowprops=dict(arrowstyle='-', lw=1.5, color='darkgrey')
        )
        # Top horizontal tick: from bar side (bracket_x) to spine_x
        ax.annotate(
            '',
            xy=(bracket_x, crypto_end),
            xytext=(spine_x, crypto_end),
            arrowprops=dict(arrowstyle='-', lw=1.5, color='darkgrey')
        )
        # Text label, a bit to the right of the vertical line
        ax.text(
            spine_x,
            (crypto_start + crypto_end) / 2,
            '   Crypto',
            va='center',
            ha='left',
            fontsize=9,
            rotation=90,
        )
    # For PubSubChk (Synchronous) (third bar at x[2])
    if "PubSubChk \n(Synchronous)" in crypto_steps_vals and crypto_steps_vals["PubSubChk \n(Synchronous)"]:
        crypto_start = protocol_vals[2]
        crypto_end = protocol_vals[2] + crypto_vals[2]
        bracket_x = x[2] + 0.125 + 0.02  # Right edge of bar + small offset
        # Vertical line
        tick_len = 0.08           # horizontal tick length
        # vertical spine x (to the RIGHT of the ticks)
        spine_x = bracket_x + tick_len
        # Vertical line
        ax.annotate(
            '',
            xy=(spine_x-0.01, crypto_start-0.045),
            xytext=(spine_x-0.01, crypto_end+0.045),
            arrowprops=dict(arrowstyle='-', lw=1.5, color='darkgrey')
        )
        # Bottom horizontal tick: from bar side (bracket_x) to spine_x
        ax.annotate(
            '',
            xy=(bracket_x, crypto_start),
            xytext=(spine_x, crypto_start),
            arrowprops=dict(arrowstyle='-', lw=1.5, color='darkgrey')
        )
        # Top horizontal tick: from bar side (bracket_x) to spine_x
        ax.annotate(
            '',
            xy=(bracket_x, crypto_end),
            xytext=(spine_x, crypto_end),
            arrowprops=dict(arrowstyle='-', lw=1.5, color='darkgrey')
        )
        # Text label, a bit to the right of the vertical line
        ax.text(
            spine_x,
            (crypto_start + crypto_end) / 2,
            'Crypto',
            va='center',
            ha='left',
            fontsize=9,
            rotation=90,
        )        

    ax.set_xticks(x)
    # Adjust tick label positions for overlapping labels
    adjusted_labels = []
    for i, label in enumerate(labels):
        if label == "PubSubChk":
            # Shift left by adjusting the tick position
            adjusted_labels.append("")  # Hide default label
        elif label == "PubSubChk \n(Synchronous)":
            # Shift right by adjusting the tick position
            adjusted_labels.append("")  # Hide default label
        else:
            adjusted_labels.append(label)
    
    ax.set_xticklabels(adjusted_labels, rotation=0, ha="center")
    
    # Add custom positioned labels for PubSubChk variants
    ax.text(x[1] - 0.05, -0.033, "PubSubChk", ha='center', va='top', 
            transform=ax.get_xaxis_transform(), fontsize=10)
    ax.text(x[2] + 0.05, -0.033, "PubSubChk \n(Synchronous)", ha='center', va='top', 
            transform=ax.get_xaxis_transform(), fontsize=10)
    
    ax.set_ylabel("Latency (ms)")
    ax.set_ylim(0, max(protocol_vals[i] + crypto_vals[i] for i in range(len(labels))) * 1.07)
    # ax.set_title("End-to-end Latency Comparison (1KB, 100 msg/s)")
    handles = [
        Patch(facecolor=protocol_color, hatch='/', edgecolor='white', label="Protocol"),
        Patch(facecolor=crypto_color, hatch='', edgecolor='white', label="Crypto (total)")
    ]
    labels = ["Protocol", "Crypto (total)"]
    for name in subphase_names:
        handles.append(Patch(facecolor=subphase_colors[name], hatch=subphase_hatches[name],
                           edgecolor='white', label="  " + name))
        labels.append("  " + name)  # two spaces for indentation
    handles.insert(2, Patch(facecolor='none', edgecolor='none', label=""))
    labels.insert(2, "  -- Sub-phases --")


    leg = ax.legend(
        handles=handles,
        labels=labels,
        title="Latency Decomposition",
        loc="upper left",
        bbox_to_anchor=(0.01, 1.0),
        frameon=False,
    )


    # Second legend: our crypto breakdown (phases)
    # sub_handles = [
    #     Patch(facecolor=subphase_colors[name], label=name)
    #     for name in subphase_names
    # ]

    # leg2 = ax.legend(
    #     handles=sub_handles,
    #     title="Our crypto breakdown",
    #     loc="upper left",
    #     bbox_to_anchor=(1.02, 0.4),
    #     frameon=False,
    # )
    # ax.add_artist(leg1)
    ax.grid(axis="y", alpha=0.3)

    # plt.tight_layout()
    plt.savefig("latency_comparisons_barplot.pdf", format="pdf", bbox_inches="tight")
    plt.show()


def timeseries_plotting(
    grouped: dict,
    group_by: str = "pre_count",
    operation_name: str = "Operation",
    par_included: list = None,
    include_phases: bool = False,
    where: dict | None = None,
    pair_by_msg_id: bool = False,
):
    group_keys = sorted(grouped.keys())
    if par_included is not None:
        group_keys = [k for k in group_keys if k in par_included]
    n_subplots = len(group_keys)
    if n_subplots == 0:
        print("No valid configurations found.")
        return None

    fig, axes = plt.subplots(n_subplots, 1, figsize=(10, 4 * n_subplots), sharex=False)
    if n_subplots == 1:
        axes = [axes]

    for idx, group_val in enumerate(group_keys):
        ax = axes[idx]
        recs = grouped[group_val]

        # Determine which series to plot and legend policy
        chk_recs = [r for r in recs if r.get("chk")]
        base_recs = [r for r in recs if not r.get("chk")]

        # If only one record exists, just plot it and suppress legend
        to_plot = recs
        if len(recs) == 1:
            to_plot = recs
            show_legend = False
        else:
            to_plot = chk_recs + base_recs  # CHK first for readability
            show_legend = len(to_plot) > 1

        for rec in to_plot:
            y = rec["latencies_ms"]
            n_samples = len(y)
            if n_samples == 0:
                continue
            x = np.arange(1, n_samples + 1)

            is_chk = bool(rec.get("chk"))
            label = f"{'CHK' if is_chk else 'Standard'} ({n_samples} ops)" if show_legend else None
            color = 'coral' if is_chk else 'lightblue'

            ax.plot(x, y, marker='.', linestyle='-', alpha=0.6, label=label, color=color, markersize=3)

            # Average line and annotation
            avg = float(np.nanmean(y)) if len(y) else np.nan
            if not np.isnan(avg):
                ax.axhline(y=avg, color=color, linestyle='--', linewidth=1.5, alpha=0.8)
                x_text = x[-1] + max(1, int(0.02 * n_samples))
                ax.text(x_text, avg, f"{avg:.2f}ms", color=color, va='center', ha='left', fontsize=9,
                        bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=color, alpha=0.8))

            # Optional phases
            if include_phases and rec.get("phases"):
                for phase_tag, phase_times in rec["phases"].items():
                    phase_y = np.asarray(phase_times, dtype=float)
                    if phase_y.size == 0:
                        continue
                    x_phase = np.arange(1, phase_y.size + 1)
                    phase_color = 'darkgreen' if is_chk else 'darkblue'
                    phase_label = f"{phase_tag}" if show_legend else None
                    ax.plot(x_phase, phase_y, marker='x', linestyle='--', alpha=0.5,
                            label=phase_label, markersize=2, color=phase_color)
                    phase_avg = float(np.nanmean(phase_y))
                    if not np.isnan(phase_avg):
                        ax.axhline(y=phase_avg, color=phase_color, linestyle=':', linewidth=1.2, alpha=0.6)
                        x_text_p = x_phase[-1] + max(1, int(0.02 * x_phase.size))
                        ax.text(x_text_p, phase_avg, f"{phase_avg:.2f}ms", color=phase_color, va='center', ha='left',
                                fontsize=9, bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=phase_color, alpha=0.8))

        ax.set_ylabel(f"{operation_name} Latency (ms)")
        ax.set_xlabel("Operation Index")
        ax.set_title(f"{group_by}={group_val}")
        if show_legend:
            ax.legend(fontsize=9, loc='best')
        ax.grid(alpha=0.3)

    fig.suptitle(f"{operation_name} Latency by Configuration", fontsize=14, y=0.995)
    plt.tight_layout()
    plt.savefig(f"{operation_name.lower()}_timeseries_subplots.pdf", format="pdf", bbox_inches="tight")
    plt.show()
    return fig


def plot_max_throughput_vs_msg_size(
    series_dict,
    title="Max sustainable throughput vs message size",
    x_log=True,
    y_log=False,
):
    """
    Plot max sustainable throughput vs message size for multiple series.

    series_dict: dict[label -> dict[msg_size -> max_rate]]
      Example:
        {
          "CHK":      {1000: 2800, 10000: 6000},
          "Standard": {1000: 3500, 10000: 9000},
        }

    x_log, y_log: whether to use log scale on axes.
    """
    plt.figure(figsize=(6, 4))

    # For different markers/styles per line
    markers = ["o", "s", "D", "^", "v", "P", "X"]
    linestyles = ["-", "--", "-.", ":"]

    for i, (label, data) in enumerate(series_dict.items()):
        print(f"Plotting series '{label}' with data: {data}")
        if not data:
            continue

        # Sort by message size
        msg_sizes = sorted(data.keys())
        max_rates = [data[s] for s in msg_sizes]
        print(msg_sizes, max_rates)

        marker = markers[i % len(markers)]
        ls = linestyles[i % len(linestyles)]

        plt.plot(
            msg_sizes,
            max_rates,
            marker=marker,
            linestyle=ls,
            label=label,
        )

    plt.xlabel("Message size (bytes)")
    plt.ylabel("Max sustainable throughput (msg/s)")
    plt.title(title)

    if x_log:
        plt.xscale("log")
    if y_log:
        plt.yscale("log")

    plt.grid(True, linestyle="--", alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig("max_throughput_vs_msg_size.pdf", format="pdf", bbox_inches="tight")
    plt.show()