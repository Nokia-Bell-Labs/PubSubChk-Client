import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import glob
import os
from pathlib import Path
import json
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

def get_throughputs(filtered, timeframe, sort_by_ts=False):
    """
    Compute (offered, achieved) throughput per batch_size from CSV filename.

    Params
    ------
    filtered : pd.DataFrame with columns ['filename','batch_size']
    timeframe : float seconds to measure after warmup cut
    parallel : bool, process files in parallel (good when many files)
    sort_by_ts : bool, set True only if CSV rows may be unsorted by timestamp

    Returns
    -------
    dict: {batch_size: (offered_msgs_per_s, achieved_msgs_per_s)}
    """
    timeframe_ns = int(timeframe * 1_000_000_000)
    throughputs = {}

    def process_one(filename, batch_size):
        # Fast CSV read: only required cols, fixed dtypes, memory-mapped
        usecols = ["timestamp", "reason", "arg"]
        # Prefer plain int64 & string; category if not using pyarrow
        try:
            df = pd.read_csv(filename)
        except Exception as e:
            print(f"Error loading {filename}: {e}")
            return batch_size, None

        if df.empty:
            return batch_size, None

        if sort_by_ts:
            df = df.sort_values("timestamp", kind="stable").reset_index(drop=True)

        # Cut first 100 PublishFired
        reason_np = df["reason"].to_numpy()
        pub_start_idx = np.flatnonzero(reason_np == "PublishFired")
        if pub_start_idx.size < 101:
            return batch_size, None  # not enough warmup events
        cut_start_idx = int(pub_start_idx[100])
        df = df.iloc[cut_start_idx:]
        if df.empty:
            return batch_size, None

        # Clip to timeframe starting at first remaining row
        t0 = int(df["timestamp"].iat[0])
        cutoff = t0 + timeframe_ns
        df = df[df["timestamp"] <= cutoff]
        if df.empty:
            return batch_size, None

        # Actual window (ns → s)
        t_start = int(df["timestamp"].iat[0])
        t_end   = int(df["timestamp"].iat[-1])
        actual_s = (t_end - t_start) / 1_000_000_000.0
        if actual_s <= 0:
            return batch_size, None

        # Vectorized totals (no per-arg loop)
        sent_count     = ((df["reason"] == "PublishFired") | (df["reason"] == "PublishDropped")).sum()
        actual_count  = (df["reason"] == "PublishStarted").sum()
        received_count = (df["reason"] == "PubAckSent").sum()
        dropped_count  = (df["reason"] == "PublishDropped").sum()
        offered = sent_count / actual_s #change this back to sent_count to include drops
        achieved = received_count / actual_s
        #print(f"Rate{batch_size}: sent {sent_count}, actual {actual_count}, received {received_count}, dropped {dropped_count}")
        return batch_size, (offered, achieved)

    
    for _, row in filtered.iterrows():
        bs, result = process_one(row["filename"], row["batch_size"])
        if result is not None:
            throughputs[bs] = result

    return throughputs


def main():
    chk_files = sorted(glob.glob("old/trace_chk*.csv"), reverse=True)
    rows = list()
    for file in chk_files:
        properties = file.split("_")[2:]
        row = {"filename": file, "n_pub": properties[0], "n_sub": properties[1], "msg_size": properties[2], "batch_size": properties[3], "iterations": properties[4].split(".")[0]}
        rows.append(row)
    files = pd.DataFrame(rows)
    print("Files found", files)


    results = []
    detailed_results = []

    # filtered = files[(files["iterations"] == "1") & (files["batch_size"] == "250")]
    filtered = files[(files["iterations"] == "600")]
    # print(filtered)
    latency_list = []
    baseline_latency_list = []
    for _,f in filtered.iterrows():
        print("Processing file:", f['filename'])
        #size = os.path.basename(f).replace("trace_chk", "").replace(".csv", "")
        df = pd.read_csv(f['filename'])
        full_publish_latency, nocrypto_publish_latency = compute_metrics(df)
        latency_list += [(full_publish_latency, [t for t in range(0, len(full_publish_latency))])]
        print("Mean:", np.mean(full_publish_latency))
        detailed_latency, tags = compute_detailed_metrics(df)
        # find corresponding baseline
        base_file = f['filename'].replace("trace_chk", "trace")
        baseline = pd.read_csv(base_file) if os.path.exists(base_file) else None
        baseline_latency = compute_baseline(baseline) if baseline is not None else []
        baseline_latency_list += [(baseline_latency, [t for t in range(0, len(baseline_latency))])]

        results.append({
            'size': f["msg_size"],
            'chk': full_publish_latency,
            'chk_nc': nocrypto_publish_latency,
            'base': baseline_latency
        })
        dr = {tags[i]: detailed_latency[i] for i in range(len(tags))}
        detailed_means = {tags[i]: np.mean(dr[tags[i]]) for i in range(len(tags))}
        # print(detailed_means)
        detailed_results.append({"size": f["msg_size"], "data": detailed_means})
    
    throughputs = {}
    for size in files['msg_size'].unique():
        print(f"Msg {size}Bytes")
        filtered = files[(files["iterations"] == "600") & (files["msg_size"] == size)]
        print("FILTERED:",filtered)
        throughputs[size] = get_throughputs(filtered, timeframe=50)
    print(throughputs)
    plot_offered_achieved_throughput(throughputs, "CHK Offered VS Achieved Throughput")

    # --- Plotting ---
    fig, ax = plt.subplots(figsize=(5, 5))
    labels, d1_means, d2_means, d3_means = [], [], [], []

    for r in results:
        labels.append(r['size'])
        d1_means.append(pd.Series(r['chk']).mean())
        d2_means.append(pd.Series(r['chk_nc']).mean())
        d3_means.append(pd.Series(r['base']).mean())
    # Bar plot
    x = range(len(labels))
    width = 0.2
    #baseline
    ax.bar([i - width for i in x], d3_means, width-0.02, label='Baseline MQTT')
    ax.bar_label(ax.containers[-1], fmt='{:.2f}ms')
    #chk
    ax.bar(x, d1_means, width, label='MQTT-Chk')
    ax.bar_label(ax.containers[-1], fmt='{:.2f}ms')
    #chk no crypto
    ax.bar([i+width for i in x], d2_means, width+0.02, label='MQTT-Chk (async crypto)')
    ax.bar_label(ax.containers[-1], fmt='{:.2f}ms')

    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Latency (ms)")
    ax.set_xlabel("Message Size (bytes)")
    ax.set_title("PUBLISH Latency")
    ax.legend(loc='lower right')
    
    fig, ax = plt.subplots(figsize=(5, 5))
    for key, mean in detailed_results:
        ax.bar(key, mean, label=key)
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Latency (ms)")
    ax.set_xlabel("Message Size (bytes)")
    ax.set_title("PUBLISH Latency")
    ax.legend(loc='lower right')

    #latency over time
    s = [1000, 10000, 1000000]
    plot_latency_samples(latency_list, s, "CHK PUBLISH Latency over Time")
    plot_latency_samples(baseline_latency_list, s, "Regular PUBLISH Latency over Time")

    plot_latency_cdf(latency_list, s, "CHK PUBLISH Latency CDF")
    plot_latency_cdf(baseline_latency_list, s, "Regular PUBLISH Latency CDF")

    # plot_offered_achieved_throughput(baseline_throughputs, "Regular Offered VS Achieved Throughput")
    plt.show()
    
def plot_violin(results):
    # # Violin plot
    all_data = []
    all_labels = []
    fig, ax = plt.subplots(figsize=(5, 5))

    for r in results:
        for i, key in enumerate(['chk', 'chk_nc', 'base']):
            all_data.append(r[key])
            all_labels.append(f"{key}_{r['size']}")
    filter_percentile = 99
    filtered_data = []
    for bar in all_data:
        print(bar)
        t = np.percentile(bar, filter_percentile)
        filtered_data.append([latency for latency in bar if latency <= t])
    ax.violinplot(filtered_data, showmedians=False, showextrema=True)
    ax.set_xticks(range(1, len(all_labels)+1))
    ax.set_xticklabels(all_labels, rotation=45)
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Latency Distributions (Violin)")

    plt.tight_layout()

def plot_latency_samples(latency_list, s, title):
    '''
        LEGACY FUNCTION, use plot_latency_samples_2 instead
    '''
    print("Plotting latency samples")
    fig, ax = plt.subplots(len(s), figsize=(5, 5))
    window = int(10)
    q = 95
    for index, l in enumerate(latency_list):
        p95points = []
        rolling_means = []
        ax[index].plot(l[1], l[0], marker='.', linestyle='', label=f"{s[index]} bytes", color = 'grey')
        ax[index].axhline(y=[np.mean(l[0])], xmin=0, xmax=1, color='midnightblue', linestyle='--')
        ax[index].axhline(y=[np.percentile(l[0], q)], xmin=0, xmax=1, color='darkred', linestyle='--')
        ax[index].text(len(l[0])*1.05, np.mean(l[0]), f"Mean: {np.mean(l[0]):.2f} ms", color='midnightblue')
        ax[index].text(len(l[0])*1.05, np.percentile(l[0], q), f"P{q}: {np.percentile(l[0], q):.2f} ms", color='darkred')
        # ax[index].set_xticks(np.mean(l[0]))
        for i, sample in enumerate(l[0]):
            if i % window == 0:
                p95points+=[np.percentile([l[0][i:i+window]], q, axis=None, out=None, overwrite_input=False, method='linear')]
                rolling_means += [np.mean([l[0][i:i+window]])]
        ax[index].plot(range(0, len(l[0]), window), p95points, marker='', linestyle='-', color="darkred", label=f"Rolling P{q} {s[index]} bytes")
        ax[index].plot(range(0, len(l[0]), window), rolling_means, marker='', linestyle='-', markersize=4, color="midnightblue", label=f"Rolling Mean {s[index]} bytes")
        ax[index].set_xlabel("#samples")
        ax[index].set_ylabel("Latency (ms)")
        ax[index].legend(loc='upper left')
    fig.suptitle(title)

def plot_latency_samples_2(latency_list, s, title, *, window=1000, q=95, max_points=5000, include_tail=True):
    """
    latency_list: list of (y, x) pairs; each y and x are lists/arrays of same length
    s: labels per series (e.g., message sizes)
    title: figure title
    window: rolling window size (non-overlapping)
    q: percentile for rolling line (e.g., 95)
    max_points: draw at most this many scatter points (downsamples for speed)
    include_tail: plot last partial window as a point
    """
    n = len(latency_list)
    fig, axes = plt.subplots(n, figsize=(7, 2.8 * max(1, n)), constrained_layout=True)
    if n == 1:
        axes = np.array([axes])

    for idx, (y_vals, x_vals) in enumerate(latency_list):
        ax = axes[idx]

        # --- ensure 1D arrays & align lengths ---
        y = np.asarray(y_vals, dtype=float).ravel()
        x = np.asarray(x_vals, dtype=float).ravel()
        if x.size != y.size:
            # repair x if mismatched
            x = np.arange(y.size, dtype=float)

        # --- fast scatter: downsample to ~max_points ---
        step = max(1, y.size // max_points) if y.size else 1
        ax.plot(x[::step], y[::step],
                linestyle='',
                marker=',',  # single-pixel, very fast
                markersize=1,
                color='grey',
                antialiased=False,
                label=f"{s[idx]} bytes (1/{step} pts)")

        # --- global stats once ---
        if y.size:
            mean_y = float(y.mean())
            p_q = float(np.percentile(y, q, method='linear'))
            ax.axhline(mean_y, color='midnightblue', linestyle='--', linewidth=1)
            ax.axhline(p_q,    color='darkred',     linestyle='--', linewidth=1)

            x_text = x[-1] + max(1, int(0.02 * max(1, x.size)))
            ax.text(x_text, mean_y, f"Mean: {mean_y:.2f} ms", color='midnightblue', va='center')
            ax.text(x_text, p_q,    f"P{q}: {p_q:.2f} ms",   color='darkred',     va='center')

        # --- non-overlapping rolling windows (vectorized) ---
        if window > 1 and y.size >= window:
            n_full = (y.size // window) * window           # multiple of window
            if n_full >= window:
                y_full = y[:n_full]
                n_blocks = n_full // window
                y_blocks = y_full.reshape(n_blocks, window)

                rolling_means = y_blocks.mean(axis=1)
                rolling_pq = np.percentile(y_blocks, q, axis=1, method='linear')
                x_win = np.arange(n_blocks) * window

                mline, = ax.plot(x_win, rolling_means, linestyle='-', linewidth=1.2,
                                 color='midnightblue', label="Rolling Mean")
                pline, = ax.plot(x_win, rolling_pq,    linestyle='-', linewidth=1.2,
                                 color='darkred',     label=f"Rolling P{q}")
                mline.set_antialiased(False)
                pline.set_antialiased(False)

            # optional tail window
            if include_tail and n_full < y.size:
                tail = y[n_full:]
                x_tail = n_full
                ax.plot([x_tail], [float(tail.mean())], marker='o', ms=3, color='midnightblue')
                ax.plot([x_tail], [float(np.percentile(tail, q, method='linear'))], marker='o', ms=3, color='darkred')

        ax.set_xlabel("#samples")
        ax.set_ylabel("Latency (ms)")
        ax.legend(loc='upper left')

    fig.suptitle(title)
    plt.savefig(f"{title}-10000.pdf", format="pdf", bbox_inches="tight")



def plot_latency_cdf(latency_list, s, title):
    fig, ax = plt.subplots(3,1,figsize=(5, 5))
    for i, l in enumerate(latency_list):
        ax[i].ecdf(l[0], label=f"Msg size {s[i]} bytes")
        ax[i].set_xlabel("Latency (ms)")
        ax[i].set_ylabel("CDF")
        ax[i].grid()
        ax[i].legend(loc='upper left')
        ax2=ax[i].twinx()
        ax2.hist(l[0], bins=50, density=False, color='lightgrey', alpha=0.5)
        ax2.set_ylabel("Density (#samples)")
    fig.suptitle(title)

def compute_metrics(df):
    '''
        LEGACY FUNCTION
    '''
    df['timestamp'] = pd.to_numeric(df['timestamp'])
    df['arg'] = pd.to_numeric(df['arg'])
    
    chk_publish_latency_full = []  # publishStarted → pubacksent
    chk_publish_latency_nocrypto = []  # (publishStarted → pubacksent) without validation and crypto op

    # group by message ID
    for msg_id, group in df.groupby('arg'):
        if msg_id == 0:
            continue
        try:
            t_start = group.loc[group['reason'] == 'PublishStarted', 'timestamp'].values[0]
            t_end = group.loc[group['reason'] == 'PubAckSent', 'timestamp'].values[0]
            pub_latency = (t_end - t_start)
            chk_publish_latency_full.append(pub_latency/1000000)

            # subtract receiver internal processing time
            t_start = group.loc[group['reason'] == 'PublishRecvChkMetadataStarted', 'timestamp'].values[0]
            t_end = group.loc[group['reason'] == 'PublishClockChkDone', 'timestamp'].values[0]
            reduced = pub_latency - (t_end - t_start)
            chk_publish_latency_nocrypto.append(reduced/1000000)
        except IndexError:
            # print("Warning: Missing events for message ID", msg_id)
            # skip if any event is missing
            continue

    return chk_publish_latency_full, chk_publish_latency_nocrypto

def compute_detailed_metrics(df):
    df['timestamp'] = pd.to_numeric(df['timestamp'])
    df['arg'] = pd.to_numeric(df['arg'])


    op = [
        "PublishStarted", "PublishChkMetadataGenerationStarted", "PublishChkMetadataGenerationDone",
        "PublishSigValidationStarted", "PublishSigValidationDone", "PublishClockChkStarted",
        "PublishClockChkDone", "PubAckSigGenStarted", "PubAckSent"
    ]
    tag = ["Publish Start", "Pub Signature", "Broker", "Sig Validation", "Clock Check", "Puback sign"]
    all_op_latencies = [[] for _ in range(len(op) - 1)]

    for msg_id, group in df.groupby('arg'):
        if msg_id == 0:
            continue
        try:
            op_latencies = []
            for i in range(len(op) - 1):
                try:
                    t_start = group.loc[group['reason'] == op[i], 'timestamp'].values[0]
                    t_end = group.loc[group['reason'] == op[i + 1], 'timestamp'].values[0]
                    op_latencies.append(t_end - t_start)
                except IndexError:
                    op_latencies.append(np.nan)
            for idx, lat in enumerate(op_latencies):
                all_op_latencies[idx].append(lat)
        except IndexError:
            continue
    return all_op_latencies, tag


def compute_baseline(df):
    df['timestamp'] = pd.to_numeric(df['timestamp'])
    df['arg'] = pd.to_numeric(df['arg'])
    print(df)

    baseline_publish_latency = []
    for msg_id, group in df.groupby('arg'):
        if msg_id == 0:
            continue
        try:
            t_start = group.loc[group['reason'] == 'PublishStarted', 'timestamp'].values[0]
            t_end = group.loc[group['reason'] == 'PubAckSent', 'timestamp'].values[0]
            duration = (t_end - t_start)
            # print(duration)
            baseline_publish_latency.append(duration/1000000)
        except IndexError:
            continue
    return baseline_publish_latency

def compute_metrics_2(df):
    """
    Returns two tuples (in milliseconds):
      - chk_publish_latency_full:  (PublishStarted → PubAckSent, x_vals)
      - chk_publish_latency_crypto: ((PublishChkMetadataGenerationStarted → PublishChkMetadataGenerationDone) 
                                     + (PublishRecvChkMetadataStarted → PublishSigValidationDone) 
                                     + (PubAckSigGenStarted → PubAckSigGenDone), x_vals)
    Behavior matches the original function:
      * Uses the FIRST occurrence of each reason per message (arg)
      * Skips arg == 0
      * Skips any message missing required events
    """
    # Keep only what we need
    needed = [
        "PublishStarted",
        "PubAckSent",
        "PublishChkMetadataGenerationStarted",
        "PublishChkMetadataGenerationDone",
        "PublishRecvChkMetadataStarted",
        "PublishSigValidationDone",
        "PubAckSigGenStarted",
        "PubAckSigGenDone",
    ]
    sub = df.loc[df["reason"].isin(needed), ["arg", "reason", "timestamp"]].copy()

    # Ensure numeric dtypes (fast path if already numeric)
    sub["timestamp"] = pd.to_numeric(sub["timestamp"], errors="coerce")
    sub["arg"] = pd.to_numeric(sub["arg"], errors="coerce")

    # Drop rows with bad data and arg==0
    sub = sub.dropna(subset=["timestamp", "arg"])
    # If arg is not integral, floor/astype as you did implicitly via groupby keys
    sub["arg"] = sub["arg"].astype("int64")
    sub = sub[sub["arg"] != 0]

    if sub.empty:
        return ([], []), ([], [])

    # Make 'reason' categorical to reduce memory & ensure a fixed column order
    sub["reason"] = pd.Categorical(sub["reason"], categories=needed, ordered=False)

    # Sort so that 'first' truly means earliest timestamp within each arg/reason
    sub = sub.sort_values(["arg", "timestamp"], kind="stable")

    # Pivot to get FIRST timestamp per (arg, reason)
    wide = sub.pivot_table(
        index="arg", columns="reason", values="timestamp", aggfunc="first", observed=False
    ).reindex(columns=needed)

    # Extract the columns as Series (may contain NaN where missing)
    t_ps = wide["PublishStarted"]
    t_pa = wide["PubAckSent"]
    t_meta_start = wide["PublishChkMetadataGenerationStarted"]
    t_meta_done = wide["PublishChkMetadataGenerationDone"]
    t_recv_meta_start = wide["PublishRecvChkMetadataStarted"]
    t_sig_valid_done = wide["PublishSigValidationDone"]
    t_puback_sig_start = wide["PubAckSigGenStarted"]
    t_puback_sig_done = wide["PubAckSigGenDone"]

    

    # Full latency (ns)
    full_ns = t_pa - t_ps
    # Crypto latency (ns): sum of three crypto operations
    crypto1 = t_meta_done - t_meta_start
    crypto2 = t_sig_valid_done - t_recv_meta_start
    crypto3 = t_puback_sig_done - t_puback_sig_start
    crypto1 = crypto1.fillna(0)
    crypto2 = crypto2.fillna(0)
    crypto3 = crypto3.fillna(0)
    crypto_ns = crypto1 + crypto2 + crypto3


    # Keep only complete rows for each metric
    full_ms = (full_ns.dropna() / 1_000_000.0).to_numpy()
    crypto_ms = (crypto_ns.dropna() / 1_000_000.0).to_numpy()

    x_full = list(range(len(full_ms)))
    x_crypto = list(range(len(crypto_ms)))
    
    return (full_ms.tolist(), x_full), (crypto_ms.tolist(), x_crypto)



def  plot_offered_achieved_throughput(processed_throughputs, title):
    '''
        plots offered and achieved throughput; requires the following:
        {msg_size: {theor_rate: (offered, achieved)}}
    '''
    fig, ax = plt.subplots(figsize=(5, 5))
    for i, (size, throughputs) in enumerate(processed_throughputs.items()):
        offered = []
        achieved = []
        theoretical = []
        for key in sorted(throughputs, key=lambda x: int(x)):  # sort by batch size
            o, a = throughputs[key]
            # print("====== Plot "+title+"=======")
            print(f"Size {size}, Theoretical {key}: Offered: {o}, Achieved: {a}")
            offered += [o] # change this back to o to plot offered vs achieved
            achieved += [a]
            theoretical += [int(key)]
        ax.plot(theoretical, theoretical, color='grey', marker='.', linestyle='--')
        ax.plot(offered, achieved, label=f"{size} bytes", color=[np.random.rand(), np.random.rand(), np.random.rand()], marker='o', linestyle='--', zorder = -i)
        ax.set_xticks(theoretical)
        ax.set_yticks(theoretical)
        ax.set_xlabel("Offered Throughput (msg/s)")
        ax.set_ylabel("Achieved Throughput (msg/s)")
        ax.set_title(title)
    ax.set_yscale('log', base=10)
    ax.set_xscale('log', base=10)
    ax.grid()
    ax.legend()
    plt.savefig(f"offered_achieved_{title}.pdf", format="pdf", bbox_inches="tight")
    return


def latencies_test():
    '''
        rewritten main() for faster processing - WIP
    '''
    chk_files = sorted(glob.glob("old/trace_chk*.csv"), reverse=True)
    rows = list()
    for file in chk_files:
        properties = file.split("_")[3:]
        print(properties)
        row = {"filename": file, "n_pub": properties[0], "n_sub": properties[1], "msg_size": properties[2], "batch_size": properties[3], "iterations": properties[4].split(".")[0]}
        rows.append(row)
    files = pd.DataFrame(rows)
    print("Files found", properties)

    results = []
    detailed_results = []

    filtered = files[(files["iterations"] == "600") & (files["batch_size"] == "250")]
    # filtered = files[(files["iterations"] == "600")]
    # print(filtered)
    latency_list = []
    baseline_latency_list = []
    for _,f in filtered.iterrows():
        print("Processing file:", f['filename'])
        #size = os.path.basename(f).replace("trace_chk", "").replace(".csv", "")
        df = load(f['filename'])
        assert {"timestamp","reason","arg"}.issubset(df.columns)

        full_publish_latency, nocrypto_publish_latency = compute_metrics(df)
        latency_list += [(full_publish_latency, [t for t in range(0, len(full_publish_latency))])]
        print("Mean:", np.mean(full_publish_latency))
        detailed_latency, tags = compute_detailed_metrics(df)
        # find corresponding baseline
        base_file = f['filename'].replace("trace_chk", "trace")
        baseline = pd.read_csv(base_file) if os.path.exists(base_file) else None
        baseline_latency = compute_baseline(baseline) if baseline is not None else []
        baseline_latency_list += [(baseline_latency, [t for t in range(0, len(baseline_latency))])]

        results.append({
            'size': f["msg_size"],
            'chk': full_publish_latency,
            'chk_nc': nocrypto_publish_latency,
            'base': baseline_latency
        })
        dr = {tags[i]: detailed_latency[i] for i in range(len(tags))}
        detailed_means = {tags[i]: np.mean(dr[tags[i]]) for i in range(len(tags))}
        # print(detailed_means)
        detailed_results.append({"size": f["msg_size"], "data": detailed_means})
    
    throughputs = {}
    for size in files['msg_size'].unique():
        print(f"Msg {size}Bytes")
        filtered = files[(files["iterations"] == "1") & (files["msg_size"] == size)]
        throughputs[size] = get_throughputs(filtered, timeframe=50)
    print(throughputs)
    # plot_offered_achieved_throughput(throughputs, "CHK Offered VS Achieved Throughput")
    #latency over time
    s = [1000, 10000, 1000000]
    plot_latency_samples(latency_list, s, "CHK PUBLISH Latency over Time")
    plot_latency_samples(baseline_latency_list, s, "Regular PUBLISH Latency over Time")
    plt.show()

def gc_latency_comparisons(msg_size):
    '''
        Compare latencies across different GC tuning setups
        - loads data from gc_tuning subfolders
        - prints offered/achieved throughput
        - prints latency stats
    '''
    # Find all subfolders in gc_tuning
    subfolders = [f.path for f in os.scandir("gc_tuning") if f.is_dir()]
    rows = []
    for subfolder in subfolders:
        folder_name = os.path.basename(subfolder)
        # Find all files in the subfolder
        for file in glob.glob(os.path.join(subfolder, "*")+".csv"):
            filename = file.split("\\")[-1]
            properties = filename.split("_")[1:]
            if len(properties) < 5:
                continue  # skip files not matching expected pattern
            row = {
                "folder": folder_name,
                "filename": file,
                "n_pub": properties[0],
                "n_sub": properties[1],
                "msg_size": properties[2],
                "batch_size": properties[3],
                "iterations": properties[4].split(".")[0]
            }
            rows.append(row)
    files = pd.DataFrame(rows)

    for folder_name in files['folder'].unique():
        throughputs = {}
        metrics = {}
        for size in files['msg_size'].unique():
            filtered = files[(files["folder"] == folder_name) & (files["msg_size"] == size)]
            throughputs[size] = get_throughputs(filtered, timeframe=50)
            print("loading", size, folder_name)
            try:
                df = load(filtered[filtered["batch_size"]==str(msg_size)]['filename'].iloc[0])
                (full, reduced)= compute_metrics_2(df)
                metrics[size] = full
            except:
                metrics[size] = [0, 0]
                print(f"Error loading {size}, {folder_name}")
        print(len(metrics), list(metrics.keys()))
        plot_latency_samples_2(list(metrics.values()), list(metrics.keys()), folder_name, window=1000)
        plot_offered_achieved_throughput(throughputs, folder_name)

    plt.show()

    
def chk_latency_timeseries():
    # Find all subfolders in latency_comparisons
    rows = []
    for file in glob.glob(os.path.join("lower_backpressure_threshold", "*")+".csv"):
        filename = file.split("/")[-1].split(".")[0]
        properties = filename.split("_")[2:] if "trace_chk" in filename else filename.split("_")[1:]
        if len(properties) < 5:
            continue  # skip files not matching expected pattern
        row = {
            "filename": file,
            "chk": "chk" in filename,
            "n_pub": properties[0],
            "n_sub": properties[1],
            "msg_size": properties[2],
            "batch_size": properties[3],
            "iterations": properties[4].split(".")[0]
        }
        rows.append(row)
    files = pd.DataFrame(rows)

    throughputs = {}
    metrics = {}
    for chk in [True, False]:
        for size in sorted(files['msg_size'].unique()):
            filtered = files[(files["msg_size"] == size) & (files["chk"] == chk) & (files["iterations"] == "1")]
            # throughputs[size] = get_throughputs(filtered, timeframe=50)
            #print(filtered)
            try:
                df = load(filtered[filtered["batch_size"]=="10000"]['filename'].iloc[0])
                (full, reduced)= compute_metrics_2(df)
                metrics[size] = full
            except:
                metrics[size] = [0, 0]
                print(f"Error loading {size}, {chk}, 10000")
        plot_latency_samples_2(list(metrics.values()), list(metrics.keys()), f"chk={chk}", window=500)
        # plot_offered_achieved_throughput(throughputs, f"chk={chk}")
    
    #plt.show()

def chk_offered_achieved_throughput():
    rows = []
    for file in glob.glob(os.path.join("lower_backpressure_threshold", "*")+".csv"):
        filename = file.split("/")[-1].split(".")[0]
        properties = filename.split("_")[2:] if "trace_chk" in filename else filename.split("_")[1:]
        if len(properties) < 5:
            continue  # skip files not matching expected pattern
        row = {
            "filename": file,
            "chk": "chk" in filename,
            "n_pub": properties[0],
            "n_sub": properties[1],
            "msg_size": properties[2],
            "batch_size": properties[3],
            "iterations": properties[4].split(".")[0]
        }
        rows.append(row)
    files = pd.DataFrame(rows)
    throughputs = {}
    for chk in [True, False]:
        for size in sorted(files['msg_size'].unique()):
            #print(size)
            filtered = files[(files["msg_size"] == size) & (files["chk"] == chk) & (files["iterations"] == "1")]
            throughputs[size] = get_throughputs(filtered, timeframe=50)
            if throughputs[size]=={}:
                print(f"Error loading {size}, {chk}")
        plot_offered_achieved_throughput(throughputs, f"chk={chk}")
    plt.show()

def plot_publish_ticker(folder, rate=5000):

    def plot_ticker(x, subplots, rate, title, drops=None, window=500, max_points=5000, include_tail=True):
        n = len(x)
        fig, axes = plt.subplots(n, figsize=(7, 2.8 * max(1, n)), constrained_layout=True)
        if n == 1:
            axes = np.array([axes])

        for idx, (y_vals, x_vals) in enumerate(x):
            ax = axes[idx]
            # --- ensure 1D arrays & align lengths ---
            y = np.asarray(y_vals, dtype=float).ravel()
            y = y[~(np.isnan(y))]
            x = np.asarray(x_vals, dtype=float).ravel()
            if x.size != y.size:
                # repair x if mismatched
                x = np.arange(y.size, dtype=float)
            y = y/1_000_000_000  # to seconds
            # --- fast scatter: downsample to ~max_points ---
            step = max(1, y.size // max_points) if y.size else 1
            ax.plot(x[::step], y[::step],
                    linestyle='',
                    marker=',',  # single-pixel, very fast
                    markersize=1,
                    color='grey',
                    antialiased=False,
                    label=f"{subplots[idx]} bytes (1/{step} pts)")
            cutoff_x = x[::step]
            if isinstance(drops[idx], pd.Series):
                mask = drops[idx].to_list()[::step]
                print(len(mask), len(cutoff_x))
                if len(mask) != len(cutoff_x):
                    mask = mask[:len(cutoff_x)]
                ax.vlines(cutoff_x[mask], ymin=0, ymax=max(y[::step]), color='lightgrey', linewidth=0.1, alpha=0.6, zorder=0)

            # --- global stats once ---
            if y.size:
                mean_y = float(y.mean())
                #print(mean_y)
                ax.axhline(mean_y, color='midnightblue', linestyle='--', linewidth=1, label=f'Mean {mean_y*1_000:.2f} ms')
                ax.axhline(1/rate,    color='darkred',     linestyle='--', linewidth=1, label=f'Target interval {(1/rate)*1_000:.2f} ms')
                x_text = x[-1] + max(1, int(0.02 * max(1, x.size)))
                ax.text(x_text, mean_y, f"Mean: {mean_y*1_000:.2f} ms", color='midnightblue', va='center')
                ax.text(x_text, 1/rate,    f"Target interval: {(1/rate)*1_000:.2f} ms",   color='darkred',     va='top')
            # --- non-overlapping rolling windows (vectorized) ---
            if window > 1 and y.size >= window:
                n_full = (y.size // window) * window           # multiple of window
                if n_full >= window:
                    y_full = y[:n_full]
                    n_blocks = n_full // window
                    y_blocks = y_full.reshape(n_blocks, window)

                    rolling_means = y_blocks.mean(axis=1)
                    x_win = np.arange(n_blocks) * window

                    mline, = ax.plot(x_win, rolling_means, linestyle='-', linewidth=1.2,
                                    color='midnightblue', label="Rolling Mean")
                    mline.set_antialiased(False)

                # optional tail window
                if include_tail and n_full < y.size:
                    tail = y[n_full:]
                    x_tail = n_full
                    ax.plot([x_tail], [float(tail.mean())], marker='o', ms=3, color='midnightblue')
            ax.set_xlabel("#samples")
            ax.set_ylabel("Ticker distance (s)")
            ax.legend(loc='upper left')
            p99 = float(np.percentile(y, 99, method='linear'))
            p1 = float(np.percentile(y, 1, method='linear'))
            ax.set_ylim(bottom=max(0, p1 - 0.1*(p99 - p1)), top=p99 + 0.1*(p99 - p1))


        fig.suptitle(title)
        plt.savefig(f"{title}-{rate}.pdf", format="pdf", bbox_inches="tight")


    # Find all subfolders in latency_comparisons
    rows = []
    for file in glob.glob(os.path.join(folder, "*")+".csv"):
        filename = file.split("/")[-1].split(".")[0]
        properties = filename.split("_")[2:] if "trace_chk" in filename else filename.split("_")[1:]
        if len(properties) < 5:
            continue  # skip files not matching expected pattern
        row = {
            "filename": file,
            "chk": "chk" in filename,
            "n_pub": properties[0],
            "n_sub": properties[1],
            "msg_size": properties[2],
            "batch_size": properties[3],
            "iterations": properties[4].split(".")[0]
        }
        rows.append(row)
    files = pd.DataFrame(rows)
    metrics = {}
    for chk in [True, False]:
        drops = []
        for size in sorted(files['msg_size'].unique()):
            filtered = files[(files["msg_size"] == size) & (files["chk"] == chk)]
            try:
                df = load(filtered[filtered["batch_size"]==str(rate)]['filename'].iloc[0])
                
                needed = ['PublishFired', 'PublishDropped', 'PublishSkipped']
                sub = df.loc[df["reason"].isin(needed), ["arg", "reason", "timestamp"]].copy()
                # Ensure numeric dtypes (fast path if already numeric)
                sub["timestamp"] = pd.to_numeric(sub["timestamp"], errors="coerce")
                sub["arg"] = pd.to_numeric(sub["arg"], errors="coerce")

                # Drop rows with bad data and arg==0
                sub = sub.dropna(subset=["timestamp"])
                # If arg is not integral, floor/astype as you did implicitly via groupby keys
                sub["arg"] = sub["arg"].astype("int64")
                #sub = sub[sub["arg"] != 0]

                if sub.empty:
                    return [], []
                # Make 'reason' categorical to reduce memory & ensure a fixed column order
                sub["reason"] = pd.Categorical(sub["reason"], categories=needed, ordered=False)

                # Sort so that 'first' truly means earliest timestamp within each arg/reason
                sub = sub.sort_values(["timestamp"], kind="stable").reset_index()
                drop_events = (sub["reason"] == "PublishDropped")
                #drop_events = drop_events[::500]
                drops.append(drop_events)
                ticks = sub["timestamp"].diff()

                x_full = list(range(len(ticks)))
                metrics[size] = (ticks.tolist(), x_full)
            except Exception as e:
                metrics[size] = [0, 0]
                drops.append([[]])
                print(f"Error loading {size}, {chk}, 10000: {e.args}")
        plot_ticker(list(metrics.values()), list(metrics.keys()), rate, f"ticker distance chk={chk}", drops=drops, window=500)

def latency_barplots(folder):
    rows = []
    for file in glob.glob(os.path.join(folder, "*")+".csv"):
        # Use os.path.basename to get just the filename (cross-platform)
        filename = os.path.basename(file).replace(".bin.csv", "").replace(".csv", "")
        
        # Split by underscore and extract properties
        parts = filename.split("_")
        
        if "trace_chk" in filename:
            # trace_chk_1_1_10000_150_1
            properties = parts[2:]  # skip "trace" and "chk"
        else:
            # trace_1_1_10000_150_1
            properties = parts[1:]  # skip "trace"
        
        if len(properties) < 5:
            continue
        
        row = {
            "filename": file,
            "chk": "chk" in filename,
            "n_pub": properties[0],
            "n_sub": properties[1],
            "msg_size": properties[2],
            "batch_size": properties[3],
            "iterations": properties[4]
        }
        rows.append(row)
    
    files = pd.DataFrame(rows)
    print("Files found:", files)

    # Apply your existing filter
    filtered = files[(files["iterations"] == "1") & (files["msg_size"] == "10000") & (files["batch_size"] == "150")]
    print("Filtered files:", filtered)
    
    # Separate CHK and vanilla files
    chk_files = filtered[filtered["chk"] == True]
    vanilla_files = filtered[filtered["chk"] == False]
    #TEMP SECTION
    chk_skipsig_data = []
    # Change this line:
    for file in [os.path.join("skipsig", "trace_chk_1_1_10000_150_1.bin.csv")]:  # Use os.path.join
        filename = os.path.basename(file).replace(".bin.csv", "").replace(".csv", "")
        parts = filename.split("_")
        if "trace_chk" in filename:
            properties = parts[2:]  # skip "trace" and "chk"
        else:
            properties = parts[1:]  # skip "trace"
        if len(properties) >= 5:
            chk_skipsig_data.append({
                "filename": file,
                "chk": "chk" in filename,
                "n_pub": properties[0],
                "n_sub": properties[1],
                "msg_size": properties[2],
                "batch_size": properties[3],
                "iterations": properties[4]
            })

    chk_skipsig_files = pd.DataFrame(chk_skipsig_data)
    #TEMP END

    # Calculate e2e latencies for CHK
    chk_latencies = []
    chk_crypto_latencies = []
    for _, f in chk_files.iterrows():
        print("Processing CHK file:", f['filename'])
        try:
            df = load(f['filename'])
            (full, crypto) = compute_metrics_2(df)
            chk_latencies.extend(full[0])
            chk_crypto_latencies.extend(crypto[0])
        except Exception as e:
            print(f"Error loading CHK file {f['filename']}: {e}")
    
    # Calculate e2e latencies for Vanilla
    vanilla_latencies = []
    for _, f in vanilla_files.iterrows():
        print("Processing Vanilla file:", f['filename'])
        try:
            df = load(f['filename'])
            (full, crypto) = compute_metrics_2(df)
            vanilla_latencies.extend(full[0])
        except Exception as e:
            print(f"Error loading Vanilla file {f['filename']}: {e}")
    
    # Calculate e2e latencies for CHK skip sig
    chk_skipsig_latencies = []
    chk_skipsig_crypto_latencies = []
    for _, f in chk_skipsig_files.iterrows():
        print("Processing CHK skip sig file:", f['filename'])
        try:
            df = load(f['filename'])
            (full, crypto) = compute_metrics_2(df)
            chk_skipsig_latencies.extend(full[0])
            chk_skipsig_crypto_latencies.extend(crypto[0])
            print(chk_skipsig_crypto_latencies)
        except Exception as e:
            print(f"Error loading CHK skip sig file {f['filename']}: {e}")

    # Calculate means
    chk_mean = np.mean(chk_latencies) if chk_latencies else 0
    vanilla_mean = np.mean(vanilla_latencies) if vanilla_latencies else 0
    chk_crypto_mean = np.mean(chk_crypto_latencies) if chk_crypto_latencies else 0
    chk_skipsig_mean = np.mean(chk_skipsig_latencies) if chk_skipsig_latencies else 0
    chk_skipsig_crypto_mean = np.mean(chk_skipsig_crypto_latencies) if chk_skipsig_crypto_latencies else 0
    mqtt_df = json.load(open(folder+"/mqtti_perf.json"))
    jedi_df = json.load(open(folder+"/jedi_perf.json"))
    jedi_cached_df = json.load(open(folder+"/jedi_cached_perf.json"))
    print(f"CHK mean latency: {chk_mean:.2f} ms")
    print(f"Vanilla mean latency: {vanilla_mean:.2f} ms")
    print(f"CHK crypto mean latency: {chk_crypto_mean:.2f} ms")
    print(f"CHK skip sig mean latency: {chk_skipsig_mean:.2f} ms")
    print(f"CHK skip sig crypto mean latency: {chk_skipsig_crypto_mean:.2f} ms")

    # --- Plotting ---
    fig, ax = plt.subplots(figsize=(10, 6))

    labels = [
        'Vanilla MQTT', 
        'Vanilla MQTT+TLS', 
        'MQTT-Chk (protocol includes ALL broker ops)', 
        'JEDI', 
        'JEDI (optimal)', 
        'MQTT-I', 
        'MQTT-I (round end)', 
        # 'MQTT-Chk-SOTA-Sig', 
        'MQTT-Chk-Async-Valid'
    ]
        # Protocol overhead (base layer)
    protocol_overhead = [
        vanilla_mean,           # Vanilla MQTT
        vanilla_mean,           # Vanilla MQTT+TLS
        chk_mean-chk_crypto_mean,           # MQTT-Chk (protocol part)
        jedi_df["communication"]["mean_us"] / 1000.0,           # JEDI (asm)
        jedi_cached_df["communication"]["mean_us"] / 1000.0,           # JEDI (no asm)
        (mqtt_df["normal_rounds"]['communication']['mean_us'] / 1000.0),  # MQTT-I
        (mqtt_df["signature_rounds"]['communication']['mean_us'] / 1000.0),  # MQTT-I (round end)
        # 0,           # MQTT-Chk-SOTA-Sig
        chk_skipsig_mean-chk_skipsig_crypto_mean,           # MQTT-Chk-Async-Valid
    ]

    # Crypto operations overhead (stacked on top)
    crypto_overhead = [
        0.0,                    # Vanilla MQTT (no crypto)
        0.0,                    # Vanilla MQTT+TLS (placeholder - set to 0 or add TLS overhead)
        chk_crypto_mean,  # MQTT-Chk crypto overhead
        jedi_df["crypto"]["mean_us"] / 1000.0,                  # JEDI (asm)
        jedi_cached_df["crypto"]["mean_us"] / 1000.0,                  # JEDI (no asm)
        (mqtt_df["normal_rounds"]['publisher_crypto']['mean_us'] / 1000.0)+(mqtt_df['normal_rounds']['subscriber_crypto']['mean_us'] / 1000.0),  # MQTT-I
        (mqtt_df["signature_rounds"]['publisher_crypto']['mean_us'] / 1000.0)+(mqtt_df['signature_rounds']['subscriber_crypto']['mean_us'] / 1000.0),  # MQTT-I (round end)
        # 0.0,                    # MQTT-Chk-SOTA-Sig (placeholder)
        chk_skipsig_crypto_mean,  # MQTT-Chk-Async-Valid
    ]
    
    x = np.arange(len(labels))
    width = 0.6
    
    # Create stacked bars
    bar1 = ax.bar(x, protocol_overhead, width, label='Protocol Overhead', color='lightblue')
    bar2 = ax.bar(x, crypto_overhead, width, bottom=protocol_overhead, label='Crypto Ops', color='coral')
    
    # Add total value labels on top of stacked bars
    totals = [p + c for p, c in zip(protocol_overhead, crypto_overhead)]
    for i, (b1, b2, total) in enumerate(zip(bar1, bar2, totals)):
        height = b1.get_height() + b2.get_height()
        ax.text(b1.get_x() + b1.get_width()/2., height,
                f'{total:.2f}ms',
                ha='center', va='bottom', fontsize=9)
    
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=45, ha='right')
    ax.set_ylabel("Latency (ms)")
    ax.set_xlabel("Protocol")
    ax.set_title("PUBLISH e2e Latency Comparisons (10KB, 150 msg/s)")
    ax.legend(loc='upper left')
    ax.grid(axis='y', alpha=0.3)
    
    plt.tight_layout()
    plt.savefig(f"latency_barplot_stacked_comparison.pdf", format="pdf", bbox_inches="tight")
    plt.show()
if __name__ == "__main__":
    # gc_latency_comparisons(625) #this works ok
    # for r in [50, 100, 500, 1000, 5000, 10000]:
    #     plot_publish_ticker("lower_backpressure_threshold", rate=r) #works ok
    #chk_latency_timeseries() # works ok
    #chk_offered_achieved_throughput() #works ok
    latency_barplots("latency_comparisons")

    # main()
    # latencies_test()