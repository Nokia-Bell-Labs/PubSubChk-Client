import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import glob
import os
from pathlib import Path
import json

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
    for file in glob.glob(os.path.join("latency_comparisons", "*")+".csv"):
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
    # Check if any files were found
    if not rows:
        print(f"ERROR: No trace files found in '{folder}' matching pattern '*_*.csv'")
        print(f"Expected filenames like: trace_1_1_10000_150_1.csv or trace_chk_1_1_10000_150_1.csv")
        return
    
    files = pd.DataFrame(rows)
    print("Files found:", files)
    print(files[["filename", "chk", "msg_size", "batch_size", "iterations"]].head())

    # Apply your existing filter
    filtered = files[(files["iterations"] == "1") & (files["msg_size"] == "10000") & (files["batch_size"] == "150")]

    if filtered.empty:
        print(f"ERROR: No files match the filter criteria:")
        print(f"  iterations == '1' AND msg_size == '10000' AND batch_size == '150'")
        print(f"\nAvailable combinations in '{folder}':")
        print(files.groupby(["msg_size", "batch_size", "iterations"]).size())
        return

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


def plot_cpu_usage_timeseries(cpu_csv_path, title="CPU Usage Over Time"):
    """
    Plot CPU usage time series for broker, subscriber, and publisher.
    Uses existing load() function for CSV reading.
    
    Args:
        cpu_csv_path: Path to the CPU usage CSV file
        title: Plot title
    """
    # Use pandas directly since CPU files have different columns than trace files
    df = pd.read_csv(cpu_csv_path)
    
    # Convert ts_ns to seconds for better readability
    df['time_s'] = df['ts_ns'] / 1e9
    
    # Get unique roles
    roles = df['role'].unique()
    
    # Create subplots: one for each role
    fig, axes = plt.subplots(len(roles), 1, figsize=(10, 4 * len(roles)), sharex=True)
    if len(roles) == 1:
        axes = [axes]
    
    for idx, role in enumerate(roles):
        role_data = df[df['role'] == role]
        ax = axes[idx]
        
        # Plot user and system time
        ax.plot(role_data['time_s'], role_data['user_time_s'], 
                label='User Time', marker='o', markersize=3, linestyle='-')
        ax.plot(role_data['time_s'], role_data['system_time_s'], 
                label='System Time', marker='s', markersize=3, linestyle='-')
        
        ax.set_ylabel('CPU Time (s)')
        ax.set_title(f'{role.capitalize()} CPU Usage')
        ax.legend()
        ax.grid(alpha=0.3)
    
    axes[-1].set_xlabel('Time (s)')
    fig.suptitle(title, fontsize=14)
    plt.tight_layout()
    plt.savefig(f'cpu_usage_timeseries_{title}.pdf', format='pdf', bbox_inches='tight')
    return fig


def plot_memory_usage_timeseries(mem_csv_path, title="Memory Usage Over Time"):
    """
    Plot memory usage time series from memory log files.
    Uses pandas directly for memory CSV format.
    
    Args:
        mem_csv_path: Path to the memory usage CSV file
        title: Plot title
    """
    # Load memory data
    df = pd.read_csv(mem_csv_path)
    
    # Convert elapsed_ns to seconds
    df['time_s'] = df['elapsed_ns'] / 1e9
    
    # Create subplots for different memory metrics
    fig, axes = plt.subplots(3, 1, figsize=(10, 10), sharex=True)
    
    # Plot heap allocated bytes (MB)
    axes[0].plot(df['time_s'], df['heap_alloc_bytes'] / 1e6, 
                 marker='o', markersize=2, linestyle='-', color='steelblue')
    axes[0].set_ylabel('Heap Alloc (MB)')
    axes[0].set_title('Heap Allocated Memory')
    axes[0].grid(alpha=0.3)
    
    # Plot heap objects
    axes[1].plot(df['time_s'], df['heap_objects'], 
                 marker='s', markersize=2, linestyle='-', color='coral')
    axes[1].set_ylabel('Heap Objects')
    axes[1].set_title('Number of Heap Objects')
    axes[1].grid(alpha=0.3)
    
    # Plot system bytes (MB)
    axes[2].plot(df['time_s'], df['sys_bytes'] / 1e6, 
                 marker='^', markersize=2, linestyle='-', color='green')
    axes[2].set_ylabel('System Memory (MB)')
    axes[2].set_xlabel('Time (s)')
    axes[2].set_title('Total System Memory')
    axes[2].grid(alpha=0.3)
    
    fig.suptitle(title, fontsize=14)
    plt.tight_layout()
    plt.savefig(f'memory_usage_timeseries_{title}.pdf', format='pdf', bbox_inches='tight')
    return fig


def parse_benchmark_filename(filename):
    """
    Parse benchmark filename to extract metadata.
    Reuses logic similar to existing filename parsing in the script.
    
    Returns dict with: node_type, node_id, chk, n_pub, n_sub, msg_size, rate, iterations
    """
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


def plot_benchmark_timeseries(folder="1711_memory_cpu_test"):
    """
    Plot time series for a specific benchmark configuration.
    Example usage of the helper functions with existing utilities.
    """
    # Find example files for a specific configuration
    # e.g., 1 pub, 1 sub, 10000 bytes, 50 msg/s
    
    cpu_files = glob.glob(os.path.join(folder, "cpu_*.csv"))
    mem_files = glob.glob(os.path.join(folder, "*_mem_*.csv"))
    # Parse all files
    cpu_data = [parse_benchmark_filename(f) for f in cpu_files]
    cpu_data = [d for d in cpu_data if d is not None]
    
    mem_data = [parse_benchmark_filename(f) for f in mem_files]
    mem_data = [d for d in d if d is not None]
    
    # Filter for a specific configuration (example)
    target_config = {
        "n_pub": 1,
        "n_sub": 1,
        "msg_size": 1000000,
        "rate": 1000,
        "chk": False
    }
    
    # Find matching CPU file
    cpu_match = [d for d in cpu_data if all(d.get(k) == v for k, v in target_config.items())]
    if cpu_match:
        print(f"Plotting CPU for config: {target_config}")
        plot_cpu_usage_timeseries(cpu_match[0]['filename'], 
                                   title=f"CPU Usage - CHK{target_config['chk']} - {target_config['msg_size']}B @ {target_config['rate']} mps")
    
    # Find matching memory files (one per node type)
    for node_type in ['pub', 'sub', 'broker']:
        
        # Create a modified target config for pub/sub matching
        modified_target = target_config.copy()
        if node_type == 'pub':
            # For pub files, n_sub is always 0 in the filename
            modified_target['n_sub'] = 0
        elif node_type == 'sub':
            # For sub files, n_pub is always 0 in the filename
            modified_target['n_pub'] = 0
        # For broker, use original target_config (no modification needed)
        
        mem_match = [d for d in mem_data 
                     if d.get('node_type') == node_type and 
                     all(d.get(k) == v for k, v in modified_target.items())]
        if mem_match:
            print(f"Plotting memory for {node_type}")
            plot_memory_usage_timeseries(mem_match[0]['filename'],
                                         title=f"{node_type.capitalize()} Memory - CHK{target_config['chk']} - {target_config['msg_size']}B @ {target_config['rate']}mps")
    
    plt.show()

def plot_max_cpu_memory_bars2(
    folder_pattern: str = "1911_run_*",
    measurement_overhead_mb: float = 110.0,
    target_msg_size: int = 1000,
    target_rate: int = 50,
    verbose: bool = True,
):
    """
    Aggregate multiple benchmark runs and plot maximum CPU time and memory usage
    for a fixed (msg_size, rate) configuration, comparing "chk" vs "non-chk"
    for different numbers of publishers/subscribers.

    Assumptions (matching your setup):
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
    import os
    import glob
    from typing import Dict, List, Tuple

    import numpy as np
    import pandas as pd
    import matplotlib.pyplot as plt
    from scipy import stats

    PUB_SUB_COUNTS = (1, 5, 10, 20)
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
        cpu_vals = (g["user_time_s"].max() + g["system_time_s"].max()).values
        return cpu_vals.tolist()

    def _get_max_memory(csv_path: str) -> float:
        """Return adjusted max heap allocation in MB (measurement overhead subtracted)."""
        try:
            df = pd.read_csv(csv_path)
            if df.empty:
                return 0.0
            max_mem_mb = df["heap_alloc_bytes"].max() / (1024 ** 2)
            return max(0.0, max_mem_mb - measurement_overhead_mb)
        except Exception as exc:
            if verbose:
                print(f"[WARN] Error reading memory file {csv_path}: {exc}")
            return 0.0

    def _compute_stats(values: List[Tuple[float, float]]):
        """
        Compute (mean_cpu, mean_mem) and half-width of 95% CI
        for a list of (cpu, mem) tuples. Empty lists -> zeros.
        """
        if not values:
            return (0.0, 0.0), (0.0, 0.0)

        cpu_vals = [v[0] for v in values if v[0] is not None]
        mem_vals = [v[1] for v in values if v[1] is not None]

        cpu_mean = float(np.mean(cpu_vals)) if cpu_vals else 0.0
        mem_mean = float(np.mean(mem_vals)) if mem_vals else 0.0

        cpu_ci = 0.0
        mem_ci = 0.0

        if len(cpu_vals) > 1:
            ci_low, ci_high = stats.t.interval(
                0.95, len(cpu_vals) - 1, loc=cpu_mean, scale=stats.sem(cpu_vals)
            )
            cpu_ci = ci_high - cpu_mean

        if len(mem_vals) > 1:
            ci_low, ci_high = stats.t.interval(
                0.95, len(mem_vals) - 1, loc=mem_mean, scale=stats.sem(mem_vals)
            )
            mem_ci = ci_high - mem_mean

        return (cpu_mean, mem_mean), (cpu_ci, mem_ci)

    def _attach_mem(samples: List[List[float]], mem_val: float):
        """
        Attach a memory value to the first sample with mem == None;
        if none is available, append a new (None, mem_val) sample.
        """
        for s in samples:
            if s[1] is None:
                s[1] = mem_val
                return
        samples.append([None, mem_val])

    # ------------------------------------------------------------------
    # Find all run folders
    # ------------------------------------------------------------------
    run_folders = sorted(glob.glob(folder_pattern))
    if verbose:
        print(f"Found {len(run_folders)} run folders: {run_folders}")

    if not run_folders:
        if verbose:
            print(f"No folders matching pattern: {folder_pattern}")
        return None

    # ------------------------------------------------------------------
    # Global data layout:
    # all_runs_data[role][vary_col][chk][n] -> list[[cpu, mem], ...]
    # ------------------------------------------------------------------
    row_configs = [
        ("publisher", "n_pub", "Publisher", "Publishers"),
        ("subscriber", "n_sub", "Subscriber", "Subscribers"),
        ("broker_pub", "n_pub", "Broker", "Publishers"),
        ("broker_sub", "n_sub", "Broker", "Subscribers"),
    ]

    all_runs_data: Dict[str, Dict[str, Dict[bool, Dict[int, List[List[float]]]]]] = {}
    for role, vary_col, _, _ in row_configs:
        all_runs_data.setdefault(role, {})
        all_runs_data[role][vary_col] = {
            False: {n: [] for n in PUB_SUB_COUNTS},
            True: {n: [] for n in PUB_SUB_COUNTS},
        }

    # ------------------------------------------------------------------
    # Process each run folder
    # ------------------------------------------------------------------
    for folder in run_folders:
        if verbose:
            print(f"\nProcessing folder: {folder}")

        cpu_files = glob.glob(os.path.join(folder, "cpu_*.csv"))
        print(len(cpu_files))
        mem_files = glob.glob(os.path.join(folder, "*_mem_*.csv"))
        cpu_meta = [parse_benchmark_filename(f) for f in cpu_files]
        cpu_meta = [m for m in cpu_meta if m is not None]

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

        # ---------------- CPU: each node is one sample ----------------
        for _, row in cpu_df.iterrows():
            n_pub = int(row["n_pub"])
            n_sub = int(row["n_sub"])
            chk = bool(row["chk"])
            filename = row["filename"]

            try:
                df_cpu = pd.read_csv(filename)
            except Exception as exc:
                if verbose:
                    print(f"[WARN] Cannot read CPU file {filename}: {exc}")
                continue

            # Publisher nodes: vary n_pub, n_sub == 0
            if n_sub == 1 and n_pub in PUB_SUB_COUNTS:
                for cpu_val in _get_max_cpu_per_role(df_cpu, "publisher"):
                    all_runs_data["publisher"]["n_pub"][chk][n_pub].append([cpu_val, None])

            # Subscriber nodes: vary n_sub, n_pub == 0
            if n_pub == 1 and n_sub in PUB_SUB_COUNTS:
                for cpu_val in _get_max_cpu_per_role(df_cpu, "subscriber"):
                    all_runs_data["subscriber"]["n_sub"][chk][n_sub].append([cpu_val, None])

            # Broker when varying n_pub (broker_pub): n_sub fixed to 1
            if n_sub == 1 and n_pub in PUB_SUB_COUNTS:
                for cpu_val in _get_max_cpu_per_role(df_cpu, "broker"):
                    all_runs_data["broker_pub"]["n_pub"][chk][n_pub].append([cpu_val, None])

            # Broker when varying n_sub (broker_sub): n_pub fixed to 1
            if n_pub == 1 and n_sub in PUB_SUB_COUNTS:
                for cpu_val in _get_max_cpu_per_role(df_cpu, "broker"):
                    all_runs_data["broker_sub"]["n_sub"][chk][n_sub].append([cpu_val, None])
        print(df_cpu)

        # ---------------- Memory: attach per-node samples ----------------
        for _, row in mem_df.iterrows():
            node_type = row["node_type"]
            n_pub = int(row["n_pub"])
            n_sub = int(row["n_sub"])
            chk = bool(row["chk"])
            filename = row["filename"]

            mem_val = _get_max_memory(filename)

            # Publisher memory (vary n_pub, n_sub == 0)
            if node_type == "pub" and n_sub == 0 and n_pub in PUB_SUB_COUNTS:
                samples = all_runs_data["publisher"]["n_pub"][chk][n_pub]
                _attach_mem(samples, mem_val)

            # Subscriber memory (vary n_sub, n_pub == 0)
            if node_type == "sub" and n_pub == 0 and n_sub in PUB_SUB_COUNTS:
                samples = all_runs_data["subscriber"]["n_sub"][chk][n_sub]
                _attach_mem(samples, mem_val)

            # Broker memory when varying n_pub (n_sub == 1)
            if node_type == "broker" and n_pub in PUB_SUB_COUNTS and n_sub == 1:
                samples = all_runs_data["broker_pub"]["n_pub"][chk][n_pub]
                _attach_mem(samples, mem_val)

            # Broker memory when varying n_sub (n_pub == 1)
            if node_type == "broker" and n_sub in PUB_SUB_COUNTS and n_pub == 1:
                samples = all_runs_data["broker_sub"]["n_sub"][chk][n_sub]
                _attach_mem(samples, mem_val)

    # ------------------------------------------------------------------
    # Precompute shared y-limits
    # ------------------------------------------------------------------
    all_cpu_vals = []
    all_mem_vals = []
    all_cpu_cis = []
    all_mem_cis = []

    for role, vary_col, _, _ in row_configs:
        for chk in (False, True):
            for n in PUB_SUB_COUNTS:
                (cpu_mean, mem_mean), (cpu_ci, mem_ci) = _compute_stats(
                    all_runs_data[role][vary_col][chk][n]
                )
                all_cpu_vals.append(cpu_mean)
                all_mem_vals.append(mem_mean)
                all_cpu_cis.append(cpu_ci)
                all_mem_cis.append(mem_ci)

    cpu_max = (
        max(
            (v + ci for v, ci in zip(all_cpu_vals, all_cpu_cis) if v > 0),
            default=1.0,
        )
        * 1.2
    )
    mem_max = (
        max(
            (v + ci for v, ci in zip(all_mem_vals, all_mem_cis) if v > 0),
            default=1.0,
        )
        * 1.2
    )

    # ------------------------------------------------------------------
    # Plot
    # ------------------------------------------------------------------
    fig, axes = plt.subplots(4, 2, figsize=(14, 16))
    x_values = list(PUB_SUB_COUNTS)
    x_pos = np.arange(len(x_values))
    width = 0.35

    for row_idx, (role, vary_col, node_label, vary_label) in enumerate(row_configs):
        data = all_runs_data[role][vary_col]

        stats_no_chk = [_compute_stats(data[False][x]) for x in x_values]
        stats_chk = [_compute_stats(data[True][x]) for x in x_values]

        cpu_no_chk = [s[0][0] for s in stats_no_chk]
        cpu_chk = [s[0][0] for s in stats_chk]
        mem_no_chk = [s[0][1] for s in stats_no_chk]
        mem_chk = [s[0][1] for s in stats_chk]

        cpu_ci_no_chk = [s[1][0] for s in stats_no_chk]
        cpu_ci_chk = [s[1][0] for s in stats_chk]
        mem_ci_no_chk = [s[1][1] for s in stats_no_chk]
        mem_ci_chk = [s[1][1] for s in stats_chk]

        # ---------------- CPU subplot (left) ----------------
        ax_cpu = axes[row_idx, 0]

        ax_cpu.bar(
            x_pos - width / 2,
            cpu_no_chk,
            width,
            yerr=cpu_ci_no_chk,
            capsize=5,
            label=BASE_LABEL,
            color="lightblue",
        )
        ax_cpu.bar(
            x_pos + width / 2,
            cpu_chk,
            width,
            yerr=cpu_ci_chk,
            capsize=5,
            label=CHK_LABEL,
            color="coral",
        )

        # Difference labels
        for i, (v_base, v_chk, ci_base, ci_chk) in enumerate(
            zip(cpu_no_chk, cpu_chk, cpu_ci_no_chk, cpu_ci_chk)
        ):
            if v_base > 0 and v_chk > 0:
                diff_abs = v_chk - v_base
                diff_pct = (diff_abs / v_base) * 100.0

                y_text = max(v_base + ci_base, v_chk + ci_chk) + cpu_max * 0.02
                sign = "+" if diff_abs >= 0 else ""
                color = "darkred" if diff_abs > 0 else "darkgreen"

                ax_cpu.text(
                    x_pos[i],
                    y_text,
                    f"{sign}{diff_abs:.2f}s\n({sign}{diff_pct:.1f}%)",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    color=color,
                )

        ax_cpu.set_ylabel("Max CPU Time (s)")
        ax_cpu.set_title(f"{node_label} - CPU Time")
        ax_cpu.set_xticks(x_pos)
        ax_cpu.set_xticklabels(x_values)
        ax_cpu.set_xlabel(f"Number of {vary_label}")
        ax_cpu.set_ylim(0, cpu_max)
        ax_cpu.legend()
        ax_cpu.grid(axis="y", alpha=0.3)

        # ---------------- Memory subplot (right) ----------------
        ax_mem = axes[row_idx, 1]

        ax_mem.bar(
            x_pos - width / 2,
            mem_no_chk,
            width,
            yerr=mem_ci_no_chk,
            capsize=5,
            label=BASE_LABEL,
            color="lightblue",
        )
        ax_mem.bar(
            x_pos + width / 2,
            mem_chk,
            width,
            yerr=mem_ci_chk,
            capsize=5,
            label=CHK_LABEL,
            color="coral",
        )

        for i, (v_base, v_chk, ci_base, ci_chk) in enumerate(
            zip(mem_no_chk, mem_chk, mem_ci_no_chk, mem_ci_chk)
        ):
            if v_base > 0 and v_chk > 0:
                diff_abs = v_chk - v_base
                diff_pct = (diff_abs / v_base) * 100.0

                y_text = max(v_base + ci_base, v_chk + ci_chk) + mem_max * 0.02
                sign = "+" if diff_abs >= 0 else ""
                color = "darkred" if diff_abs > 0 else "darkgreen"

                ax_mem.text(
                    x_pos[i],
                    y_text,
                    f"{sign}{diff_abs:.1f}MB\n({sign}{diff_pct:.1f}%)",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    color=color,
                )

        ax_mem.set_ylabel("Max Memory (MB)")
        ax_mem.set_title(f"{node_label} - Memory Usage")
        ax_mem.set_xticks(x_pos)
        ax_mem.set_xticklabels(x_values)
        ax_mem.set_xlabel(f"Number of {vary_label}")
        ax_mem.set_ylim(0, mem_max)
        ax_mem.legend()
        ax_mem.grid(axis="y", alpha=0.3)

    fig.suptitle(
        f"Maximum CPU Time and Memory Usage (Mean ± 95% CI, n={len(run_folders)} runs)\n"
        f"(Message Size: {target_msg_size} B, Rate: {target_rate} msg/s)",
        fontsize=16,
        y=0.995,
    )
    plt.tight_layout()
    plt.savefig(
        "max_cpu_memory_bars_multiruns.pdf", format="pdf", bbox_inches="tight"
    )
    plt.show()

    return fig






def plot_max_cpu_memory_bars(folder_pattern="1911_run_*", measurement_overhead_mb=110.0):
    """
    Plot maximum CPU time and memory usage for msg_size=1000, rate=50.
    Creates bar plots comparing chk vs non-chk for different numbers of pubs/subs.
    
    Updates:
    - Aggregates data from multiple runs (folders matching pattern)
    - Shows mean values with 95% confidence interval error bars
    - Shows absolute and percentage difference between chk/non-chk on top of bars
    - Shared y-axis scales for CPU and Memory columns
    
    Args:
        folder_pattern: glob pattern for run folders (e.g., "1911_run_*")
    """
    import glob
    from scipy import stats
    
    # Target configuration
    target_msg_size = 1000
    target_rate = 50
    
    # Find all run folders
    run_folders = sorted(glob.glob(f"{folder_pattern}"))
    print(f"Found {len(run_folders)} run folders: {run_folders}")
    
    if not run_folders:
        print(f"No folders matching pattern: {folder_pattern}")
        return None
    
    # Collect data from all runs
    # Structure: {row_type: {vary_col: {chk: {n_value: [(cpu, mem), (cpu, mem), ...]}}}}
    all_runs_data = {
        'publisher': {'n_pub': {False: {1: [], 5: [], 10: [], 20: []}, 
                                True: {1: [], 5: [], 10: [], 20: []}}},
        'subscriber': {'n_sub': {False: {1: [], 5: [], 10: [], 20: []}, 
                                 True: {1: [], 5: [], 10: [], 20: []}}},
        'broker_pub': {'n_pub': {False: {1: [], 5: [], 10: [], 20: []}, 
                                 True: {1: [], 5: [], 10: [], 20: []}}},
        'broker_sub': {'n_sub': {False: {1: [], 5: [], 10: [], 20: []}, 
                                 True: {1: [], 5: [], 10: [], 20: []}}}
    }
    
    # Helper functions (same as before)
    def get_max_cpu(cpu_file, role):
        try:
            df = pd.read_csv(cpu_file)
            role_data = df[df['role'] == role]
            if role_data.empty:
                return 0
            # Maximum cumulative CPU time (last value is max for cumulative)
            max_cpu = (role_data['user_time_s'] + role_data['system_time_s']).max()
            return max_cpu
        except Exception as e:
            print(f"Error reading {cpu_file}: {e}")
            return 0
    
    # Helper function to get max memory
    def get_max_memory(mem_file, measurement_overhead_mb=110.0):
        try:
            df = pd.read_csv(mem_file)
            max_mem = df['heap_alloc_bytes'].max() / (1024**2)  # Convert to MB
            
            adj_mem = max(0, max_mem - measurement_overhead_mb)
            return adj_mem
        except Exception as e:
            print(f"Error reading {mem_file}: {e}")
            return 0
    
    # Process each run folder
    for folder in run_folders:
        print(f"\nProcessing folder: {folder}")
        
        # Collect CPU and memory files
        cpu_files = glob.glob(os.path.join(folder, "cpu_*.csv"))
        mem_files = glob.glob(os.path.join(folder, "*_mem_*.csv"))
        
        # Parse filenames
        cpu_data = [parse_benchmark_filename(f) for f in cpu_files]
        cpu_data = [d for d in cpu_data if d is not None]
        
        mem_data = [parse_benchmark_filename(f) for f in mem_files]
        mem_data = [d for d in mem_data if d is not None]
        
        # Filter for target configuration
        cpu_df = pd.DataFrame(cpu_data)
        mem_df = pd.DataFrame(mem_data)
        
        cpu_filtered = cpu_df[
            (cpu_df['msg_size'] == target_msg_size) & 
            (cpu_df['rate'] == target_rate)
        ] if not cpu_df.empty else pd.DataFrame()
        
        mem_filtered = mem_df[
            (mem_df['msg_size'] == target_msg_size) & 
            (mem_df['rate'] == target_rate)
        ] if not mem_df.empty else pd.DataFrame()
        
        # Temporary storage for this run
        run_data = {
            'publisher': {'n_pub': {False: {}, True: {}}},
            'subscriber': {'n_sub': {False: {}, True: {}}},
            'broker_pub': {'n_pub': {False: {}, True: {}}},
            'broker_sub': {'n_sub': {False: {}, True: {}}}
        }
        
        # Process CPU files
        for _, row in cpu_filtered.iterrows():
            n_pub = row['n_pub']
            n_sub = row['n_sub']
            chk = row['chk']
            filename = row['filename']
            
            # Publisher CPU (varying n_pub with n_sub=1)
            if n_pub in [1, 5, 10, 20] and n_sub == 1:
                cpu_pub = get_max_cpu(filename, 'publisher')
                run_data['publisher']['n_pub'][chk][n_pub] = (cpu_pub, None)
            
            # Subscriber CPU (varying n_sub with n_pub=1)
            if n_sub in [1, 5, 10, 20] and n_pub == 1:
                cpu_sub = get_max_cpu(filename, 'subscriber')
                run_data['subscriber']['n_sub'][chk][n_sub] = (cpu_sub, None)
            
            # Broker CPU (varying n_pub)
            if n_pub in [1, 5, 10, 20] and n_sub == 1:
                cpu_broker = get_max_cpu(filename, 'broker')
                run_data['broker_pub']['n_pub'][chk][n_pub] = (cpu_broker, None)
            
            # Broker CPU (varying n_sub)
            if n_sub in [1, 5, 10, 20] and n_pub == 1:
                cpu_broker = get_max_cpu(filename, 'broker')
                run_data['broker_sub']['n_sub'][chk][n_sub] = (cpu_broker, None)
        
        # Process memory files
        for _, row in mem_filtered.iterrows():
            node_type = row['node_type']
            n_pub = row['n_pub']
            n_sub = row['n_sub']
            chk = row['chk']
            filename = row['filename']
            
            max_mem = get_max_memory(filename)
            
            if node_type == 'pub' and n_sub == 0 and n_pub in [1, 5, 10, 20]:
                if n_pub in run_data['publisher']['n_pub'][chk]:
                    cpu_val = run_data['publisher']['n_pub'][chk][n_pub][0]
                    run_data['publisher']['n_pub'][chk][n_pub] = (cpu_val, max_mem)
            
            if node_type == 'sub' and n_pub == 0 and n_sub in [1, 5, 10, 20]:
                if n_sub in run_data['subscriber']['n_sub'][chk]:
                    cpu_val = run_data['subscriber']['n_sub'][chk][n_sub][0]
                    run_data['subscriber']['n_sub'][chk][n_sub] = (cpu_val, max_mem)
            
            if node_type == 'broker' and n_pub in [1, 5, 10, 20] and n_sub == 1:
                if n_pub in run_data['broker_pub']['n_pub'][chk]:
                    cpu_val = run_data['broker_pub']['n_pub'][chk][n_pub][0]
                    run_data['broker_pub']['n_pub'][chk][n_pub] = (cpu_val, max_mem)
            
            if node_type == 'broker' and n_sub in [1, 5, 10, 20] and n_pub == 1:
                if n_sub in run_data['broker_sub']['n_sub'][chk]:
                    cpu_val = run_data['broker_sub']['n_sub'][chk][n_sub][0]
                    run_data['broker_sub']['n_sub'][chk][n_sub] = (cpu_val, max_mem)
        
        # Append this run's data to all_runs_data
        for row_key in all_runs_data:
            for vary_col in all_runs_data[row_key]:
                for chk in [False, True]:
                    for n in [1, 5, 10, 20]:
                        if n in run_data[row_key][vary_col][chk]:
                            all_runs_data[row_key][vary_col][chk][n].append(
                                run_data[row_key][vary_col][chk][n]
                            )
    
    # Compute statistics (mean and 95% CI)
    def compute_stats(values_list):
        """Compute mean and 95% CI from list of (cpu, mem) tuples"""
        if not values_list:
            return (0, 0), (0, 0)  # mean, ci_half_width
        
        cpu_vals = [v[0] for v in values_list if v[0] is not None]
        mem_vals = [v[1] for v in values_list if v[1] is not None]
        
        cpu_mean = np.mean(cpu_vals) if cpu_vals else 0
        mem_mean = np.mean(mem_vals) if mem_vals else 0
        
        # 95% confidence interval using t-distribution
        cpu_ci = 0
        mem_ci = 0
        
        if len(cpu_vals) > 1:
            cpu_ci = stats.t.interval(0.95, len(cpu_vals)-1, 
                                      loc=cpu_mean, 
                                      scale=stats.sem(cpu_vals))[1] - cpu_mean
        
        if len(mem_vals) > 1:
            mem_ci = stats.t.interval(0.95, len(mem_vals)-1,
                                      loc=mem_mean,
                                      scale=stats.sem(mem_vals))[1] - mem_mean
        
        return (cpu_mean, mem_mean), (cpu_ci, mem_ci)
    
    # Create the plot
    fig, axes = plt.subplots(4, 2, figsize=(14, 16))
    
    row_configs = [
        ('publisher', 'n_pub', 'Publisher', 'Publishers'),
        ('subscriber', 'n_sub', 'Subscriber', 'Subscribers'),
        ('broker_pub', 'n_pub', 'Broker', 'Publishers'),
        ('broker_sub', 'n_sub', 'Broker', 'Subscribers')
    ]
    
    # Collect all values for unified y-axis scaling
    all_cpu_vals = []
    all_mem_vals = []
    all_cpu_cis = []
    all_mem_cis = []
    
    for row_key, vary_col, _, _ in row_configs:
        for chk in [False, True]:
            for n in [1, 5, 10, 20]:  
                (cpu_mean, mem_mean), (cpu_ci, mem_ci) = compute_stats(
                    all_runs_data[row_key][vary_col][chk][n]
                )
                all_cpu_vals.append(cpu_mean)
                all_mem_vals.append(mem_mean)
                all_cpu_cis.append(cpu_ci)
                all_mem_cis.append(mem_ci)
    
    # Calculate shared y-limits with padding for error bars and labels
    cpu_max = max([v + ci for v, ci in zip(all_cpu_vals, all_cpu_cis) if v > 0], default=1) * 1.2
    mem_max = max([v + ci for v, ci in zip(all_mem_vals, all_mem_cis) if v > 0], default=1) * 1.2
    
    for row_idx, (row_key, vary_col, node_label, vary_label) in enumerate(row_configs):
        data = all_runs_data[row_key][vary_col]
        
        # Prepare bar data with statistics
        x_values = [1, 5, 10, 20]
        
        # Compute means and CIs
        stats_no_chk = [compute_stats(data[False][x]) for x in x_values]
        stats_chk = [compute_stats(data[True][x]) for x in x_values]
        
        cpu_no_chk = [s[0][0] for s in stats_no_chk]
        cpu_chk = [s[0][0] for s in stats_chk]
        mem_no_chk = [s[0][1] for s in stats_no_chk]
        mem_chk = [s[0][1] for s in stats_chk]
        
        cpu_ci_no_chk = [s[1][0] for s in stats_no_chk]
        cpu_ci_chk = [s[1][0] for s in stats_chk]
        mem_ci_no_chk = [s[1][1] for s in stats_no_chk]
        mem_ci_chk = [s[1][1] for s in stats_chk]
        
        # Plot CPU (left column)
        ax_cpu = axes[row_idx, 0]
        x_pos = np.arange(len(x_values))
        width = 0.35
        
        bars1 = ax_cpu.bar(x_pos - width/2, cpu_no_chk, width, 
                           yerr=cpu_ci_no_chk, capsize=5,
                           label='Standard MQTT', color='lightblue')
        bars2 = ax_cpu.bar(x_pos + width/2, cpu_chk, width,
                           yerr=cpu_ci_chk, capsize=5,
                           label='MQTT-Chk', color='coral')
        
        # Add difference labels for CPU
        for i, (v_base, v_chk, ci_base, ci_chk) in enumerate(zip(cpu_no_chk, cpu_chk, cpu_ci_no_chk, cpu_ci_chk)):
            if v_base > 0 and v_chk > 0:
                diff_abs = v_chk - v_base
                diff_pct = (diff_abs / v_base) * 100
                
                # Position label above the taller bar + its error bar
                y_pos = max(v_base + ci_base, v_chk + ci_chk) + cpu_max * 0.02
                
                sign = '+' if diff_abs >= 0 else ''
                color = 'darkred' if diff_abs > 0 else 'darkgreen'
                ax_cpu.text(x_pos[i], y_pos, 
                           f'{sign}{diff_abs:.2f}s\n({sign}{diff_pct:.1f}%)',
                           ha='center', va='bottom', fontsize=8, color=color)
        
        ax_cpu.set_ylabel('Max CPU Time (s)')
        ax_cpu.set_title(f'{node_label} - CPU Time')
        ax_cpu.set_xticks(x_pos)
        ax_cpu.set_xticklabels(x_values)
        ax_cpu.set_xlabel(f'Number of {vary_label}')
        ax_cpu.set_ylim(0, cpu_max)  # Shared y-axis
        ax_cpu.legend()
        ax_cpu.grid(axis='y', alpha=0.3)
        
        # Plot Memory (right column)
        ax_mem = axes[row_idx, 1]
        
        bars3 = ax_mem.bar(x_pos - width/2, mem_no_chk, width,
                           yerr=mem_ci_no_chk, capsize=5,
                           label='Standard MQTT', color='lightblue')
        bars4 = ax_mem.bar(x_pos + width/2, mem_chk, width,
                           yerr=mem_ci_chk, capsize=5,
                           label='MQTT-Chk', color='coral')
        
        # Add difference labels for Memory
        for i, (v_base, v_chk, ci_base, ci_chk) in enumerate(zip(mem_no_chk, mem_chk, mem_ci_no_chk, mem_ci_chk)):
            if v_base > 0 and v_chk > 0:
                diff_abs = v_chk - v_base
                diff_pct = (diff_abs / v_base) * 100
                
                y_pos = max(v_base + ci_base, v_chk + ci_chk) + mem_max * 0.02
                
                sign = '+' if diff_abs >= 0 else ''
                color = 'darkred' if diff_abs > 0 else 'darkgreen'
                ax_mem.text(x_pos[i], y_pos,
                           f'{sign}{diff_abs:.1f}MB\n({sign}{diff_pct:.1f}%)',
                           ha='center', va='bottom', fontsize=8, color=color)
        
        ax_mem.set_ylabel('Max Memory (MB)')
        ax_mem.set_title(f'{node_label} - Memory Usage')
        ax_mem.set_xticks(x_pos)
        ax_mem.set_xticklabels(x_values)
        ax_mem.set_xlabel(f'Number of {vary_label}')
        ax_mem.set_ylim(0, mem_max)  # Shared y-axis
        ax_mem.legend()
        ax_mem.grid(axis='y', alpha=0.3)
    
    fig.suptitle(f'Maximum CPU Time and Memory Usage (Mean ± 95% CI, n={len(run_folders)} runs)\n'
                 f'(Message Size: {target_msg_size}B, Rate: {target_rate} msg/s)', 
                 fontsize=16, y=0.995)
    plt.tight_layout()
    plt.savefig(f'max_cpu_memory_bars_multiruns.pdf', format='pdf', bbox_inches='tight')
    plt.show()
    
    return fig



from plotting.plotting_helper import (
    SUBSCRIBE_CONFIG,
    create_operation_config,
    timeseries_plotting,
    timeseries,
    plot_operation_summary,
)


if __name__ == "__main__":
    # gc_latency_comparisons(625) #this works ok
    # for r in [50, 100, 500, 1000, 5000, 10000]:
    #     plot_publish_ticker("lower_backpressure_threshold", rate=r) #works ok
    # chk_latency_timeseries() # works ok
    chk_offered_achieved_throughput() #works ok
    # latency_barplots("latency_comparisons")
    #plot_benchmark_timeseries("1711_memory_cpu_test")
    
    # # plot_max_cpu_memory_bars2("2011_test_run2*", verbose=True)
    # plot_subscribe_timeseries("../PubSubChk-Server/test/subscribe_*.csv")
    
    # # Summary bar plot (last 10 ops only)
    # plot_subscribe_summary("../PubSubChk-Server/test/subscribe_*.csv", kind="bar")
    
    # # Summary box plot
    # plot_subscribe_summary("../PubSubChk-Server/test/subscribe_*.csv", kind="box")
    
    # Lookup analysis (new)
    # LOOKUP_CONFIG = create_operation_config(
    # start_reason="LookupStarted",
    # end_reason="LookupDone",
    # filename_prefix="climembership_",
    # phase_defs=[
    #     ("LookupReceivedFromBroker", "LookupRootRequestStarted", "broker_processing_ms"),
    #     ("LookupRootRequestStarted", "LookupRootRequestReceived", "root_request_ms"),
    #     ("LookupProofValidationStarted", "LookupProofValidationDone", "proof_validation_ms"),
    # ])
    # MULTIACK_CONFIG = create_operation_config(
    # start_reason="MultiAckStarted",
    # end_reason="MultiAckDone",
    # filename_prefix="climultiack_",
    # phase_defs=[
    #     ("MultiAckPubkeyRequestStarted", "MultiAckPubkeyRequestReceived", "pubkey_request_ms"),
    #     ("MultiAckValidationStarted", "MultiAckValidationDone", "multiack_validation_ms"),
    #     ("MultiAckStarted", "MultiAckReceivedFromBroker", "broker_processing_ms"),
    # ])

    # plot_operation_timeseries(
    #     "../PubSubChk-Server/test/climembership_*.csv",
    #     LOOKUP_CONFIG,
    #     group_by="n_sub",
    #     operation_name="Lookup",
    #     par_included=[15, 63, 127, 255],
    #     include_phases=True
    # )

    # plot_operation_timeseries(
    #     "../PubSubChk-Server/test/climembership_*.csv",
    #     LOOKUP_CONFIG,
    #     group_by="n_topics",
    #     operation_name="Lookup",
    #     par_included=[5, 10, 20, 50, 100],
    #     include_phases=True
    # )
    # grouped = timeseries(
    #     "../PubSubChk-Server/test/climultiack_*.csv",
    #     MULTIACK_CONFIG,
    #     group_by="n_sub",
    #     operation_name="Multiack",
    #     par_included=[15, 63, 127, 256],
    #     include_phases=True,
    # )
    # timeseries_plotting(
    #     grouped = grouped,
    #     group_by="n_sub",
    #     operation_name="Multiack",
    #     par_included=[15, 63, 127, 256],
    #     include_phases=True,
    # )

    # # plot_operation_summary(
    # #     "../PubSubChk-Server/test/climembership_*.csv",
    # #     LOOKUP_CONFIG,
    # #     group_by="n_sub",
    # #     operation_name="Lookup",
    # #     kind="bar",
    # #     n_samples=20
    # # )
    
    # plot_operation_summary(
    #     "../PubSubChk-Server/test/climembership_*.csv",
    #     LOOKUP_CONFIG,
    #     group_by="n_topics",
    #     operation_name="Lookup",
    #     kind="bar",
    #     n_samples=10
    # )
    # plot_operation_summary(
    #     "../PubSubChk-Server/test/climultiack_*.csv",
    #     MULTIACK_CONFIG,
    #     group_by="n_sub",
    #     operation_name="Multiack",
    #     kind="bar",
    #     n_samples=30
    # )





    # main()
    # latencies_test()