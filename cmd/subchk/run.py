import os
import subprocess
import signal
import itertools
import psutil
import time 
import csv
import threading

def is_saturated(trace_file, expected_rate, tolerance=0.8):
    """
    Returns True if the system is saturated.
    
    Args:
        trace_file: Path to the trace CSV file
        expected_rate: Expected messages per second
        tolerance: Minimum ratio of actual/expected rate (0.8 = 80%)
    """
    import pandas as pd
    
    try:
        df = pd.read_csv(trace_file)
        
        # Count successful publishes (PublishDone events)
        success_count = len(df[df['reason'] == 'PublishDone'])
        
        # Count dropped messages
        dropped_count = len(df[df['reason'] == 'PublishDropped'])
        
        # Calculate actual rate
        publish_fired = df[df['reason'] == 'PublishFired']
        start_time = publish_fired['timestamp'].min()
        end_time = df['timestamp'].max()
        duration = (end_time - start_time) / 1e9  # ns to seconds
        actual_rate = success_count / duration if duration > 0 else 0
        
        # Check saturation conditions
        drop_rate = dropped_count / (success_count + dropped_count) if (success_count + dropped_count) > 0 else 0
        
        print(f"  Expected rate: {expected_rate} msg/s")
        print(f"  Actual rate: {actual_rate:.2f} msg/s ({actual_rate/expected_rate*100:.1f}%)")
        print(f"  Drop rate: {drop_rate*100:.1f}%")
        
        # Saturated if:
        # 1. Actual rate is significantly below expected (< 80%)
        # 2. Drop rate is high (> 20%)
        if actual_rate < expected_rate * tolerance or drop_rate > 0.20:
            print("SYSTEM SATURATED - Skipping higher rates.")
            return True
            
        return False
        
    except Exception as e:
        print(f"  Error checking saturation: {e}")
        return False

CPU_TS_FIELDS = [
    "ts_ns", "role", "pid", "user_time_s", "system_time_s", "rss_bytes",
]

def monitor_cpu_timeseries(procs_roles, csv_path, interval_sec=0.5):
    """
    Periodically sample CPU times and RSS for a set of processes until all exit.

    procs_roles: list of (subprocess.Popen, role_string)
    csv_path: output CSV file path
    interval_sec: sampling interval
    """
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)

    # Create psutil.Process objects (some may die early)
    ps_procs = []
    for proc, role in procs_roles:
        try:
            ps_procs.append((psutil.Process(proc.pid), role))
        except psutil.NoSuchProcess:
            # process already dead; still log zero once
            ps_procs.append((None, role))

    t0 = time.time()
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CPU_TS_FIELDS)
        writer.writeheader()

        while True:
            any_alive = False
            now = time.time()
            ts_ns = int((now - t0) * 1e9)

            for (p, role), (proc, _) in zip(ps_procs, procs_roles):
                # If the Popen has ended, p.is_running() will become False
                if p is None:
                    # Process never existed or already gone; write nothing
                    continue

                try:
                    if p.is_running() and proc.poll() is None:
                        any_alive = True
                    # We still record a point even if exiting; last sample is fine.
                    cpu = p.cpu_times()
                    mem = p.memory_info()
                    writer.writerow(
                        {
                            "ts_ns": ts_ns,
                            "role": role,
                            "pid": p.pid,
                            "user_time_s": cpu.user,
                            "system_time_s": cpu.system,
                            "rss_bytes": mem.rss,
                        }
                    )
                except psutil.NoSuchProcess:
                    # Process died between is_running() and memory_info(); skip
                    continue

            f.flush()

            if not any_alive:
                break

            time.sleep(interval_sec)



def testbench():
    # Define asymmetric pub/sub combinations
    # Either: 1 pub with varying subs, or 1 sub with varying pubs
    pub_sub_configs = [
        (1, 1),   # 1 pub, 1 sub
        (1, 5),   # 1 pub, 5 subs
        (1, 10),  # 1 pub, 10 subs
        (5, 1),   # 5 pubs, 1 sub
        (10, 1),  # 10 pubs, 1 sub
    ]
    
    message_counts = [1000, 10000, 100000, 1000000]
    #message_counts = [1000]
    chk_values = ["true", "false"]
    # chk_values = ["false"]
    rates = [10, 50, 100, 500, 1000, 5000, 10000]
    # rates=[50]
    ex_time = 80
    results = []
    experiment_name = "1711_memory_cpu_test"
    base_dir = f"cmd/subchk/{experiment_name}"

    if not os.path.exists(base_dir):
        os.makedirs(base_dir)
        
    for (n_pubs, n_subs), message_count, chk in itertools.product(pub_sub_configs, message_counts, chk_values):
        print(f"\n{'='*60}")
        print(f"Testing: n_pubs={n_pubs}, n_subs={n_subs}, message_count={message_count}, chk={chk}")
        print(f"{'='*60}")
        
        for rate in rates:
            print(f"\n→ Testing rate: {rate} msg/s")
            
            # Start broker
            try:
                broker_proc = subprocess.Popen(
                    ["../PubSubChk-Server/main", 
                     "-out", f"cmd/subchk/{experiment_name}/broker_", 
                     "-chk="+chk,
                     "-filename", f"_{n_pubs}_{n_subs}_{message_count}_{rate}",
                     "-memfilename", f"_mem_{n_pubs}_{n_subs}_{message_count}_{rate}"],
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
                )
            except subprocess.CalledProcessError as e:
                print(f"Broker failed to start: {e}")
                # results.append((["broker"], "", str(e), e.returncode))
                continue
            
            # Wait for broker startup
            for line in broker_proc.stdout:
                print("BROKER:", line.strip())  # optional live print
                if "started" in line or "ready" in line or line.strip():
                    # First output seen (adjust to your program's startup message)
                    print("→ Broker started")
                    break

            # # Run clients
            # clients_cmd = [
            #     "go", "run", "--tags=trace", "cmd/subchk/main.go",
            #     "-qos", "1",
            #     "-publishers", "1",
            #     "-subscribers", "1",
            #     "-message="+str(message_count),
            #     "-rate", str(rate),
            #     "-iterations", "1",
            #     "-chk="+chk,
            #     "-time", "10",
            #     "-out", f"{experiment_name}/trace"
            # ]

            sub_out = f"{experiment_name}/sub"
            sub_cmd = [
                "go",
                "run",
                "--tags=trace",
                "cmd/subchk/main.go",
                "-qos",
                "1",
                "-action",
                "sub",
                "-publishers",
                "0",  # ONLY subscriber
                "-subscribers",
                str(n_subs),
                "-message=" + str(message_count),
                "-rate",
                str(rate),
                "-iterations",
                "1",
                "-chk=" + chk,
                "-time",
                str(ex_time),
                "-out",
                sub_out,
            ]
            print(f"Running subscriber: {' '.join(sub_cmd)}")
            try:
                sub_proc = subprocess.Popen(
                    sub_cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
            except subprocess.CalledProcessError as e:
                print(f"  Subscriber failed to start: {e}")
                # stop broker and skip
                try:
                    broker_proc.send_signal(signal.SIGINT)
                except Exception:
                    broker_proc.terminate()
                broker_proc.wait(timeout=5)
                continue

            # Give subscriber a moment to connect
            time.sleep(1.0)

            # ---------- Start publisher (separate process) ----------
            pub_out = f"{experiment_name}/pub"
            pub_cmd = [
                "go",
                "run",
                "--tags=trace",
                "cmd/subchk/main.go",
                "-qos",
                "1",
                "-action",
                "pub",
                "-publishers",
                str(n_pubs),
                "-subscribers",
                "0",  # ONLY publisher
                "-message=" + str(message_count),
                "-rate",
                str(rate),
                "-iterations",
                "1",
                "-chk=" + chk,
                "-time",
                str(ex_time),
                "-out",
                pub_out,
            ]
            print(f"Running publisher: {' '.join(pub_cmd)}")

            try:
                pub_proc = subprocess.Popen(
                    pub_cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
            except subprocess.CalledProcessError as e:
                print("Publisher failed to start:", e)
                # clean up subscriber & broker
                try:
                    sub_proc.send_signal(signal.SIGINT)
                except Exception:
                    sub_proc.terminate()
                sub_proc.wait(timeout=5)

                try:
                    broker_proc.send_signal(signal.SIGINT)
                except Exception:
                    broker_proc.terminate()
                broker_proc.wait(timeout=5)
                continue

            # ---------- Start CPU time-series monitor in background ----------
            cpu_csv = os.path.join(
                base_dir,
                f"cpu_{n_pubs}_{n_subs}_{message_count}_{rate}_1.csv",
            )
            monitor_thread = threading.Thread(
                target=monitor_cpu_timeseries,
                args=(
                    [
                        (broker_proc, "broker"),
                        (sub_proc, "subscriber"),
                        (pub_proc, "publisher"),
                    ],
                    cpu_csv,
                    0.1,  # sampling interval (seconds)
                ),
                daemon=True,
            )
            monitor_thread.start()
            print(f"CPU time-series will be logged to: {cpu_csv}")


            # Wait for publisher to finish (this run)
            pub_stdout, pub_stderr = pub_proc.communicate()
            results.append((pub_cmd, pub_stdout, pub_stderr, pub_proc.returncode))

            # print(f"Running: {' '.join(clients_cmd)}")
            # try:
            #     result = subprocess.run(clients_cmd, capture_output=True, text=True, check=True)
            #     results.append((clients_cmd, result.stdout, result.stderr, result.returncode))
            # except subprocess.CalledProcessError as e:
            #     results.append((clients_cmd, e.stdout, e.stderr, e.returncode))
            # except subprocess.TimeoutExpired:
            #     print("→ Client test timed out")
            #     results.append((clients_cmd, "", "Timeout", -1))

            # Stop broker
            print("Stopping broker...")
            try:
                if os.name == "nt":
                    # Prefer CTRL_BREAK_EVENT (delivers os.Interrupt to Go)
                    broker_proc.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    broker_proc.send_signal(signal.SIGINT)
            except (ValueError, OSError) as e:
                print(f"Signal failed: {e}, using terminate")
                broker_proc.terminate()

            # Wait for clean shutdown
            try:
                broker_proc.wait(timeout=5)
                print("Broker stopped cleanly")
            except subprocess.TimeoutExpired:
                print("Force killing broker")
                broker_proc.kill()
                broker_proc.wait()
                print("Broker killed")

            # Wait for CPU monitor to finish (all procs exited)
            monitor_thread.join(timeout = 2)
            print("CPU monitoring finished")
            if monitor_thread.is_alive():
                print("\n⚠️ CPU monitor did not finish — checking which processes are still running:")
                for proc, role in [(broker_proc, "broker"), (sub_proc, "subscriber"), (pub_proc, "publisher")]:
                    try:
                        p = psutil.Process(proc.pid)
                        alive = p.is_running() and proc.poll() is None
                        print(f"  → {role} (pid {proc.pid}) alive: {alive}")
                    except psutil.NoSuchProcess:
                        print(f"  → {role} (pid unknown) is already gone")


            # Check saturation AFTER broker is fully stopped
            trace_file = f"cmd/subchk/{experiment_name}/pub_{'chk_' if chk=='true' else ''}{n_pubs}_0_{message_count}_{rate}_1.bin.csv"
            print(f"Checking saturation in: {trace_file}")
            
            if os.path.exists(trace_file):
                if is_saturated(trace_file, rate):
                    print(f"\n  Saturation detected, stopping further tests for message_count={message_count}, chk={chk}")
                    break
            else:
                print(f"⚠️  Trace file not found: {trace_file}")
    
    return results

if __name__ == "__main__":
    test_results = testbench()
    for cmd, stdout, stderr, returncode in test_results:
        print(f"Command: {' '.join(cmd)}")
        print(f"Return code: {returncode}")
        # print(f"STDOUT:\n{stdout}")
        # print(f"STDERR:\n{stderr}")
        print("="*40)