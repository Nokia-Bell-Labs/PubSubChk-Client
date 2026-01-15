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
    pub_sub_configs = [
        # (1, 5),   # 1 pub, 5 subs
        # (1, 10),  # 1 pub, 10 subs
        # (1, 20),  # 1 pub, 20 subs
        # (5, 1),   # 5 pubs, 1 sub
        # (10, 1),  # 10 pubs, 1 sub
        # (12, 1),  # 12 pubs, 1 sub
        (1, 1),   # 1 pub, 1 sub
    ]
    
    # message_counts = [1000, 10000, 100000, 1000000]
    message_counts = [1000]
    chk_values = ["true", "false"]
    # chk_values = ["true"]
    # rates = [50, 100, 500, 1000, 1500]#, 5000, 10000]
    rates=[100]#, 2000, 3000]
    ex_time = 60
    results = []
    n_runs = 1
    async_flag = "true"
    
    for _run in range(n_runs):
        print(f"\n########## TEST RUN {_run+1}/{n_runs} ##########")
        experiment_name = "1612_comparisons_async"+str(_run+1)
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
                    cmd = ["../PubSubChk-Server/main", 
                        "-out", f"cmd/subchk/{experiment_name}/broker", 
                        "-chk="+chk,
                        f"-async={async_flag}",
                        "-filename", f"_{n_pubs}_{n_subs}_{message_count}_{rate}",
                        "-memfilename", f"_mem_{n_pubs}_{n_subs}_{message_count}_{rate}"]
                    print(f"Starting broker: {' '.join(cmd)}")
                    broker_stdout = open(f"{base_dir}/broker{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log", "w")
                    broker_stderr = open(f"{base_dir}/broker{'_chk' if chk == 'true' else ''}_stderr_{n_pubs}_{n_subs}_{rate}.log", "w")

                    broker_proc = subprocess.Popen(
                        cmd,
                        stdout=broker_stdout,
                        stderr=broker_stderr,
                        text=True,
                    )
                except subprocess.CalledProcessError as e:
                    print(f"Broker failed to start: {e}")
                    continue
                
                # Wait for broker startup
                broker_log_path = f"{base_dir}/broker{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log"
                start = time.time()
                timeout = 10

                while time.time() - start < timeout:
                    with open(broker_log_path, "r") as f:
                        contents = f.read()
                        if "started" in contents or "ready" in contents:
                            print("→ Broker started")
                            break
                    if broker_proc.poll() is not None:
                        print("Broker exited early")
                        break
                    time.sleep(0.5)
                else:
                    print("Broker did not signal readiness")
                    continue

                # Track all processes for CPU monitoring
                all_procs = [(broker_proc, "broker")]
                
                # Track log files to close later
                log_files = [broker_stdout, broker_stderr]
                
                # ---------- Start individual subscribers ----------
                sub_procs = []
                for sub_id in range(1, n_subs + 1):
                    sub_out = f"{experiment_name}/sub{sub_id}"
                    
                    # Open log files for this subscriber
                    sub_stdout = open(f"{base_dir}/sub{sub_id}{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log", "w")
                    sub_stderr = open(f"{base_dir}/sub{sub_id}{'_chk' if chk == 'true' else ''}_stderr_{n_pubs}_{n_subs}_{rate}.log", "w")
                    log_files.extend([sub_stdout, sub_stderr])
                    
                    sub_cmd = [
                        "./main",
                        "-qos", "1",
                        "-action", "sub",
                        "-publishers", str(n_pubs),
                        "-subscribers", str(n_subs),  # Each process has 1 subscriber
                        "-message=" + str(message_count),
                        "-rate", str(rate),
                        "-iterations", "1",
                        "-chk=" + chk,
                        "-time", str(ex_time),
                        "-out", sub_out,
                        "-nodeid", f"{sub_id}",
                        f"-async={async_flag}",
                    ]
                    print(f"Starting subscriber {sub_id}/{n_subs}: {' '.join(sub_cmd)}")
                    
                    try:
                        sub_proc = subprocess.Popen(
                            sub_cmd,
                            stdout=sub_stdout,
                            stderr=sub_stderr,
                            text=True,
                        )
                        sub_procs.append(sub_proc)
                        all_procs.append((sub_proc, f"subscriber{sub_id}"))
                    except subprocess.CalledProcessError as e:
                        print(f"  Subscriber {sub_id} failed to start: {e}")
                        # Clean up all and skip
                        for sp in sub_procs:
                            try:
                                sp.send_signal(signal.SIGINT)
                            except:
                                sp.terminate()
                            sp.wait(timeout=2)
                        try:
                            broker_proc.send_signal(signal.SIGINT)
                        except:
                            broker_proc.terminate()
                        broker_proc.wait(timeout=5)
                        # Close all log files
                        for lf in log_files:
                            lf.close()
                        continue

                # Give subscribers a moment to connect
                time.sleep(1.0)

                # ---------- Start individual publishers ----------
                pub_procs = []
                for pub_id in range(1, n_pubs + 1):
                    pub_out = f"{experiment_name}/pub{pub_id}"
                    
                    # Open log files for this publisher
                    pub_stdout = open(f"{base_dir}/pub{pub_id}{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log", "w")
                    pub_stderr = open(f"{base_dir}/pub{pub_id}{'_chk' if chk == 'true' else ''}_stderr_{n_pubs}_{n_subs}_{rate}.log", "w")
                    log_files.extend([pub_stdout, pub_stderr])
                    
                    pub_cmd = [
                        "./main",
                        "-qos", "1",
                        "-action", "pub",
                        "-publishers", str(n_pubs),  # Each process has 1 publisher
                        "-subscribers", str(n_subs),
                        "-message=" + str(message_count),
                        "-rate", str(rate),
                        "-iterations", "1",
                        "-chk=" + chk,
                        "-time", str(ex_time),
                        "-out", pub_out,
                        "-nodeid", f"{pub_id}",
                        f"-async={async_flag}",
                    ]
                    print(f"Starting publisher {pub_id}/{n_pubs}: {' '.join(pub_cmd)}")
                    
                    try:
                        pub_proc = subprocess.Popen(
                            pub_cmd,
                            stdout=pub_stdout,
                            stderr=pub_stderr,
                            text=True,
                        )
                        pub_procs.append(pub_proc)
                        all_procs.append((pub_proc, f"publisher{pub_id}"))
                    except subprocess.CalledProcessError as e:
                        print(f"  Publisher {pub_id} failed to start: {e}")
                        # Clean up and skip
                        for pp in pub_procs:
                            try:
                                pp.send_signal(signal.SIGINT)
                            except:
                                pp.terminate()
                            pp.wait(timeout=2)
                        for sp in sub_procs:
                            try:
                                sp.send_signal(signal.SIGINT)
                            except:
                                sp.terminate()
                            sp.wait(timeout=2)
                        try:
                            broker_proc.send_signal(signal.SIGINT)
                        except:
                            broker_proc.terminate()
                        broker_proc.wait(timeout=5)
                        # Close all log files
                        for lf in log_files:
                            lf.close()
                        continue

                # ---------- Start CPU time-series monitor in background ----------
                cpu_csv = os.path.join(
                    base_dir,
                    f"cpu{'_chk' if str(chk).lower() == 'true' else ''}_{n_pubs}_{n_subs}_{message_count}_{rate}_1.csv",
                )
                monitor_thread = threading.Thread(
                    target=monitor_cpu_timeseries,
                    args=(
                        all_procs,
                        cpu_csv,
                        0.1,  # sampling interval (seconds)
                    ),
                    daemon=True,
                )
                monitor_thread.start()
                print(f"CPU time-series will be logged to: {cpu_csv}")

                # Wait for all publishers to finish
                for pub_id, pub_proc in enumerate(pub_procs, start=1):
                    pub_proc.wait()
                    print(f"Publisher {pub_id} finished with return code: {pub_proc.returncode}")
                    results.append((
                        f"pub{pub_id}",
                        None,  # stdout goes to file
                        None,  # stderr goes to file
                        pub_proc.returncode
                    ))

                # Wait for all subscribers to finish
                for sub_id, sub_proc in enumerate(sub_procs, start=1):
                    try:
                        sub_proc.wait(timeout=5)
                        print(f"Subscriber {sub_id} finished with return code: {sub_proc.returncode}")
                    except subprocess.TimeoutExpired:
                        print(f"Subscriber {sub_id} timed out, terminating...")
                        sub_proc.terminate()
                        sub_proc.wait()

                # Stop broker
                print("Stopping broker...")
                try:
                    if os.name == "nt":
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

                # Wait for CPU monitor to finish
                monitor_thread.join(timeout=2)
                print("CPU monitoring finished")
                if monitor_thread.is_alive():
                    print("\n⚠️ CPU monitor did not finish")

                # Close all log files
                for lf in log_files:
                    lf.close()

                print(f"\n{'='*60}\n")
    
    return results


if __name__ == "__main__":
    test_results = testbench()
    print("\n=== Test Summary ===")
    for node_id, stdout, stderr, returncode in test_results:
        print(f"Node: {node_id}, Return code: {returncode}")
        if returncode != 0:
            print(f"  ⚠️ Non-zero exit code - check log files")