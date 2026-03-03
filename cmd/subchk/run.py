import os
import subprocess
import signal
import itertools
import psutil
import time 
import csv
import threading
import yaml
import shlex

def spawn_process(cmd, host=None, remote_work_dir=None, stdout=None, stderr=None, ssh_options=None):
    """
    Spawn a process locally or remotely via SSH.
    
    For remote: stdout/stderr are saved on the remote machine, not streamed back.
    Returns (Popen object, host, remote_stdout_path, remote_stderr_path)
    """
    if host and host != "localhost":
        # Remote execution
        # Build command that redirects stdout/stderr on remote side
        cmd_str = " ".join(shlex.quote(arg) for arg in cmd)
        
        # Get remote log paths from local file objects if provided
        remote_stdout = None
        remote_stderr = None
        
        if stdout:
            remote_stdout = os.path.join(remote_work_dir, os.path.basename(stdout.name))
        if stderr:
            remote_stderr = os.path.join(remote_work_dir, os.path.basename(stderr.name))
        
        # Close local file handles since we're writing remotely
        if stdout:
            stdout.close()
        if stderr:
            stderr.close()
        
        # Build SSH command with remote redirection
        ssh_redirect = ""
        if remote_stdout and remote_stderr:
            ssh_redirect = f" > {shlex.quote(remote_stdout)} 2> {shlex.quote(remote_stderr)}"
        elif remote_stdout:
            ssh_redirect = f" > {shlex.quote(remote_stdout)}"
        elif remote_stderr:
            ssh_redirect = f" 2> {shlex.quote(remote_stderr)}"
        
        # Build SSH options string
        ssh_opts = ""
        if ssh_options:
            ssh_opts = " " + " ".join(ssh_options)
        
        # Change directory to remote_work_dir before executing the command
        ssh_cmd = f"ssh{ssh_opts} {host} 'cd {shlex.quote(remote_work_dir)} && {cmd_str}{ssh_redirect}'"
        
        proc = subprocess.Popen(
            ssh_cmd,
            shell=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        
        return proc, host, remote_stdout, remote_stderr
    else:
        # Local execution
        proc = subprocess.Popen(
            cmd,
            stdout=stdout,
            stderr=stderr,
            text=True,
        )
        return proc, None, None, None


def copy_remote_files(host, remote_paths, local_dir, ssh_options=None):
    """
    Copy files from remote host to local directory using SCP.
    remote_paths: list of remote file paths
    """
    if not remote_paths:
        return
    
    os.makedirs(local_dir, exist_ok=True)
    
    for remote_path in remote_paths:
        if not remote_path:
            continue
        try:
            local_filename = os.path.basename(remote_path)
            local_path = os.path.join(local_dir, local_filename)
            
            # Use scp to copy the file
            scp_cmd = ["scp"]
            if ssh_options:
                scp_cmd.extend(ssh_options)
            scp_cmd.extend([f"{host}:{remote_path}", local_path])
            result = subprocess.run(scp_cmd, capture_output=True, timeout=30)
            
            if result.returncode == 0:
                print(f"  ✓ Copied {remote_path} from {host}")
            else:
                print(f"  ✗ Failed to copy {remote_path} from {host}: {result.stderr.decode()}")
        except Exception as e:
            print(f"  ✗ Error copying {remote_path} from {host}: {e}")


def copy_remote_directory(host, remote_dir, local_dir, ssh_options=None):
    """
    Recursively copy entire directory from remote host using SCP.
    """
    os.makedirs(local_dir, exist_ok=True)
    
    try:
        # Use scp -r to recursively copy
        scp_cmd = ["scp", "-r"]
        if ssh_options:
            scp_cmd.extend(ssh_options)
        scp_cmd.extend([f"{host}:{remote_dir}/", local_dir])
        result = subprocess.run(scp_cmd, capture_output=True, timeout=60)
        
        if result.returncode == 0:
            print(f"  ✓ Copied directory {remote_dir} from {host}")
        else:
            print(f"  ✗ Failed to copy directory {remote_dir} from {host}: {result.stderr.decode()}")
    except Exception as e:
        print(f"  ✗ Error copying directory {remote_dir} from {host}: {e}")


def set_network_latency(hosts, latency_ms, ssh_options=None):
    """
    Set network latency using tc on remote hosts.
    latency_ms: one-way latency in milliseconds (will be applied to egress)
    """
    if not hosts or latency_ms <= 0:
        return
    
    # tc netem uses half the RTT plus some jitter (1ms) with normal distribution
    half_latency = latency_ms / 2
    tc_cmd = f"sudo tc qdisc replace dev ens5 root netem delay {half_latency:.3f}ms 1ms distribution normal"
    
    print(f"\n→ Setting network latency: {latency_ms}ms RTT ({half_latency:.3f}ms one-way + 1ms jitter)")
    
    for host in hosts:
        if host == 'localhost':
            # Run locally
            try:
                result = subprocess.run(tc_cmd, shell=True, capture_output=True, timeout=10)
                if result.returncode == 0:
                    print(f"  ✓ Set latency on {host}")
                else:
                    print(f"  ✗ Failed to set latency on {host}: {result.stderr.decode()}")
            except Exception as e:
                print(f"  ✗ Error setting latency on {host}: {e}")
        else:
            # Run remotely via SSH
            ssh_opts = ""
            if ssh_options:
                ssh_opts = " " + " ".join(ssh_options)
            
            ssh_cmd = f"ssh{ssh_opts} {host} '{tc_cmd}'"
            try:
                result = subprocess.run(ssh_cmd, shell=True, capture_output=True, timeout=10)
                if result.returncode == 0:
                    print(f"  ✓ Set latency on {host}")
                else:
                    print(f"  ✗ Failed to set latency on {host}: {result.stderr.decode()}")
            except Exception as e:
                print(f"  ✗ Error setting latency on {host}: {e}")


def reset_network_latency(hosts, ssh_options=None):
    """
    Reset network latency (remove tc qdisc) on remote hosts.
    """
    if not hosts:
        return
    
    tc_cmd = "sudo tc qdisc del dev ens5 root 2>/dev/null || true"
    
    print(f"\n→ Resetting network latency")
    
    for host in hosts:
        if host == 'localhost':
            # Run locally
            try:
                result = subprocess.run(tc_cmd, shell=True, capture_output=True, timeout=10)
                if result.returncode == 0:
                    print(f"  ✓ Reset latency on {host}")
                else:
                    print(f"  ✗ Failed to reset latency on {host}: {result.stderr.decode()}")
            except Exception as e:
                print(f"  ✗ Error resetting latency on {host}: {e}")
        else:
            # Run remotely via SSH
            ssh_opts = ""
            if ssh_options:
                ssh_opts = " " + " ".join(ssh_options)
            
            ssh_cmd = f"ssh{ssh_opts} {host} '{tc_cmd}'"
            try:
                result = subprocess.run(ssh_cmd, shell=True, capture_output=True, timeout=10)
                if result.returncode == 0:
                    print(f"  ✓ Reset latency on {host}")
                else:
                    print(f"  ✗ Failed to reset latency on {host}: {result.stderr.decode()}")
            except Exception as e:
                print(f"  ✗ Error resetting latency on {host}: {e}")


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
    Only monitors local processes (remote processes are skipped).

    procs_roles: list of (subprocess.Popen, role_string, host)
    csv_path: output CSV file path
    interval_sec: sampling interval
    """
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)

    # Create psutil.Process objects (some may die early)
    ps_procs = []
    for proc, role, host in procs_roles:
        if host:  # Skip remote processes
            ps_procs.append((None, role, host))
            continue
            
        try:
            ps_procs.append((psutil.Process(proc.pid), role, host))
        except psutil.NoSuchProcess:
            ps_procs.append((None, role, host))

    t0 = time.time()
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CPU_TS_FIELDS)
        writer.writeheader()

        while True:
            any_alive = False
            now = time.time()
            ts_ns = int((now - t0) * 1e9)

            for (p, role, host), (proc, _, _) in zip(ps_procs, procs_roles):
                if p is None:  # Remote or dead process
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



def testbench(cfg):
    # Get execution mode
    mode = cfg.get('mode', 'local')  # 'local' or 'distributed'
    
    # Get host configuration for distributed mode
    broker_host = cfg.get('broker_host', 'localhost')  # Where to run the broker
    broker_address = cfg.get('broker_address', 'localhost')  # Address clients use to connect
    publisher_hosts = cfg.get('publisher_hosts', [])
    subscriber_hosts = cfg.get('subscriber_hosts', [])
    remote_work_dir = cfg.get('client_remote_work_dir', '/tmp/pubsubchk')
    remote_binary_path = cfg.get('remote_binary_path', './main')
    
    # Get network latency simulation parameter (RTT in ms)
    latency_ms = cfg.get('latency_ms', 0)
    
    # Get SSH options for distributed mode
    ssh_key_path = cfg.get('ssh_key_path', '~/.ssh/controller')
    ssh_options = None
    if mode == 'distributed':
        ssh_options = [
            '-o', 'StrictHostKeyChecking=accept-new',
            '-o', 'BatchMode=yes',
            '-i', os.path.expanduser(ssh_key_path)
        ]
    
    # Define asymmetric pub/sub combinations
    pub_sub_configs = [tuple(x) for x in cfg['pub_sub_configs']]

    message_counts = cfg['message_counts']
    chk_values = cfg['chk_values']
    rates = cfg['rates']
    ex_time = cfg['ex_time']
    results = []
    n_runs = cfg['n_runs']
    async_flag = cfg["async_flag"]
    cfg_name = cfg['name']

    print(f"Running in {mode.upper()} mode")
    
    # Set network latency on all hosts (broker + clients) if configured
    all_hosts = [broker_host] + list(set(publisher_hosts + subscriber_hosts))
    if mode == 'distributed' and latency_ms > 0:
        set_network_latency(all_hosts, latency_ms, ssh_options)
    
    try:
        for _run in range(n_runs):
            print(f"\n########## TEST RUN {_run+1}/{n_runs} ##########")
            experiment_name = cfg_name + str(_run+1)
            base_dir = f"cmd/subchk/{experiment_name}"

            if not os.path.exists(base_dir):
                os.makedirs(base_dir)
                
            for (n_pubs, n_subs), message_count, chk in itertools.product(pub_sub_configs, message_counts, chk_values):
                print(f"\n{'='*60}")
                print(f"Testing: n_pubs={n_pubs}, n_subs={n_subs}, message_count={message_count}, chk={chk}")
                print(f"{'='*60}")
                
                for rate in rates:
                    print(f"\n→ Testing rate: {rate} msg/s")
                    
                    # Track remote files to copy back
                    remote_files_to_copy = []  # (host, [remote_paths], local_dir)
                    
                    # Start broker
                    try:
                        cmd = ["../PubSubChk-Server/main", 
                            "-out", f"cmd/subchk/{experiment_name}/broker", 
                            "-chk="+chk,
                            f"-async={async_flag}",
                            "-filename", f"_{n_pubs}_{n_subs}_{message_count}_{rate}",
                            "-memfilename", f"_mem_{n_pubs}_{n_subs}_{message_count}_{rate}"]
                        
                        broker_stdout = open(f"{base_dir}/broker{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log", "w")
                        broker_stderr = open(f"{base_dir}/broker{'_chk' if chk == 'true' else ''}_stderr_{n_pubs}_{n_subs}_{rate}.log", "w")
                        
                        print(f"Starting broker: {' '.join(cmd)}")
                        
                        if mode == 'distributed' and broker_host != 'localhost':
                            broker_proc, b_host, b_stdout, b_stderr = spawn_process(
                                cmd, broker_host, remote_work_dir, broker_stdout, broker_stderr, ssh_options
                            )
                            if b_stdout or b_stderr:
                                remote_files_to_copy.append((broker_host, [b_stdout, b_stderr], base_dir))
                            # Also copy broker output directory
                            remote_broker_out = f"{remote_work_dir}/cmd/subchk/{experiment_name}/broker"
                            remote_files_to_copy.append((broker_host, [remote_broker_out], base_dir))
                        else:
                            broker_proc, _, _, _ = spawn_process(
                                cmd, None, None, broker_stdout, broker_stderr
                            )
                            
                    except Exception as e:
                        print(f"Broker failed to start: {e}")
                        continue
                    
                    # Wait for broker startup
                    if mode == 'local' or broker_host == 'localhost':
                        broker_log_path = f"{base_dir}/broker{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log"
                        start = time.time()
                        timeout = 10

                        while time.time() - start < timeout:
                            try:
                                with open(broker_log_path, "r") as f:
                                    contents = f.read()
                                    if "started" in contents or "ready" in contents:
                                        print("→ Broker started")
                                        break
                            except FileNotFoundError:
                                pass
                            if broker_proc.poll() is not None:
                                print("Broker exited early")
                                break
                            time.sleep(0.5)
                        else:
                            print("Broker did not signal readiness")
                    else:
                        # Remote broker - just wait a bit
                        time.sleep(2)
                        print("→ Broker started (remote)")

                    # Track all processes for CPU monitoring
                    all_procs = [(broker_proc, "broker", broker_host if mode == 'distributed' else None)]
                    
                    # Track log files to close later (only local files)
                    log_files = [] if mode == 'distributed' and broker_host != 'localhost' else [broker_stdout, broker_stderr]
                    
                    # ---------- Start individual subscribers ----------
                    sub_procs = []
                    for sub_id in range(1, n_subs + 1):
                        sub_out = f"{experiment_name}/sub{sub_id}"
                        
                        # Determine host for this subscriber
                        if mode == 'distributed' and subscriber_hosts:
                            sub_host = subscriber_hosts[(sub_id - 1) % len(subscriber_hosts)]
                        else:
                            sub_host = None
                        
                        # Open log files for this subscriber
                        sub_stdout = open(f"{base_dir}/sub{sub_id}{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log", "w")
                        sub_stderr = open(f"{base_dir}/sub{sub_id}{'_chk' if chk == 'true' else ''}_stderr_{n_pubs}_{n_subs}_{rate}.log", "w")
                        
                        sub_cmd = [
                            "./main" if not sub_host else remote_binary_path,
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
                        
                        # Add broker flag if broker address is not localhost
                        if broker_address != 'localhost':
                            sub_cmd.extend(["-broker", f"tcp://{broker_address}:1883"])
                        print(f"Starting subscriber {sub_id}/{n_subs} on {sub_host or 'local'}: {' '.join(sub_cmd)}")
                        
                        try:
                            sub_proc, s_host, s_stdout, s_stderr = spawn_process(
                                sub_cmd, sub_host, remote_work_dir, sub_stdout, sub_stderr, ssh_options
                            )
                            sub_procs.append((sub_proc, sub_id, s_host))
                            all_procs.append((sub_proc, f"subscriber{sub_id}", s_host))
                            
                            # Track remote files
                            if s_host:
                                remote_sub_out = f"{remote_work_dir}/cmd/subchk/{experiment_name}/"
                                remote_files_to_copy.append((s_host, [s_stdout, s_stderr, remote_sub_out], base_dir))
                            else:
                                log_files.extend([sub_stdout, sub_stderr])
                                
                        except Exception as e:
                            print(f"  Subscriber {sub_id} failed to start: {e}")
                            # Clean up all and skip
                            for sp, _, _ in sub_procs:
                                sp.terminate()
                                sp.wait(timeout=2)
                            broker_proc.terminate()
                            broker_proc.wait(timeout=5)
                            # Close all log files
                            for lf in log_files:
                                if lf and not lf.closed:
                                    lf.close()
                            continue

                    # Give subscribers a moment to connect
                    time.sleep(1.0)

                    # ---------- Start individual publishers ----------
                    pub_procs = []
                    for pub_id in range(1, n_pubs + 1):
                        pub_out = f"{experiment_name}/pub{pub_id}"
                        
                        # Determine host for this publisher
                        if mode == 'distributed' and publisher_hosts:
                            pub_host = publisher_hosts[(pub_id - 1) % len(publisher_hosts)]
                        else:
                            pub_host = None
                        
                        # Open log files for this publisher
                        pub_stdout = open(f"{base_dir}/pub{pub_id}{'_chk' if chk == 'true' else ''}_stdout_{n_pubs}_{n_subs}_{rate}.log", "w")
                        pub_stderr = open(f"{base_dir}/pub{pub_id}{'_chk' if chk == 'true' else ''}_stderr_{n_pubs}_{n_subs}_{rate}.log", "w")
                        
                        pub_cmd = [
                            "./main" if not pub_host else remote_binary_path,
                            "-qos", "1",
                            "-action", "pub",
                            "-publishers", str(n_pubs),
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
                        
                        # Add broker flag if broker address is not localhost
                        if broker_address != 'localhost':
                            pub_cmd.extend(["-broker", f"tcp://{broker_address}:1883"])
                        print(f"Starting publisher {pub_id}/{n_pubs} on {pub_host or 'local'}: {' '.join(pub_cmd)}")
                        
                        try:
                            pub_proc, p_host, p_stdout, p_stderr = spawn_process(
                                pub_cmd, pub_host, remote_work_dir, pub_stdout, pub_stderr, ssh_options
                            )
                            pub_procs.append((pub_proc, pub_id, p_host))
                            all_procs.append((pub_proc, f"publisher{pub_id}", p_host))
                            
                            # Track remote files
                            if p_host:
                                remote_pub_out = f"{remote_work_dir}/cmd/subchk/{experiment_name}/"
                                remote_files_to_copy.append((p_host, [p_stdout, p_stderr, remote_pub_out], base_dir))
                            else:
                                log_files.extend([pub_stdout, pub_stderr])
                                
                        except Exception as e:
                            print(f"  Publisher {pub_id} failed to start: {e}")
                            # Clean up and skip
                            for pp, _, _ in pub_procs:
                                pp.terminate()
                                pp.wait(timeout=2)
                            for sp, _, _ in sub_procs:
                                sp.terminate()
                                sp.wait(timeout=2)
                            broker_proc.terminate()
                            broker_proc.wait(timeout=5)
                            for lf in log_files:
                                if lf and not lf.closed:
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
                    for pub_proc, pub_id, pub_host in pub_procs:
                        returncode = pub_proc.wait()
                        print(f"Publisher {pub_id} on {pub_host or 'local'} finished with return code: {returncode}")
                        if returncode != 0:
                            print(f"Publisher {pub_id} FAILED - Check logs!")
                            if pub_host:
                                print(f"  Remote log location: {remote_work_dir}/pub{pub_id}_chk_stderr_1_1_{rate}.log")
                    
                    for sub_proc, sub_id, sub_host in sub_procs:
                        returncode = sub_proc.wait()
                        print(f"Subscriber {sub_id} on {sub_host or 'local'} finished with return code: {returncode}")
                        if returncode != 0:
                            print(f"Subscriber {sub_id} FAILED - Check logs!")
                            if sub_host:
                                print(f"  Remote log location: {remote_work_dir}/sub{sub_id}_chk_stderr_1_1_{rate}.log")

                    # Stop broker
                    print("Stopping broker...")
                    try:
                        if mode == 'local' or broker_host == 'localhost':
                            if os.name == "nt":
                                broker_proc.send_signal(signal.CTRL_BREAK_EVENT)
                            else:
                                broker_proc.send_signal(signal.SIGINT)
                        else:
                            # Remote broker - send signal via SSH
                            broker_proc.terminate()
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
                        print("\n CPU monitor did not finish")

                    # Close all local log files
                    for lf in log_files:
                        if lf and not lf.closed:
                            lf.close()

                    # ---------- Copy remote files back ----------
                    if mode == 'distributed' and remote_files_to_copy:
                        print("\nCopying remote files back to broker...")
                        # Group by host for efficiency
                        host_files = {}
                        for host, paths, local_dir in remote_files_to_copy:
                            if host not in host_files:
                                host_files[host] = []
                            host_files[host].append((paths, local_dir))
                        
                        for host, items in host_files.items():
                            print(f"  Copying from {host}...")
                            for paths, local_dir in items:
                                for path in paths:
                                    if path:
                                        # Check if it's a file (has extension like .log, .csv, .bin)
                                        if path.endswith('.log') or path.endswith('.csv') or path.endswith('.bin'):
                                            copy_remote_files(host, [path], local_dir, ssh_options)
                                        else:
                                            # It's a directory (output directories don't have extensions)
                                            copy_remote_directory(host, path, local_dir, ssh_options)

                    print(f"\n{'='*60}\n")
    
    finally:
        # Always reset network latency at the end
        if mode == 'distributed' and latency_ms > 0:
            reset_network_latency(all_hosts, ssh_options)
    
    return results


if __name__ == "__main__":
    configs = []
    with open("cmd/subchk/configs.yml", 'r') as f:
        data = yaml.safe_load(f)
        configs = data['tests']
    # Uncomment next line to run only last config for testing:
    # configs = [configs[-1]]
    for cfg in configs:
        print(f"\n########## CONFIG: {cfg['name']} ##########\n")
        try:
            test_results = testbench(cfg)
        except Exception as e:
            print(f"\nCampaign '{cfg['name']}' aborted: {e}")
            break
        print("\n=== Test Summary ===")
        for node_id, stdout, stderr, returncode in test_results:
            print(f"Node: {node_id}, Return code: {returncode}")
            if returncode != 0:
                print(f"  ⚠️ Non-zero exit code - check log files")