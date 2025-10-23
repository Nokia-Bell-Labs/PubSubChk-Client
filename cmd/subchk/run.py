import os
import subprocess
import signal
import itertools

# def build_command(message_count, chk):
#     return [
#         "go", "run", "--tags=trace", ".\\cmd\\subchk\\main.go",
#         "-qos", "1",
#         "-publishers", "1",
#         "-subscribers", "1",
#         f"-message{message_count}",
#         "-batch", "1",
#         "-iterations", "600",
#         f"-chk={str(chk).lower()}"
#     ]

def testbench():
    # message_counts = [1000, 10000, 100000, 1000000]
    message_counts = [1000000]
    # chk_values = ["true", "false"]
    chk_values = ["false"]
    # rates = [10, 50, 100, 500, 1000, 5000, 10000]
    rates=[10]
    results = []
    experiment_name = "testing"
    if not os.path.exists("cmd/subchk/"+experiment_name):
        os.makedirs("cmd/subchk/"+experiment_name)
    for message_count, chk, rate in itertools.product(message_counts, chk_values, rates):
        try:
            broker_proc = subprocess.Popen(["../PubSubChk-Server/main", "-out", f"cmd/subchk/{experiment_name}/broker_trace", "-chk="+chk],stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        except subprocess.CalledProcessError as e:
            results.append((cmd, e.stdout, e.stderr, e.returncode))
        for line in broker_proc.stdout:
            print("BROKER:", line.strip())  # optional live print
            if "started" in line or "ready" in line or line.strip():
                # First output seen (adjust to your program's startup message)
                break

        clients_cmd = ["go", "run", "--tags=trace", "cmd/subchk/main.go",
        "-qos", "1",
        "-publishers", "1",
        "-subscribers", "1",
        "-message="+str(message_count),
        "-rate",str(rate),
        "-iterations", "1",
        "-chk="+chk,
        "-time", "90",
        "-out", f"{experiment_name}/trace"]
        print(f"Running: {' '.join(clients_cmd)}")
        try:
            result = subprocess.run(clients_cmd, capture_output=True, text=True, check=True)
            results.append((clients_cmd, result.stdout, result.stderr, result.returncode))
        except subprocess.CalledProcessError as e:
            results.append((clients_cmd, e.stdout, e.stderr, e.returncode))
    
        print("→ Stopping broker")
        # broker_proc.send_signal(signal.SIGINT)
        try:
            if os.name == "nt":
                # Prefer CTRL_BREAK_EVENT (delivers os.Interrupt to Go)
                broker_proc.send_signal(signal.CTRL_BREAK_EVENT)
            else:
                broker_proc.send_signal(signal.SIGINT)
        except ValueError:
            # Unsupported signal (older Python/Windows) — fall back
            if os.name == "nt":
                broker_proc.terminate()
            else:
                broker_proc.kill()

        # Wait for clean shutdown
        try:
            broker_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            print("→ Force killing broker")
            broker_proc.kill()

    
    return results

if __name__ == "__main__":
    test_results = testbench()
    for cmd, stdout, stderr, returncode in test_results:
        print(f"Command: {' '.join(cmd)}")
        print(f"Return code: {returncode}")
        print(f"STDOUT:\n{stdout}")
        print(f"STDERR:\n{stderr}")
        print("="*40)