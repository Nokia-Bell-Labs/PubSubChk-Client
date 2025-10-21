import os
import subprocess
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
    message_counts = [1000, 10000, 100000, 1000000]
    # message_counts = [1000000]
    chk_values = ["true", "false"]
    #chk_values = ["false"]
    results = []
    experiment_name = "lower_backpressure_threshold"
    if not os.path.exists("cmd/subchk/"+experiment_name):
        os.makedirs("cmd/subchk/"+experiment_name)
    for message_count, chk, rate in itertools.product(message_counts, chk_values, [10, 50, 100, 500, 1000, 5000, 10000]):
        cmd = ["go", "run", "--tags=trace", "./cmd/subchk/main.go",
        "-qos", "1",
        "-publishers", "1",
        "-subscribers", "1",
        "-message="+str(message_count),
        "-rate",str(rate),
        "-iterations", "1",
        "-chk="+chk,
        "-time", "90",
        "-out", f"{experiment_name}/trace"]
        print(f"Running: {' '.join(cmd)}")
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, check=True)
            results.append((cmd, result.stdout, result.stderr, result.returncode))
        except subprocess.CalledProcessError as e:
            results.append((cmd, e.stdout, e.stderr, e.returncode))
    return results

if __name__ == "__main__":
    test_results = testbench()
    for cmd, stdout, stderr, returncode in test_results:
        print(f"Command: {' '.join(cmd)}")
        print(f"Return code: {returncode}")
        # print(f"STDOUT:\n{stdout}")
        # print(f"STDERR:\n{stderr}")
        print("="*40)