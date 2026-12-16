
import json
import subprocess
import sys

CONFIG_FILE = "metadata/pipeline_config.json"

with open(CONFIG_FILE, "r") as file:
    config = json.load(file)

print(f"Starting {config['pipeline_name']}")

# Tasks are executed in dependency order
tasks = [
    "upload_to_s3.py",
    "transform_silver.py",
    "transform_gold.py"
]

for task in tasks:

    print(f"\nExecuting: {task}")

    result = subprocess.run(
        [sys.executable, task]
    )

    if result.returncode != 0:
        print(f"Pipeline failed at {task}")
        sys.exit(result.returncode)

print("\nDynamic pipeline execution completed!")
