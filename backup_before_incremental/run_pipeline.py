
import subprocess
import sys

scripts = [
    "upload_to_s3.py",
    "transform_silver.py",
    "transform_gold.py"
]

for script in scripts:
    print(f"\nRunning {script}...")

    result = subprocess.run(
        [sys.executable, script],
        check=False
    )

    if result.returncode != 0:
        print(f"\nPipeline failed at {script}")
        sys.exit(result.returncode)

print("\nSpotify data pipeline completed successfully!")
