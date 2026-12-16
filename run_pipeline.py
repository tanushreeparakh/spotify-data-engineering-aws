
import subprocess
import sys

scripts = [
    "upload_to_s3.py",
    "transform_silver.py",
    "transform_gold.py"
]

for script in scripts:
    print(f"\n{'=' * 50}")
    print(f"Running {script}")
    print('=' * 50)

    result = subprocess.run(
        [sys.executable, script]
    )

    if result.returncode != 0:
        print(f"Pipeline failed at {script}")
        sys.exit(result.returncode)

print("\nSpotify pipeline completed successfully!")
