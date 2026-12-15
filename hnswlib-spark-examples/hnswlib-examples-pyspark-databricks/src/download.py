import argparse
import os
import shutil
import tempfile
import urllib.request
import zipfile


def main():
    parser = argparse.ArgumentParser(description="Download the input dataset")
    parser.add_argument("--url", type=str)
    parser.add_argument("--file", type=str)
    parser.add_argument("--output", type=str)
    args = parser.parse_args()

    if os.path.exists(args.output):
        return

    os.makedirs(os.path.dirname(args.output), exist_ok=True)

    with tempfile.TemporaryDirectory() as tmp_dir:
        zip_path = os.path.join(tmp_dir, "dataset.zip")

        with urllib.request.urlopen(args.url) as response, open(zip_path, "wb") as out:
            shutil.copyfileobj(response, out)

        with zipfile.ZipFile(zip_path) as zip_file, zip_file.open(args.file) as src, open(args.output, "wb") as dst:
            shutil.copyfileobj(src, dst)


if __name__ == "__main__":
    main()
