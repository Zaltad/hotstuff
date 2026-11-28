from pathlib import Path
import sys

def findEmptyTextFiles(rootFolder: str):
    root = Path(rootFolder)
    emptyFiles = []
    for path in root.rglob("*"):
        if path.is_file() and path.suffix.lower() == ".log":
            if path.stat().st_size == 0:
                emptyFiles.append(path)
    return emptyFiles

def main(folder):
    emptyTxtFiles = findEmptyTextFiles(folder)
    if emptyTxtFiles:
        print("Empty text files found:")
        for f in emptyTxtFiles:
            print(f)

if __name__ == "__main__":
    main(sys.argv[1])