import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--task", type=str, required=True)
    parser.add_argument("--file_date", type=str, required=False)

    args = parser.parse_args()

    print(f"MAIN EJECUTADO. Tarea: {args.task}, file_date: {args.file_date}")