from pathlib import Path
from src.sample_data import generate_source_data
from src.pipeline import RetailETLPipeline


def main():
    project_root = Path(__file__).resolve().parent
    source_dir = project_root / "data" / "source"
    if not source_dir.exists() or not any(source_dir.glob("*.csv")):
        generate_source_data(project_root)
    pipeline = RetailETLPipeline(project_root)
    pipeline.run()


if __name__ == "__main__":
    main()
