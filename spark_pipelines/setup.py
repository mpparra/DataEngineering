from setuptools import setup, find_packages

setup(
    name="f1_pipeline",
    version="0.0.5",  
    packages=find_packages(), 
    install_requires=[
        "pyspark",
        "delta-spark",
    ],
    entry_points={
        "console_scripts": [
            "f1_pipeline=f1_pipeline.main:main"
        ]
    }
)

