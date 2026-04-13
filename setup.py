from setuptools import setup, find_packages

setup(
    name="mini-spark",
    version="0.1.0",
    description="A simplified distributed computing engine inspired by Apache Spark",
    author="Mini Spark Team",
    packages=find_packages(),
    python_requires=">=3.7",
    install_requires=[],
    extras_require={
        "dev": ["pytest>=7.0.0"],
    },
    entry_points={
        "console_scripts": [
            "mini-spark=mini_spark.api.context:main",
        ],
    },
)