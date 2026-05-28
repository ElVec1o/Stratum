.PHONY: all venv build test demo clean

all: venv build

venv:
	./scripts/setup_venv.sh

build:
	./scripts/build.sh

test: build
	. .venv/bin/activate && PYTHONPATH=python pytest python/tests -v

demo:
	./scripts/run_demo.sh 02_throughput_bench.py

clean:
	rm -rf code/build .venv python/stratum/__pycache__ python/tests/__pycache__
