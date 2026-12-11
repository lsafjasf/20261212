PYTHON ?= python3

.PHONY: verify test benchmark smoke clean

verify: test benchmark

test:
	$(PYTHON) -m unittest discover -s tests -v

benchmark:
	$(PYTHON) benchmark.py

smoke:
	$(PYTHON) benchmark.py --skip-stress --waiters 1000 --capacity 128 \
		--new-requests 20 --output artifacts/smoke-scale.json

clean:
	rm -rf __pycache__ distributed_semaphore/__pycache__ tests/__pycache__
