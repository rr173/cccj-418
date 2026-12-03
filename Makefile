.PHONY: compile test demo demo-example demo-all demo-trial clean

PYTHON ?= python3

compile:
	$(PYTHON) -m compileall -q park_sound tests

test: compile
	$(PYTHON) -m unittest discover -s tests -v

demo-example:
	$(PYTHON) -m park_sound.demo --case retransmit

demo-no-pending:
	$(PYTHON) -m park_sound.demo --case no-pending

demo-custody:
	$(PYTHON) -m park_sound.demo --case custody

demo-restart:
	$(PYTHON) -m park_sound.demo --case restart

demo-autonomous:
	$(PYTHON) -m park_sound.demo --case autonomous

demo-all:
	$(PYTHON) -m park_sound.demo --case all

demo-trial:
	$(PYTHON) -m park_sound.demo --case trial

demo: demo-all

clean:
	find park_sound tests -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -rf .pytest_cache
