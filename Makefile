PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXT_NAME=pbi_scanner
EXT_CONFIG=${PROJ_DIR}extension_config.cmake
export PATH := ${PROJ_DIR}.venv/bin:${PATH}

include extension-ci-tools/makefiles/duckdb_extension.Makefile

# Shallow submodules may lack tags. Only stamp the release commit.
ifeq ($(shell git -C "$(DUCKDB_SRCDIR)" rev-parse HEAD),8d78114e90a53823803660bf821f6073ac87da8c)
OVERRIDE_GIT_DESCRIBE ?= v2.0.1
endif

.PHONY: pbi_scanner_unit_tests test-pbi-offline test-pbi-wasm

# BUILD_DIR selects release/debug/reldebug output (default: build/release).
pbi_scanner_unit_tests:
	./$(or $(BUILD_DIR),build/release)/pbi_scanner_unit_tests

# Keep the upstream SQL runner and run Catch for each native build type.
ifneq ($(SKIP_TESTS),1)
test_release: BUILD_DIR = build/release
test_debug: BUILD_DIR = build/debug
test_reldebug: BUILD_DIR = build/reldebug
test_release test_debug test_reldebug: pbi_scanner_unit_tests
endif

test-pbi-offline: pbi_scanner_unit_tests
	./build/release/test/unittest "test/sql/pbi_scanner.test"

test-pbi-wasm:
	uv run test/wasm/run_pbi_wasm_smoke.py --platform wasm_eh
	uv run test/wasm/run_pbi_wasm_sqllogictest.py --platform wasm_eh

.PHONY: ensure-uv
ensure-uv:
	@if command -v uv >/dev/null 2>&1; then \
		UV_CMD=uv; \
	elif python3 -m uv --version >/dev/null 2>&1; then \
		UV_CMD="python3 -m uv"; \
	else \
		python3 -m pip install --user --break-system-packages uv >/dev/null 2>&1 || \
			python3 -m pip install --user uv >/dev/null; \
		UV_CMD="python3 -m uv"; \
	fi; \
	$$UV_CMD --version >/dev/null

.PHONY: ensure-format-tools
ensure-format-tools: ensure-uv
	@if command -v uv >/dev/null 2>&1; then \
		UV_CMD=uv; \
	elif python3 -m uv --version >/dev/null 2>&1; then \
		UV_CMD="python3 -m uv"; \
	else \
		python3 -m pip install --user --break-system-packages uv >/dev/null 2>&1 || \
			python3 -m pip install --user uv >/dev/null; \
		UV_CMD="python3 -m uv"; \
	fi; \
	$$UV_CMD run --group format black --version >/dev/null

format-check: ensure-format-tools
	python3 duckdb/scripts/format.py --all --check --directories src test wasm_sql

format-fix: ensure-format-tools
	python3 duckdb/scripts/format.py --all --fix --noconfirm --directories src test wasm_sql

format: format-fix

.PHONY: ensure-tidy-tools
ensure-tidy-tools: ensure-uv
	@if command -v uv >/dev/null 2>&1; then \
		UV_CMD=uv; \
	elif python3 -m uv --version >/dev/null 2>&1; then \
		UV_CMD="python3 -m uv"; \
	else \
		python3 -m pip install --user --break-system-packages uv >/dev/null 2>&1 || \
			python3 -m pip install --user uv >/dev/null; \
		UV_CMD="python3 -m uv"; \
	fi; \
	$$UV_CMD run --group tidy clang-tidy --version >/dev/null

tidy-check: ensure-tidy-tools
