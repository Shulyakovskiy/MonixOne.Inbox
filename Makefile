SHELL := /bin/bash

.PHONY: help tools-restore format format-check

help:
	@printf '%s\n' \
		'make tools-restore  Restore pinned local .NET tools' \
		'make format         Format C# files with CSharpier' \
		'make format-check   Check C# formatting without changing files' \
		'make deps-check           Show stable NuGet updates and run the audit' \
		'make deps-update-patch    Update stable patches and apply security fixes' \
		'make deps-update-safe     Update stable minor/patch versions and apply security fixes' \
		'make deps-update-security Update vulnerable direct and transitive packages' \
		'make deps-audit           Fail on known vulnerabilities or prerelease packages' \
		'Security fixes may cross major versions. NuGet checks require jq.'


tools-restore:
	dotnet tool restore

format:
	@set -o pipefail; \
	git ls-files --cached --others --exclude-standard -z -- '*.cs' '*.csx' \
		| xargs -0 dotnet csharpier format

format-check:
	@set -o pipefail; \
	git ls-files --cached --others --exclude-standard -z -- '*.cs' '*.csx' \
		| xargs -0 dotnet csharpier check

DOTNET ?= dotnet
DEPS_ROOT := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))
DEPS_PROJECTS := MonixOne.Inbox.sln
# Let NuGet resolve the existing graph so it can repair it. The final audit is strict.
DEPS_RESTORE_ENV := NuGetAudit=true NuGetAuditMode=all NuGetAuditLevel=low WarningsNotAsErrors='NU1901;NU1902;NU1903;NU1904'

.PHONY: deps-check deps-update-patch deps-update-safe deps-update-security deps-audit deps-restore deps-clear-cache deps-check-tools

deps-check-tools:
	@command -v jq >/dev/null || { echo 'jq is required for NuGet dependency commands' >&2; exit 1; }

deps-check: deps-check-tools
	@set -e; cd "$(DEPS_ROOT)"; \
	for project in $(DEPS_PROJECTS); do \
		$(DEPS_RESTORE_ENV) $(DOTNET) package list --project "$$project" --outdated; \
	done
	+$(MAKE) -C "$(DEPS_ROOT)" deps-audit

deps-update-patch: DEPS_VERSION_LIMIT := --highest-patch
deps-update-safe: DEPS_VERSION_LIMIT := --highest-minor
deps-update-patch deps-update-safe: deps-check-tools
	@set -e; cd "$(DEPS_ROOT)"; \
	for project in $(DEPS_PROJECTS); do \
		report=$$($(DEPS_RESTORE_ENV) $(DOTNET) package list --project "$$project" --outdated $(DEPS_VERSION_LIMIT) --format json); \
		updates=$$(jq -er '[.projects[].frameworks[]?.topLevelPackages[]?] | group_by(.id) | map(map(.id + "@" + .latestVersion) | unique | if length == 1 then .[0] else error("Conflicting stable updates: " + join(", ")) end) | join("\n")' <<< "$$report"); \
		if [ -n "$$updates" ]; then \
			packages=(); \
			while IFS= read -r package; do packages+=("$$package"); done <<< "$$updates"; \
			$(DEPS_RESTORE_ENV) $(DOTNET) package update --project "$$project" "$${packages[@]}"; \
		fi; \
	done
	+$(MAKE) -C "$(DEPS_ROOT)" deps-update-security

deps-update-security: deps-check-tools
	@set -e; cd "$(DEPS_ROOT)"; \
	for project in $(DEPS_PROJECTS); do \
		$(DEPS_RESTORE_ENV) $(DOTNET) package update --project "$$project" --vulnerable; \
	done
	+$(MAKE) -C "$(DEPS_ROOT)" deps-audit

deps-audit: deps-check-tools
	@set -e; cd "$(DEPS_ROOT)"; \
	for project in $(DEPS_PROJECTS); do \
		$(DOTNET) restore "$$project" --force-evaluate --no-http-cache \
			-p:NuGetAudit=true -p:NuGetAuditMode=all -p:NuGetAuditLevel=low -warnaserror:NU1900,NU1901,NU1902,NU1903,NU1904,NU1905; \
		report=$$($(DOTNET) package list --project "$$project" --no-restore --include-transitive --format json); \
		prereleases=$$(jq -er '[.projects[] as $$project | .frameworks[]? | (.topLevelPackages[]?, .transitivePackages[]?) | select(.resolvedVersion | split("+")[0] | contains("-")) | "\($$project.path): \(.id) \(.resolvedVersion)"] | unique | join("\n")' <<< "$$report"); \
		if [ -n "$$prereleases" ]; then \
			printf 'Prerelease NuGet dependencies:\n%s\n' "$$prereleases" >&2; \
			exit 1; \
		fi; \
	done

deps-restore:
	@set -e; cd "$(DEPS_ROOT)"; \
	for project in $(DEPS_PROJECTS); do $(DOTNET) restore "$$project"; done

deps-clear-cache:
	$(DOTNET) nuget locals all --clear
