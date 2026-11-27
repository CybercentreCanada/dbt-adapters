# Repository Instructions

## Multi-Module Architecture
This is a multi-module Git repository opened at the workspace root. Each module is self-contained and manages its own Spec Kit configuration, constitution, and feature specifications.

- **Modules**: Update this list with your actual module directories (e.g., `dbt-spark/`).
- **Root `.github/`**: Contains shared Copilot instructions and Spec Kit skills/prompts for workspace-wide discovery.

---

## Spec Kit Multi-Module Routing Rules

When executing any `/speckit-*` skill or working on feature specifications, strictly follow these rules:

### 1. Never Create Root Spec Directories
- **Do NOT** create `.specify/` or `specs/` at the repository root.
- All Spec Kit memory, templates, scripts, and generated artifacts must live inside the target module (`<module>/.specify/` and `<module>/specs/`).

### 2. Identify the Target Module First
Before running any Spec Kit command or script:
1. Determine the target module from the user's prompt, active file context, or referenced file paths.
2. If the target module is ambiguous or affects multiple modules, **ask the user which module(s) to target** before generating files or running scripts.
3. For cross-module features, create separate, scoped specs in each affected module rather than combining them into one directory.

### 3. Scope Scripts and Working Directories to the Module
Spec Kit's default skill instructions assume scripts run from the workspace root. Override that behavior as follows:
- Always set the working directory to `<module>/` (`cd <module>`) **or** pass `SPECIFY_INIT_DIR=<module>` when invoking Spec Kit scripts (e.g., `create-new-feature.sh`, `setup-plan.sh`, `check-prerequisites.sh`).
- Ensure any paths returned by helper scripts (`FEATURE_DIR`, `SPEC_FILE`, `IMPL_PLAN`, `TASKS`) are resolved relative to `<module>/` (i.e., `<module>/specs/<branch-or-feature>/...`).

### 4. Read Module-Specific Context
- **Constitution**: Always load `<module>/.specify/memory/constitution.md` as the governing rulebook for architectural and coding decisions in that module. Ignore constitutions from unrelated modules unless inspecting a shared interface/contract.
- **Templates**: Use templates from `<module>/.specify/templates/` rather than assuming root-level templates.
- **Codebase Scope**: Restrict implementation planning and task execution (`/speckit-plan`, `/speckit-tasks`, `/speckit-implement`) to `<module>/` unless the spec explicitly defines an integration contract with another module.
