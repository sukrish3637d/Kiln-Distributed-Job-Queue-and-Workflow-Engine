from __future__ import annotations

from collections import deque
from typing import Annotated, Any

import orjson
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from kiln.workflow.conditions import (
    ConditionError,
    extract_condition_step_refs,
    validate_condition,
)

MAX_WORKFLOW_STEPS = 5000
MAX_WORKFLOW_DEPTH = 100
MAX_STEP_PAYLOAD_BYTES = 256 * 1024
SYNC_DAG_ADVANCE_CHILD_LIMIT = 50

_KEY_PATTERN = r"^[a-zA-Z0-9._-]+$"


class WorkflowValidationError(ValueError):
    """Raised when a workflow definition fails structural, limit, or DAG validation."""


class WorkflowStepSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    key: Annotated[str, Field(min_length=1, max_length=128, pattern=_KEY_PATTERN)]
    queue: Annotated[str, Field(min_length=1, max_length=128, pattern=_KEY_PATTERN)]
    payload: dict[str, Any] = Field(default_factory=dict)
    depends_on: list[str] = Field(default_factory=list)
    priority: int = Field(default=5, ge=0, le=9)
    max_attempts: int = Field(default=3, ge=1, le=50)
    timeout_s: int = Field(default=300, ge=1, le=86400)
    retry_base_s: float | None = Field(default=None, gt=0)
    retry_cap_s: float | None = Field(default=None, gt=0)
    continue_on_failure: bool = False
    condition: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _validate_retry_bounds(self) -> WorkflowStepSpec:
        if (
            self.retry_base_s is not None
            and self.retry_cap_s is not None
            and self.retry_cap_s < self.retry_base_s
        ):
            raise ValueError("retry_cap_s must be greater than or equal to retry_base_s")
        return self


class WorkflowDefinition(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    steps: list[WorkflowStepSpec]

    @field_validator("name")
    @classmethod
    def _trim_and_check_name(cls, value: str) -> str:
        trimmed = value.strip()
        if not (1 <= len(trimmed) <= 200):
            raise ValueError("Workflow name must be between 1 and 200 non-whitespace characters")
        return trimmed


class ValidatedWorkflow(BaseModel):
    model_config = ConfigDict(frozen=True)

    definition: WorkflowDefinition
    topo_order: list[str]
    root_steps: list[str]
    children: dict[str, list[str]]
    depths: dict[str, int]
    max_depth: int


def _collect_ancestors(
    step_key: str,
    parents_map: dict[str, list[str]],
    cache: dict[str, frozenset[str]],
) -> frozenset[str]:
    cached = cache.get(step_key)
    if cached is not None:
        return cached

    ancestors: set[str] = set()
    stack = list(parents_map[step_key])
    while stack:
        parent = stack.pop()
        if parent in ancestors:
            continue
        ancestors.add(parent)
        parent_cached = cache.get(parent)
        if parent_cached is not None:
            ancestors.update(parent_cached)
        else:
            stack.extend(parents_map[parent])

    frozen = frozenset(ancestors)
    cache[step_key] = frozen
    return frozen


def validate_workflow_definition(
    raw: WorkflowDefinition | dict[str, Any],
) -> ValidatedWorkflow:
    """Validate a DAG workflow definition in O(V + E) and return its topology metadata."""
    try:
        definition = (
            raw if isinstance(raw, WorkflowDefinition) else WorkflowDefinition.model_validate(raw)
        )
    except ValidationError as exc:
        raise WorkflowValidationError(str(exc)) from exc

    steps = definition.steps
    if not (1 <= len(steps) <= MAX_WORKFLOW_STEPS):
        raise WorkflowValidationError(
            f"Workflow must contain between 1 and {MAX_WORKFLOW_STEPS} steps"
        )

    steps_by_key: dict[str, WorkflowStepSpec] = {}
    for step in steps:
        if step.key in steps_by_key:
            raise WorkflowValidationError(f"Duplicate step key: {step.key!r}")
        payload_bytes = len(orjson.dumps(step.payload))
        if payload_bytes > MAX_STEP_PAYLOAD_BYTES:
            raise WorkflowValidationError(
                f"Step {step.key!r} payload exceeds {MAX_STEP_PAYLOAD_BYTES} bytes"
            )
        if step.condition is not None:
            try:
                validate_condition(step.condition)
            except ConditionError as exc:
                raise WorkflowValidationError(
                    f"Invalid condition on step {step.key!r}: {exc}"
                ) from exc
        steps_by_key[step.key] = step

    children: dict[str, list[str]] = {step.key: [] for step in steps}
    parents_map: dict[str, list[str]] = {}
    in_degree: dict[str, int] = {}

    for step in steps:
        seen_deps: set[str] = set()
        for dep in step.depends_on:
            if dep == step.key:
                raise WorkflowValidationError(f"Step {step.key!r} cannot depend on itself")
            if dep not in steps_by_key:
                raise WorkflowValidationError(
                    f"Step {step.key!r} depends on unknown step {dep!r}"
                )
            if dep in seen_deps:
                raise WorkflowValidationError(
                    f"Step {step.key!r} lists duplicate dependency {dep!r}"
                )
            seen_deps.add(dep)
            children[dep].append(step.key)
        parents_map[step.key] = list(step.depends_on)
        in_degree[step.key] = len(step.depends_on)

    root_steps = [step.key for step in steps if in_degree[step.key] == 0]
    queue: deque[str] = deque(root_steps)
    depths: dict[str, int] = {key: 1 for key in root_steps}
    topo_order: list[str] = []

    while queue:
        current = queue.popleft()
        topo_order.append(current)
        current_depth = depths[current]
        for child in children[current]:
            candidate_depth = current_depth + 1
            if candidate_depth > depths.get(child, 0):
                depths[child] = candidate_depth
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)

    if len(topo_order) != len(steps):
        cycle_nodes = [step.key for step in steps if in_degree[step.key] > 0][:10]
        raise WorkflowValidationError(
            f"Workflow contains a cycle involving steps: {cycle_nodes}"
        )

    max_depth = max(depths.values())
    if max_depth > MAX_WORKFLOW_DEPTH:
        raise WorkflowValidationError(
            f"Workflow depth {max_depth} exceeds maximum allowed depth {MAX_WORKFLOW_DEPTH}"
        )

    # Lazily verify condition step references only for steps that actually define a condition.
    ancestor_cache: dict[str, frozenset[str]] = {}
    for step in steps:
        if step.condition is None:
            continue
        refs = extract_condition_step_refs(step.condition)
        if not refs:
            continue
        ancestors = _collect_ancestors(step.key, parents_map, ancestor_cache)
        for ref_key in sorted(refs):
            if ref_key not in steps_by_key:
                raise WorkflowValidationError(
                    f"Condition on step {step.key!r} references unknown step {ref_key!r}"
                )
            if ref_key not in ancestors:
                raise WorkflowValidationError(
                    f"Condition on step {step.key!r} references non-ancestor step {ref_key!r}"
                )

    return ValidatedWorkflow(
        definition=definition,
        topo_order=topo_order,
        root_steps=root_steps,
        children=children,
        depths=depths,
        max_depth=max_depth,
    )
