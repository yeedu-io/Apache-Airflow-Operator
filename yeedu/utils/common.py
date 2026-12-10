"""Common utility functions for Yeedu Airflow integration."""

from __future__ import annotations

import json
import logging
import re
from datetime import timedelta
from collections.abc import Sequence
from typing import Any, Dict, List, Optional

from airflow.utils.trigger_rule import TriggerRule

log = logging.getLogger(__name__)


# Trigger rule mapping, used by DAG files generated before apply_run_if (kept so their behaviour does not change)
TR_MAP = {
    "All Succeeded": TriggerRule.ALL_SUCCESS,
    "At Least One Succeeded": TriggerRule.ONE_SUCCESS,
    "None Failed": TriggerRule.NONE_FAILED,
    "All Done": TriggerRule.ALL_DONE,
    "At Least One Failed": TriggerRule.ONE_FAILED,
    "All Failed": TriggerRule.ALL_FAILED,
}

# Mapping used by apply_run_if. As in Databricks, a skipped (excluded) dependency is left out of the run condition:
# None Failed needs one success; All Done and All Failed wait for all and are finished by run_if_met before the task starts
RUN_IF_TRIGGER_RULES = {
    **TR_MAP,
    "None Failed": TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    "All Failed": TriggerRule.ALL_DONE,
}

# Run conditions Airflow cannot decide alone; checked by run_if_met just before the task starts
RUN_IF_CHECKED_BEFORE_START = ("All Done", "All Failed")
RUN_IF_FAILED_STATES = ("failed", "upstream_failed")


def run_if_met(run_if: str | None, states) -> bool:
    """
    Whether a run condition holds for the states of a task's dependencies, as in Databricks: a skipped dependency
    (a branch not taken, or a task excluded before it) is left out, and a task whose dependencies were all skipped
    does not run. A task without dependencies always runs.
    """
    states = [str(getattr(s, "value", s)) if s is not None else None for s in states]
    if not states:
        return True
    ran = [s for s in states if s != "skipped"]
    failed = [s in RUN_IF_FAILED_STATES for s in ran]
    rule = run_if or "All Succeeded"
    if rule == "At Least One Succeeded":
        return "success" in ran
    if rule == "None Failed":
        return "success" in ran and not any(failed)
    if rule == "All Done":
        return bool(ran)
    if rule == "At Least One Failed":
        return any(failed)
    if rule == "All Failed":
        return bool(ran) and all(failed)
    return all(s == "success" for s in states)


def upstream_states(ti, upstream_ids) -> List[Optional[str]]:
    """States of the given upstream tasks in this run; a mapped upstream task gives one state per iteration."""
    upstream_ids = sorted(upstream_ids)
    if not upstream_ids:
        return []
    states = (ti.get_task_states(dag_id=ti.dag_id, task_ids=upstream_ids, run_ids=[ti.run_id]) or {}).get(ti.run_id, {})
    found = []
    for task_id in upstream_ids:
        if task_id in states:
            found.append(states[task_id])
            continue
        pattern = re.compile(rf"^{re.escape(task_id)}_(\d+)$")
        found += [state for key, state in states.items() if pattern.match(key)]
    return found


def run_if_check(run_if: str):
    """Pre-execute hook for a run condition Airflow cannot decide alone: skips the task when run_if_met says no."""
    def check(context):
        from airflow.exceptions import AirflowSkipException

        task, ti = context["task"], context["ti"]
        if not task.upstream_task_ids:
            return
        states = upstream_states(ti, task.upstream_task_ids)
        if not run_if_met(run_if, states):
            raise AirflowSkipException(
                f"Run if '{run_if}' is not met by the dependencies ({', '.join(sorted(str(s) for s in states))}); "
                "skipped dependencies are not counted.")
    return check


def apply_run_if(task, run_if: str | None):
    """Sets the trigger rule of a run condition, plus the check before start for All Done / All Failed."""
    run_if = run_if or "All Succeeded"
    task.trigger_rule = RUN_IF_TRIGGER_RULES.get(run_if, TriggerRule.ALL_SUCCESS)
    if run_if in RUN_IF_CHECKED_BEFORE_START:
        if hasattr(task, "partial_kwargs"):  # for-each iterations get it when they are expanded
            task.partial_kwargs["pre_execute"] = run_if_check(run_if)
        else:
            task._pre_execute_hook = run_if_check(run_if)
    return task


def tr(name: str | None) -> TriggerRule:
    """
    Convert a string trigger rule name to an Airflow TriggerRule enum.

    Args:
        name: The trigger rule name as a string, defaults to "All Succeeded"

    Returns:
        The corresponding TriggerRule enum value
    """
    return TR_MAP.get(name or "All Succeeded", TriggerRule.ALL_SUCCESS)


def retry_delay_from_milliseconds(milliseconds: int | None) -> timedelta:
    """
    Convert milliseconds to a timedelta for retry delays.

    Args:
        milliseconds: The delay in milliseconds, defaults to 0

    Returns:
        A timedelta object representing the delay
    """
    milliseconds = milliseconds or 0
    return timedelta(milliseconds=milliseconds)


# Runtime expression resolver
_RUNTIME_TOKEN_RE = re.compile(r"\{\{\s*([^}]+?)\s*\}\}")
_MAX_EXPR_DEPTH = 5


class TaskValueNotFoundError(ValueError):
    """Raised when a {{ tasks.<name>.values.<key> }} reference has no value."""


class JobParameterNotFoundError(ValueError):
    """Raised when a {{ job.parameters.<key> }} reference is not a defined job parameter."""


class TaskParameterNotFoundError(ValueError):
    """Raised when a {{ task.params.<key> }} reference is not a parameter of the task."""


class ReferenceResolutionError(ValueError):
    """Raised when a reference fails to resolve for any other reason."""


# Reference errors that fail the task instead of leaving the expression unresolved
REFERENCE_ERRORS = (TaskValueNotFoundError, JobParameterNotFoundError, TaskParameterNotFoundError, ReferenceResolutionError)


def _decode_task_value(val: Any) -> Any:
    """Decode a task value set with dbutils.jobs.taskValues.set(); a list of for-each values is decoded per item."""
    if isinstance(val, Sequence) and not isinstance(val, (str, bytes)):
        return [_decode_task_value(item) for item in val]
    for _ in range(2):
        if not isinstance(val, str):
            break
        try:
            val = json.loads(val)
        except ValueError:
            break
    return val


def _to_expr_text(val: Any) -> str:
    """Strings as they are, None as empty, other values as compact JSON."""
    if val is None:
        return ""
    if isinstance(val, str):
        return val
    try:
        return json.dumps(val, separators=(",", ":"))
    except (TypeError, ValueError):
        return str(val)


def _current_task_params(context: Dict[str, Any]) -> Dict[str, Any]:
    """The current task's own params ({{ task.params.<key> }}); empty if unavailable."""
    ti = (context or {}).get("ti")
    task = getattr(ti, "task", None)
    try:
        return dict(getattr(task, "params", None) or {})
    except Exception as e:
        log.warning("[resolve_expr] could not read task params: %s", e)
        return {}


# Fields the resolver knows under job., task., tasks. and workspace.; anything else there is an invalid reference
_TIME_FIELDS = r"(day|hour|is_weekday|iso_date|iso_datetime|iso_weekday|minute|month|second|timestamp_ms|year)"
_NAME = r"[a-zA-Z0-9_\-]+"
_KNOWN_NAMESPACES = ("job.", "task.", "tasks.", "workspace.")
_KNOWN_REFERENCE_RE = re.compile(
    rf"^(job\.(id|name|run_id|start_time\.{_TIME_FIELDS}|trigger\.time\.{_TIME_FIELDS}|trigger\.type|parameters\.{_NAME})"
    rf"|task\.(execution_count|name|notebook_path|params\.{_NAME}|run_id)"
    rf"|tasks\.{_NAME}\.(values\.{_NAME}|result_state|run_id|execution_count)"
    rf"|workspace\.(id|url))$"
)


def resolve_runtime_expr(expr: Any, context: Dict[str, Any] = None, _depth: int = 0) -> Any:
    """
    Resolve runtime expressions in strings.

    Supports expressions like:
    - {{ job.id }}, {{ job.parameters.some_key }}
    - {{ task.execution_count }}, {{ tasks.other.values.my_value }}
    - {{ workspace.url }}, etc.

    Args:
        expr: The expression to resolve (can be any type, only strings are processed)
        context: The Airflow task context dictionary
        _depth: Internal recursion depth for templates nested inside parameter values

    Returns:
        The resolved expression or the original value if not a string
    """
    if expr is None:
        return None
    if not isinstance(expr, str):
        return expr

    if isinstance(expr, str) and not _RUNTIME_TOKEN_RE.search(expr):
        return expr

    log.info("[resolve_expr] INPUT: %r", expr)

    from .metadata import get_job_meta, get_job_parameters, get_current_task_meta, get_workspace_meta

    job_meta = get_job_meta(context)
    job_params = get_job_parameters(context)
    cur_task_meta = get_current_task_meta(context)

    def _resolve_nested(val: Any) -> Any:
        """A parameter value may itself contain {{ ... }} — resolve it (bounded depth)."""
        if isinstance(val, str) and _RUNTIME_TOKEN_RE.search(val) and _depth < _MAX_EXPR_DEPTH:
            return resolve_runtime_expr(val, context, _depth + 1)
        return val

    def _eval_token(token: str) -> Any:
        token = token.strip()

        # A typo such as job.runid would otherwise resolve to None and the task would run with it
        if token.startswith(_KNOWN_NAMESPACES) and not _KNOWN_REFERENCE_RE.match(token):
            raise ReferenceResolutionError(f"Invalid reference: '{token}'.")

        if token.startswith("job.parameters."):
            key = token.split(".", 2)[2]
            if key not in job_params:
                raise JobParameterNotFoundError(f"Could not find job parameter '{key}' referenced in '{{{{ {token} }}}}'")
            val = _resolve_nested(job_params.get(key))
            log.info("[resolve_expr]   token=%r → job_params[%r] = %r (type=%s)", token, key, val, type(val).__name__)
            return val

        if token.startswith("job."):
            val = _eval_job_token(token, job_meta)
            log.info("[resolve_expr]   token=%r → %r (type=%s)", token, val, type(val).__name__)
            return val

        if token.startswith("task.params."):
            key = token.split(".", 2)[2]
            task_params = _current_task_params(context)
            if key not in task_params:
                raise TaskParameterNotFoundError(f"Could not find task parameter '{key}' referenced in '{{{{ {token} }}}}'")
            val = _resolve_nested(task_params.get(key))
            log.info("[resolve_expr]   token=%r → task_params[%r] = %r (type=%s)", token, key, val, type(val).__name__)
            return val

        if token.startswith("task."):
            val = _eval_current_task_token(token, cur_task_meta)
            log.info("[resolve_expr]   token=%r → %r (type=%s)", token, val, type(val).__name__)
            return val

        if token.startswith("tasks."):
            val = _eval_other_task_token(token, context)
            log.info("[resolve_expr]   token=%r → %r (type=%s)", token, val, type(val).__name__)
            return val

        if token.startswith("workspace."):
            ws_meta = get_workspace_meta(context)
            val = _eval_workspace_token(token, ws_meta)
            log.info("[resolve_expr]   token=%r → %r (type=%s)", token, val, type(val).__name__)
            return val

        if token == "loop_input":
            val = _eval_loop_input(context)
            log.info("[resolve_expr]   token=%r → %r (type=%s)", token, val, type(val).__name__)
            return val

        # unknown token – return raw
        log.info("[resolve_expr]   token=%r → UNKNOWN, returning raw", token)
        return "{{ " + token + " }}"

    def replacer(match: re.Match) -> str:
        inner = match.group(1)
        return _to_expr_text(_eval_token(inner))

    try:
        result = _RUNTIME_TOKEN_RE.sub(replacer, expr)
        log.info("[resolve_expr] OUTPUT: %r → %r", expr, result)
        return result
    except REFERENCE_ERRORS:
        raise
    except Exception as e:
        log.error("[resolve_expr] ERROR resolving %r: %s", expr, e)
        raise ReferenceResolutionError(f"Unexpected error while resolving references in {expr!r}: {e}") from e


_SINGLE_TASK_VALUE_RE = re.compile(r"^\s*\{\{\s*(tasks\.[^.{}\s]+\.values\.[^{}\s]+)\s*\}\}\s*$")


def resolve_condition_operand(expr: Any, context: Dict[str, Any] = None) -> Any:
    """Resolve an if/else operand; fails when it is a task value that is a list or dict."""
    match = _SINGLE_TASK_VALUE_RE.match(expr) if isinstance(expr, str) else None
    if match:
        value = _eval_other_task_token(match.group(1), context)
        if isinstance(value, (list, dict)):
            raise ValueError(
                f"The condition operand {expr!r} is a task value that is not primitive "
                f"(numeric, string or boolean). Resolved task value: {_to_expr_text(value)}"
            )
    return resolve_runtime_expr(expr, context)


def _eval_job_token(token: str, job_meta: Dict[str, Any]) -> Any:
    """Evaluate job-related tokens."""
    if token == "job.id":
        return job_meta["id"]
    if token == "job.name":
        return job_meta["name"]
    if token == "job.run_id":
        return job_meta["run_id"]

    if token.startswith("job.start_time."):
        field = token.split(".", 2)[2]
        return job_meta["start_time"].get(field)

    if token.startswith("job.trigger.time."):
        field = token.split(".", 3)[3]
        return job_meta["trigger"]["time"].get(field)

    if token == "job.trigger.type":
        return job_meta["trigger"]["type"]

    return None


def _eval_current_task_token(token: str, task_meta: Dict[str, Any]) -> Any:
    """Evaluate current task-related tokens."""
    if token == "task.execution_count":
        return task_meta["execution_count"]
    if token == "task.name":
        return task_meta["name"]
    if token == "task.run_id":
        return task_meta["run_id"]
    return None


def _iteration_indexes(task_id: str, context: Dict[str, Any]) -> Optional[List[int]]:
    """Map indexes of a for-each inner (mapped) task in this run, [] when it has none; None when the task is not mapped."""
    dag, ti = context.get("dag"), context.get("ti")
    try:
        if dag is None or ti is None or not dag.has_task(task_id) or type(dag.get_task(task_id)).__name__ != "MappedOperator":
            return None
        states = (ti.get_task_states(dag_id=ti.dag_id, task_ids=[task_id], run_ids=[ti.run_id]) or {}).get(ti.run_id, {})
    except Exception as e:
        log.warning("Could not read the iterations of task '%s': %s", task_id, e)
        return None
    pattern = re.compile(rf"^{re.escape(task_id)}_(\d+)$")
    return sorted(int(m.group(1)) for key in states if (m := pattern.match(key)))


def _eval_other_task_token(token: str, context: Dict[str, Any]) -> Any:
    """
    Evaluate tokens for other tasks.

    Supported patterns:
      tasks.<name>.values.<key>    → XCom pull (set by dbutils.taskValues.set), decoded; raises when missing
      tasks.<name>.result_state    → state of that task in this dag run
      tasks.<name>.run_id          → task instance id (UUID) — Yeedu job/notebook tasks only
      tasks.<name>.execution_count → try number — Yeedu job/notebook tasks only
    """
    from .metadata import get_other_task_info

    parts = token.split(".")

    # tasks.<name>.values.<key> — 4 parts
    if len(parts) == 4:
        _, task_id, field, key = parts
        if field == "values":
            ti = context.get("ti")
            if ti:
                raw = ti.xcom_pull(task_ids=task_id, key=key)
                indexes = _iteration_indexes(task_id, context)
                # Airflow returns only the iterations that set the value; when some did not, read them by index so each
                # iteration keeps its place and a missing one is null (as in Databricks)
                found = len(raw) if isinstance(raw, list) else 0
                if indexes and found < len(indexes):
                    raw = ti.xcom_pull(task_ids=task_id, key=key, map_indexes=indexes)
                value = _decode_task_value(raw)
                if value is None or (isinstance(value, list) and all(item is None for item in value)):
                    # A for-each over an empty list has no iterations, so its values are an empty list (as in Databricks)
                    if indexes == []:
                        return []
                    raise TaskValueNotFoundError(f"Task value referenced by 'tasks.{task_id}.values.{key}' was not found")
                return value
        return None

    # tasks.<name>.<field> — 3 parts (result_state, run_id, execution_count)
    if len(parts) == 3:
        _, task_id, field = parts
        if field in ("result_state", "run_id", "execution_count"):
            # e.g. a for-each in a DAG saved before for-each tasks had their own task instance
            dag = context.get("dag") if context else None
            if dag is not None and hasattr(dag, "has_task") and not dag.has_task(task_id):
                raise ReferenceResolutionError(
                    f"Task '{task_id}' referenced by 'tasks.{task_id}.{field}' is not part of this pipeline run. "
                    f"Save the pipeline again to update it, then rerun."
                )
            info = get_other_task_info(task_id, context)
            return info["state" if field == "result_state" else field]
        return None

    return None


def _eval_workspace_token(token: str, ws_meta: Dict[str, Any]) -> Any:
    """Evaluate workspace-related tokens."""
    if token == "workspace.id":
        return ws_meta["id"]
    if token == "workspace.url":
        return ws_meta["url"]
    return None

def evaluate_condition(left: str, operator: str, right: str) -> bool:
    """
    Evaluate a comparison between two string values using the given operator.

    Numeric operators (GT, LT, GE, LE) attempt to coerce both sides to float;
    if coercion fails they return False.  Equality operators do string comparison.

    Supported operators (case-insensitive aliases):
        EQUAL_TO / EQ, NOT_EQUAL / NE, GREATER_THAN / GT,
        LESS_THAN / LT, GREATER_THAN_OR_EQUAL / GE, LESS_THAN_OR_EQUAL / LE
    """
    op = operator.upper()
    _EQ = {"EQUAL_TO", "EQ"}
    _NE = {"NOT_EQUAL", "NE"}
    _GT = {"GREATER_THAN", "GT"}
    _LT = {"LESS_THAN", "LT"}
    _GE = {"GREATER_THAN_OR_EQUAL", "GE"}
    _LE = {"LESS_THAN_OR_EQUAL", "LE"}

    if op in _EQ:
        return str(left) == str(right)
    if op in _NE:
        return str(left) != str(right)

    try:
        l_num, r_num = float(left), float(right)
    except (TypeError, ValueError):
        return False

    if op in _GT:
        return l_num > r_num
    if op in _LT:
        return l_num < r_num
    if op in _GE:
        return l_num >= r_num
    if op in _LE:
        return l_num <= r_num

    return False


def resolve_all_task_params(
    params: Dict[str, Any],
    context: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Resolve all runtime expressions in a parameters dictionary.

    Walks the dict recursively — resolves strings, recurses into nested
    dicts and lists, passes through everything else unchanged.

    Args:
        params: Dictionary of parameters that may contain {{ expressions }}
        context: The Airflow task context dictionary

    Returns:
        New dictionary with all expressions resolved
    """
    if params is None:
        log.info("[resolve_all_task_params] params is None, returning {}")
        return {}

    log.info("[resolve_all_task_params] INPUT params: %s", params)

    def _resolve_value(value: Any) -> Any:
        if isinstance(value, str):
            return resolve_runtime_expr(value, context)
        if isinstance(value, dict):
            return {k: _resolve_value(v) for k, v in value.items()}
        if isinstance(value, list):
            return [_resolve_value(item) for item in value]
        return value

    resolved = {key: _resolve_value(val) for key, val in params.items()}
    log.info("[resolve_all_task_params] OUTPUT params: %s", resolved)
    return resolved


def _has_expression(value: Any) -> bool:
    """True when a value, or any string inside it, holds a {{ ... }} expression."""
    if isinstance(value, str):
        return bool(_RUNTIME_TOKEN_RE.search(value))
    if isinstance(value, dict):
        return any(_has_expression(v) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_has_expression(v) for v in value)
    return False


def resolve_params_by_value(params: Dict[str, Any], context: Dict[str, Any]):
    """
    Resolve each parameter on its own, for the task run page.
    Returns ({key: {value, expression, status[, error]}}, [errors]); status is STATIC, RESOLVED or UNRESOLVED,
    and a parameter that fails to resolve does not stop the others.
    """
    entries, errors = {}, []
    for key, value in (params or {}).items():
        if not _has_expression(value):
            entries[key] = {"value": value, "expression": None, "status": "STATIC"}
            continue
        try:
            entries[key] = {"value": resolve_all_task_params({key: value}, context)[key], "expression": value, "status": "RESOLVED"}
        except Exception as e:
            entries[key] = {"value": None, "expression": value, "status": "UNRESOLVED", "error": str(e)}
            errors.append(e)
    return entries, errors


def _eval_loop_input(context: Dict[str, Any]) -> Any:
    """
    Evaluate the loop_input token for for_each mapped tasks.
    Pulls the value from XCom using the composite key pattern:
    '{run_id}__{task_id}__{map_index}'.
    """
    ti = context.get("ti")
    if not ti:
        return None
    run_id = ti.run_id
    task_id = ti.task_id
    map_index = getattr(ti, "map_index", -1)
    composite_key = f"{run_id}__{task_id}__{map_index}"
    return ti.xcom_pull(task_ids=task_id, key=composite_key)


def resolve_foreach_input(
    expr: str,
    tasks_dict: Dict[str, Any],
    dag_params: Dict[str, Any] | None = None,
    task_params: Dict[str, Any] | None = None,
) -> Any:
    """
    Resolve a for_each input expression for use with .expand(loop_input=...).

    Called at DAG parse time (not inside a task's execute()).
    Returns either a static list or an XComArg for dynamic expansion.

    Cases:
      1. Static list string like "[1,2,3]"
         → returns [1, 2, 3]

      2. Expression "{{ tasks.<name>.values.<key> }}"
         → returns XComArg(tasks_dict[name], key=key)
         → Airflow resolves the XCom value at runtime

      3. Expression "{{ job.parameters.<param> }}"
         → looks up param default from dag_params, parses as JSON list
         → returns the parsed list

      4. Expression "{{ task.parameters.<param> }}"
         → looks up param from task_params, parses as JSON list
         → returns the parsed list

    Args:
        expr: The for_each input expression string
        tasks_dict: The DAG's tasks dictionary (task_id → operator instance)
        dag_params: DAG-level parameters dict (for job.parameters.* resolution)
        task_params: Task-level parameters dict (for task.parameters.* resolution)

    Returns:
        A list (static) or XComArg (dynamic) suitable for .expand(loop_input=...)
    """
    import json

    # expr may already be a list/None when the param default is real JSON;
    # only a string needs stripping and token/JSON handling below.
    if expr is None:
        log.info("[resolve_foreach_input] INPUT is None -> []")
        return []
    if isinstance(expr, (list, tuple)):
        log.info("[resolve_foreach_input] INPUT already a sequence: %r", expr)
        return list(expr)
    if not isinstance(expr, str):
        log.info("[resolve_foreach_input] INPUT non-string scalar: %r -> [%r]", expr, expr)
        return [expr]

    expr = expr.strip()
    log.info("[resolve_foreach_input] INPUT: expr=%r", expr)

    # Case 1: No expression markers → static list
    if "{{" not in expr:
        try:
            parsed = json.loads(expr)
            if isinstance(parsed, list):
                log.info("[resolve_foreach_input] Case 1 (static list): %r → %r", expr, parsed)
                return parsed
        except (json.JSONDecodeError, TypeError):
            pass
        # Single static value → wrap in list
        log.info("[resolve_foreach_input] Case 1 (single static): %r → [%r]", expr, expr)
        return [expr]

    # Extract the token from {{ ... }}
    match = _RUNTIME_TOKEN_RE.match(expr)
    if not match:
        log.info("[resolve_foreach_input] No token match, wrapping: %r → [%r]", expr, expr)
        return [expr]

    token = match.group(1).strip()
    log.info("[resolve_foreach_input] Extracted token: %r", token)

    # Case 2: tasks.<name>.values.<key> → XComArg
    if token.startswith("tasks."):
        parts = token.split(".")
        if len(parts) == 4 and parts[2] == "values":
            from airflow.models.xcom_arg import XComArg

            task_id = parts[1]
            key = parts[3]
            if task_id not in tasks_dict:
                raise ValueError(
                    f"for_each input references task '{task_id}' "
                    f"but it was not found in tasks dict"
                )
            result = XComArg(tasks_dict[task_id], key=key)
            log.debug("[resolve_foreach_input] Case 2 (XComArg): task_id=%r, key=%r → %r", task_id, key, result)
            return result

    # Case 3: job.parameters.<param> → resolve from dag_params at parse time
    if token.startswith("job.parameters.") and dag_params:
        param_key = token.split(".", 2)[2]
        value = dag_params.get(param_key)
        log.info("[resolve_foreach_input] Case 3 (job.parameters): param_key=%r, raw_value=%r", param_key, value)
        if value is not None:
            result = _parse_foreach_value(value)
            log.info("[resolve_foreach_input] Case 3 (job.parameters): parsed → %r", result)
            return result

    # Case 4: task.parameters.<param> → resolve from task_params at parse time
    if token.startswith("task.parameters.") and task_params:
        param_key = token.split(".", 2)[2]
        value = task_params.get(param_key)
        log.info("[resolve_foreach_input] Case 4 (task.parameters): param_key=%r, raw_value=%r", param_key, value)
        if value is not None:
            result = _parse_foreach_value(value)
            log.info("[resolve_foreach_input] Case 4 (task.parameters): parsed → %r", result)
            return result

    # Fallback: return as single-element list
    log.info("[resolve_foreach_input] Fallback: %r → [%r]", expr, expr)
    return [expr]


def _parse_foreach_value(value: Any) -> list:
    """Parse a parameter value into a list for for_each expansion."""
    import json

    # A sequence is already the result; re-parsing it would nest it in a list.
    if isinstance(value, (list, tuple)):
        return list(value)

    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                return parsed
        except (json.JSONDecodeError, TypeError):
            pass

    # Non-list value → wrap in list
    return [value]


def build_job_url(
    job_id: int,
    job_kind: str,
    workspace_id: int,
    tenant_id: str,
    hostname: str,
    port: int,
    ssl_enabled: str
) -> str:
    """
    Build the full Yeedu job URL.

    Args:
        job_id: The job/notebook ID.
        job_kind: 'job' or 'notebook'.
        workspace_id: Workspace identifier.
        tenant_id: Tenant UUID.
        hostname: The Yeedu server hostname.
        port: The port number.
        ssl_enabled: Whether to use HTTPS or HTTP

    Returns:
        Full URL: https://{hostname}:{port}/tenant/{tenant_id}/workspace/{workspace_id}/{kind}/{job_id}
    """
    kind = (job_kind or "job").strip().lower()
    protocol = "https" if str(ssl_enabled).lower() == "true" else "http"

    return f"{protocol}://{hostname}:{port}/tenant/{tenant_id}/workspace/{workspace_id}/{kind}/{job_id}"


def pipeline_id_to_dag_id(pipeline_id: int | str) -> str:
    """
    Map a Yeedu PIPELINE.ID to an Airflow dag_id.

    Args:
        pipeline_id: The pipeline ID

    Returns:
        The formatted DAG ID
    """
    return f"yeedu_pipeline_{pipeline_id}"
