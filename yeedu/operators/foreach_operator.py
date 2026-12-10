#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""The for-each task of a pipeline: one task instance that reports the result of all its iterations."""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, Optional

from airflow.models import BaseOperator
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.utils.trigger_rule import TriggerRule

from yeedu.utils.common import run_if_met
from yeedu.utils.metadata import TASK_RUN_ID_XCOM_KEY, TASK_EXECUTION_COUNT_XCOM_KEY, TASK_RESULT_STATE_XCOM_KEY

FAILED_STATES = ("failed", "upstream_failed")
# Branch tasks record the tasks they followed under this XCom key (Airflow SkipMixin)
BRANCH_XCOM_KEY = "skipmixin_key"


def _state_name(state: Any) -> Optional[str]:
    return str(getattr(state, "value", state)) if state is not None else None


def run_condition_met(trigger_rule: Any, states: Iterable[Optional[str]]) -> bool:
    """Whether the run condition of the for-each holds for its upstream task states (the six Yeedu run conditions)."""
    rule = str(getattr(trigger_rule, "value", trigger_rule))
    states = list(states)
    if not states or rule == "all_done":
        return True
    failed = [s in FAILED_STATES for s in states]
    if rule == "one_success":
        return "success" in states
    if rule == "none_failed":
        return not any(failed)
    if rule == "one_failed":
        return any(failed)
    if rule == "all_failed":
        return all(failed)
    return all(s == "success" for s in states)


def for_each_outcome(inner_task_id: str, states: Dict[str, Any], condition_met: bool) -> Dict[str, Any]:
    """
    The for-each result from the states of its inner task, as Databricks reports it.
    states holds '<inner>_<map_index>' per iteration, or '<inner>' alone when the task never expanded.
    """
    pattern = re.compile(rf"^{re.escape(inner_task_id)}_(\d+)$")
    iterations = {int(m.group(1)): _state_name(s) for key, s in states.items() if (m := pattern.match(key))}
    # A fixed list is expanded when the run starts, so iterations exist even when the for-each never ran
    if iterations and all(s in ("skipped", "upstream_failed") for s in iterations.values()):
        outcome = "upstream_failed" if "upstream_failed" in iterations.values() else "skipped"
        return {"outcome": outcome, "total": 0, "failed": [], "succeeded": 0}
    if iterations:
        failed = sorted(i for i, s in iterations.items() if s in FAILED_STATES)
        return {"outcome": "failed" if failed else "success", "total": len(iterations), "failed": failed,
                "succeeded": sum(1 for s in iterations.values() if s == "success")}

    unexpanded = _state_name(states.get(inner_task_id))
    if unexpanded in FAILED_STATES:
        return {"outcome": "upstream_failed", "total": 0, "failed": [], "succeeded": 0}
    # Airflow skips a mapped task with nothing to expand; when its run condition held, the list was empty
    if unexpanded == "skipped" and condition_met:
        return {"outcome": "success", "total": 0, "failed": [], "succeeded": 0}
    return {"outcome": "skipped", "total": 0, "failed": [], "succeeded": 0}


class YeeduForEachOperator(BaseOperator):
    """
    Runs after the mapped inner task of a for_each_task and stands for the for-each in the run:
    failed when any iteration failed, success when all succeeded or the list was empty, skipped when the
    for-each did not run. Publishes its own run id and execution count for {{ tasks.<for_each>.* }}.
    """

    ui_color = "#e8f0fe"

    def __init__(self, inner_task_id: str, for_each_trigger_rule: Any = TriggerRule.ALL_SUCCESS,
                 run_if: Optional[str] = None, **kwargs):
        kwargs.setdefault("trigger_rule", TriggerRule.ALL_DONE)
        kwargs.setdefault("retries", 0)
        super().__init__(**kwargs)
        self.inner_task_id = inner_task_id
        self.for_each_trigger_rule = for_each_trigger_rule
        # The run-if name (DAGs generated with apply_run_if); older DAGs pass only the trigger rule
        self.run_if = run_if

    def _states(self, ti, task_ids) -> Dict[str, Any]:
        states = ti.get_task_states(dag_id=ti.dag_id, task_ids=list(task_ids), run_ids=[ti.run_id])
        return (states or {}).get(ti.run_id, {})

    def _branch_skipped_inner(self, ti, upstream_ids) -> bool:
        """True when an upstream condition/switch task took a branch that does not include the for-each."""
        for upstream_id in upstream_ids:
            branch = ti.xcom_pull(task_ids=upstream_id, key=BRANCH_XCOM_KEY)
            if isinstance(branch, dict) and "followed" in branch and self.inner_task_id not in (branch["followed"] or []):
                return True
        return False

    def _condition_met(self, ti, upstream_ids) -> bool:
        if self._branch_skipped_inner(ti, upstream_ids):
            return False
        upstream_states = self._states(ti, upstream_ids)
        states = [_state_name(upstream_states.get(i)) for i in upstream_ids]
        if self.run_if is not None:
            return run_if_met(self.run_if, states)
        return run_condition_met(self.for_each_trigger_rule, states)

    def execute(self, context):
        ti = context["ti"]
        # read back by {{ tasks.<for_each>.run_id }} / {{ tasks.<for_each>.execution_count }} in other tasks
        ti.xcom_push(key=TASK_RUN_ID_XCOM_KEY, value=str(ti.id))
        ti.xcom_push(key=TASK_EXECUTION_COUNT_XCOM_KEY, value=ti.try_number)

        states = self._states(ti, [self.inner_task_id])
        upstream_ids = sorted(self.dag.get_task(self.inner_task_id).upstream_task_ids)
        # The run condition only matters when the inner task never expanded
        condition_met = self._condition_met(ti, upstream_ids) if self.inner_task_id in states else True
        result = for_each_outcome(self.inner_task_id, states, condition_met)
        self.log.info("For each '%s': %s iterations, %s succeeded, %s failed", self.task_id,
                      result["total"], result["succeeded"], len(result["failed"]))

        if result["outcome"] in ("failed", "upstream_failed"):
            # read back by {{ tasks.<for_each>.result_state }}, which shows upstream_failed like Databricks
            ti.xcom_push(key=TASK_RESULT_STATE_XCOM_KEY, value=result["outcome"])
        if result["outcome"] == "failed":
            indexes = ", ".join(str(i) for i in result["failed"])
            raise AirflowException(f"{len(result['failed'])} of {result['total']} iterations failed (map_index {indexes}).")
        if result["outcome"] == "upstream_failed":
            raise AirflowException("For each did not run because an upstream task failed.")
        if result["outcome"] == "skipped":
            raise AirflowSkipException("For each did not run, so it is skipped.")
        if result["total"] == 0:
            self.log.info("For each '%s': the inputs list is empty, nothing to run.", self.task_id)
