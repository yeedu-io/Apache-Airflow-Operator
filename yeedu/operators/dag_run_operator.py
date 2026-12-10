from __future__ import annotations

import json
import time
from typing import Any, Mapping

# from airflow.models import BaseOperator
from airflow.exceptions import AirflowException, DagRunTriggerException
from airflow.utils.context import Context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


# class YeeduDagRunOperator(BaseOperator):
#     """
#     Wrapper around TriggerDagRunOperator that only adds:
#       - loop_input templating
#       - your exact XCom push behavior for loop_input
#     """

#     template_fields = ("loop_input",)

#     def __init__(
#         self,
#         *,
#         trigger_dag_id: str,
#         conf: Mapping[str, Any] | None = None,
#         loop_input: Any = None,
#         wait_for_completion: bool = True,
#         poke_interval: int = 60,
#         reset_dag_run: bool = False,
#         **kwargs,
#     ):
#         super().__init__(**kwargs)
#         self.trigger_dag_id = trigger_dag_id
#         self.conf = dict(conf) if conf else {}
#         self.loop_input = loop_input

#         self.wait_for_completion = wait_for_completion
#         self.poke_interval = poke_interval
#         self.reset_dag_run = reset_dag_run

#     def execute(self, context: Context):
#         # ---- 1) COPY your loop_input XCom push logic (unchanged) ----
#         ti = context["ti"]
#         run_id = ti.run_id
#         map_index = ti.map_index
#         task_id = ti.task_id

#         composite_key = f"{run_id}__{task_id}__{map_index}"

#         value = self.loop_input
#         if not isinstance(value, (str, int, float, dict, list)):
#             value = str(value)

#         ti.xcom_push(key=composite_key, value=value)

#         # ---- 2) Internally call TriggerDagRunOperator ----
#         trigger = TriggerDagRunOperator(
#             # same as wrapper task_id (safe in this inline-execute pattern)
#             task_id=self.task_id,
#             trigger_dag_id=self.trigger_dag_id,
#             conf=self.conf,
#             wait_for_completion=self.wait_for_completion,
#             poke_interval=self.poke_interval,
#             reset_dag_run=self.reset_dag_run,
#         )

#         # IMPORTANT: since we're calling execute() directly, we must render templates ourselves
#         # (TriggerDagRunOperator has templated fields like trigger_dag_id, conf, etc.)
#         # trigger.render_template_fields(context)

#         return trigger.execute(context)

# Prefix of the one structured log line the Yeedu task logs API returns as pipeline_run_result
PIPELINE_RUN_RESULT_PREFIX = "Pipeline run result: "

# After a child pipeline's run ends, the scheduler can list that pipeline as removed until it reads its file again
# (about 5 minutes on a busy scheduler), so a trigger answered "not found" is tried again for up to 10 minutes
TRIGGER_RETRY_SECONDS = 30
TRIGGER_RETRY_LIMIT_SECONDS = 600


def _is_dag_not_found(error):
    # The scheduler answers 404 "DAG with dag_id: '...' not found" when the pipeline is missing or listed as removed
    text = str(getattr(error, "error", None) or error)
    return "not_found" in text or "not found" in text


class YeeduDagRunOperator(TriggerDagRunOperator):
    template_fields = tuple(
        f for f in TriggerDagRunOperator.template_fields if f != "conf"
    )
    def __init__(self, *, loop_input=None, deferrable=True, pipeline_name=None, **kwargs):
        # deferrable=True (default) frees the worker slot while the child pipeline runs, but
        # deferred task instances are not counted by max_active_tis_per_dag(run). A for_each
        # passes deferrable=False so the task stays RUNNING and its concurrency limit applies.
        super().__init__(
            wait_for_completion=True,
            deferrable=deferrable,
            poke_interval=60,
            **kwargs,
        )
        self.loop_input = loop_input
        # Name of the child pipeline, only used in log messages
        self.pipeline_name = pipeline_name

    def execute(self, context):
        # your XCom push logic (unchanged)
        ti = context["ti"]
        composite_key = f"{ti.run_id}__{ti.task_id}__{ti.map_index}"

        value = self.loop_input
        if not isinstance(value, (str, int, float, dict, list)):
            value = str(value)

        ti.xcom_push(key=composite_key, value=value)

        try:
            return super().execute(context)
        except DagRunTriggerException as trigger:
            # Airflow 3 would trigger the child run after this exception and fail at once on "not found";
            # it is triggered here instead, so that case is tried again
            self._log_pipeline_run_result(trigger.dag_run_id, "starting", f"Starting {self._child_label()}")
            self._trigger_child_run(trigger)
            ti.xcom_push(key="trigger_run_id", value=trigger.dag_run_id)
            if trigger.deferrable:
                from airflow.providers.standard.triggers.external_task import DagStateTrigger
                self.defer(
                    trigger=DagStateTrigger(
                        dag_id=trigger.trigger_dag_id,
                        states=list(trigger.allowed_states) + list(trigger.failed_states),
                        execution_dates=[trigger.logical_date] if trigger.logical_date else None,
                        run_ids=[trigger.dag_run_id],
                        poll_interval=trigger.poke_interval,
                    ),
                    method_name="execute_complete",
                )
            return self._wait_for_child_run(context, trigger)

    def _trigger_child_run(self, trigger):
        from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
        from airflow.sdk.execution_time.comms import ErrorResponse, TriggerDagRun
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        waited = 0
        while True:
            try:
                response = SUPERVISOR_COMMS.send(
                    TriggerDagRun(
                        dag_id=trigger.trigger_dag_id,
                        run_id=trigger.dag_run_id,
                        logical_date=trigger.logical_date,
                        conf=trigger.conf,
                        reset_dag_run=trigger.reset_dag_run,
                    )
                )
            except AirflowRuntimeError as e:
                if not _is_dag_not_found(e) or waited >= TRIGGER_RETRY_LIMIT_SECONDS:
                    raise
                self.log.info(
                    "%s is not available in the scheduler right now (it is reading the pipeline again); trying again in %s seconds",
                    self._child_label(True), TRIGGER_RETRY_SECONDS)
                time.sleep(TRIGGER_RETRY_SECONDS)
                waited += TRIGGER_RETRY_SECONDS
                continue
            if isinstance(response, ErrorResponse) and response.error == ErrorType.DAGRUN_ALREADY_EXISTS:
                # A retry finds the run an earlier try already created; otherwise the run id is taken
                if waited:
                    return
                raise AirflowException(f"{self._child_label(True)} already has a run {trigger.dag_run_id}.")
            self.log.info("%s run %s triggered.", self._child_label(True), trigger.dag_run_id)
            return

    def _wait_for_child_run(self, context, trigger):
        # Not deferrable (for-each): poll the child run here, then report it like a deferred run
        from airflow.sdk.execution_time.comms import GetDagRunState
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        done = [str(getattr(s, "value", s)) for s in list(trigger.allowed_states) + list(trigger.failed_states)]
        while True:
            time.sleep(trigger.poke_interval)
            state = SUPERVISOR_COMMS.send(GetDagRunState(dag_id=trigger.trigger_dag_id, run_id=trigger.dag_run_id)).state
            if str(getattr(state, "value", state)) in done:
                return self.execute_complete(context, (None, {"run_ids": [trigger.dag_run_id], trigger.dag_run_id: state}))

    def execute_complete(self, context, event):
        # Deferred runs resume here with the child run's final state; replaces Airflow's "failed with failed states" message
        data = event[1] if isinstance(event, (list, tuple)) and len(event) > 1 and isinstance(event[1], dict) else {}
        failed = []
        for run_id in data.get("run_ids") or []:
            state = str(getattr(data.get(run_id), "value", data.get(run_id)))
            if state in [str(getattr(s, "value", s)) for s in self.failed_states]:
                message = f"{self._child_label(True)} run {run_id} failed."
                self._log_pipeline_run_result(run_id, state, message)
                failed.append(message)
            else:
                self._log_pipeline_run_result(run_id, state, f"{self._child_label(True)}, run {run_id} finished: {state}")
        if failed:
            raise AirflowException(" ".join(failed))

    def _child_pipeline_id(self):
        # trigger_dag_id is "<workspace_id>_<pipeline_id>"
        tail = str(self.trigger_dag_id).rsplit("_", 1)[-1]
        return int(tail) if tail.isdigit() else None

    def _child_label(self, first=False):
        # "pipeline 'child' (1107)", or "pipeline 1107" when the name was not passed
        word = "Pipeline" if first else "pipeline"
        return f"{word} '{self.pipeline_name}' ({self._child_pipeline_id()})" if self.pipeline_name else f"{word} {self._child_pipeline_id()}"

    def _log_pipeline_run_result(self, run_id, state, message):
        result = {"pipeline_id": self._child_pipeline_id(), "pipeline_name": self.pipeline_name, "dag_run_id": run_id, "state": state, "message": message}
        self.log.info("%s%s", PIPELINE_RUN_RESULT_PREFIX, json.dumps(result, default=str))
