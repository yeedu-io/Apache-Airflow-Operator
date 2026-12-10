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

"""Branch operator for condition and switch tasks of a pipeline."""

from __future__ import annotations

import re
from typing import Any, List

from airflow.providers.standard.operators.python import BranchPythonOperator


def iteration_indexes(task_id: str, states: dict) -> List[int]:
    """Map indexes of the iterations of task_id in a get_task_states result ('<task_id>_<map_index>' keys)."""
    pattern = re.compile(rf"^{re.escape(task_id)}_(\d+)$")
    return sorted(int(m.group(1)) for key in states if (m := pattern.match(key)))


class YeeduBranchPythonOperator(BranchPythonOperator):
    """
    BranchPythonOperator that also skips the iterations of a for-each it does not follow. Airflow skips only
    the unexpanded task (map_index -1), but a for-each over a fixed list is already expanded when the run starts.
    """

    def skip_all_except(self, ti, branch_task_ids):
        self._branch_ti = ti
        return super().skip_all_except(ti, branch_task_ids)

    def _set_state_to_skipped(self, tasks: Any, map_index: int | None) -> None:
        ti = getattr(self, "_branch_ti", None)
        tasks = list(tasks or [])
        if ti is not None and map_index == -1 and tasks:
            names = [task if isinstance(task, str) else task[0] for task in tasks]
            mapped = [name for name in names if self.dag.has_task(name) and type(self.dag.get_task(name)).__name__ == "MappedOperator"]
            if mapped:
                states = (ti.get_task_states(dag_id=ti.dag_id, task_ids=mapped, run_ids=[ti.run_id]) or {}).get(ti.run_id, {})
                for name in mapped:
                    indexes = iteration_indexes(name, states)
                    if indexes:
                        self.log.info("Skipping the %s iterations of '%s' as well", len(indexes), name)
                    tasks += [(name, index) for index in indexes]
        super()._set_state_to_skipped(tasks, map_index)
