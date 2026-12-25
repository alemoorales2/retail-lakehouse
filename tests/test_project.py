"""The bundle and the SQL must stay in step with the code."""
from pathlib import Path

import yaml

from retail_lakehouse import pipeline

ROOT = Path(__file__).parents[1]


def test_bundle_tasks_call_real_steps_in_order():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    tasks = bundle["resources"]["jobs"]["lakehouse"]["tasks"]
    dev = bundle["targets"]["dev"]["resources"]["jobs"]["lakehouse"]["tasks"]
    for task in [*tasks, dev[0]]:
        parameters = task["python_wheel_task"]["named_parameters"]
        args = pipeline.arguments([f"--{name}={value}" for name, value in parameters.items()])
        assert args.step == task["task_key"]
    assert [task["task_key"] for task in [dev[0], *tasks]] == list(pipeline.STEPS)
    for before, after in zip(tasks, tasks[1:]):
        assert after["depends_on"] == [{"task_key": before["task_key"]}]
