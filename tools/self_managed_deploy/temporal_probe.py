"""Run a private task queue inside an app lab web container."""

import os
import sys
import time
import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.api.enums.v1 import DescribeTaskQueueMode, TaskQueueType
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
from temporalio.client import Client
from temporalio.worker import Worker


@activity.defn
async def confirm(run: str) -> str:
    return run


@workflow.defn(sandboxed=False)
class LabTransfer:
    def __init__(self) -> None:
        self.initial = ""
        self.finish = ""

    @workflow.query
    def initialized(self) -> str:
        return self.initial

    @workflow.signal
    def resume(self, value: str) -> None:
        self.finish = value

    @workflow.run
    async def run(self, value: str) -> str:
        self.initial = await workflow.execute_activity(confirm, value, start_to_close_timeout=timedelta(seconds=15))
        await workflow.wait_condition(lambda: bool(self.finish))
        return await workflow.execute_activity(
            confirm, self.initial + ":" + self.finish, start_to_close_timeout=timedelta(seconds=15)
        )


async def exercise(phase: str, marker: str) -> None:
    if phase not in {"start", "check", "workers", "resume", "rejoined"}:
        raise ValueError("Unknown lab phase.")
    host = "node-1" if phase in {"start", "check"} else os.environ["TEMPORAL_HOST"]
    client = await Client.connect(f"{host}:7233", namespace="default")
    check = await client.service_client.check_health()
    if not check:
        raise RuntimeError("Temporal is unhealthy.")
    queue = "lab-transfer-" + marker
    if phase == "check":
        if await client.get_workflow_handle(queue).result() != marker + ":resumed":
            raise RuntimeError("The restored frontend returned different workflow history.")
        sys.stdout.write("The restored Temporal frontend returned the same completed result.")
        return
    if phase in {"workers", "rejoined"}:
        since = int(time.time()) - (90 if phase == "workers" else 0)
        while True:
            kinds = (TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY)
            reply = await client.workflow_service.describe_task_queue(
                DescribeTaskQueueRequest(
                    namespace="default",
                    task_queue=TaskQueue(name="general-purpose-task-queue"),
                    api_mode=DescribeTaskQueueMode.DESCRIBE_TASK_QUEUE_MODE_ENHANCED,
                    report_pollers=True,
                    task_queue_types=kinds,
                )
            )
            identities = {kind: set() for kind in kinds}
            for version in reply.versions_info.values():
                for kind, info in version.types_info.items():
                    if kind in identities:
                        identities[kind].update(p.identity for p in info.pollers if p.last_access_time.seconds >= since)
            if len(set.intersection(*identities.values())) >= 2:
                sys.stdout.write("Two Django workers are polling for both workflows and activities.")
                return
            await asyncio.sleep(2)
    async with Worker(client, task_queue=queue, workflows=[LabTransfer], activities=[confirm]):
        if phase == "start":
            handle = await client.start_workflow(
                LabTransfer.run, marker, id=queue, task_queue=queue, execution_timeout=timedelta(minutes=6)
            )
            while await handle.query(LabTransfer.initialized) != marker:
                await asyncio.sleep(0.5)
            sys.stdout.write("The first worker ran the initial activity and persisted a waiting workflow.")
        elif phase == "resume":
            handle = client.get_workflow_handle(queue)
            if await handle.query(LabTransfer.initialized) != marker:
                raise RuntimeError("The second worker did not see the original workflow state.")
            await handle.signal(LabTransfer.resume, "resumed")
            if await handle.result() != marker + ":resumed":
                raise RuntimeError("The second worker did not finish the same workflow.")
            sys.stdout.write("The second worker replayed the history and completed the final activity.")


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(exercise(*sys.argv[1:]), timeout=95))
