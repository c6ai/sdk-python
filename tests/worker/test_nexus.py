import asyncio
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Optional, Union

import nexusrpc
import nexusrpc.handler
import pytest

import temporalio.api
import temporalio.api.common
import temporalio.api.common.v1
import temporalio.api.enums.v1
import temporalio.api.nexus
import temporalio.api.nexus.v1
import temporalio.api.operatorservice
import temporalio.api.operatorservice.v1
import temporalio.nexus
import temporalio.nexus.handler
from temporalio import workflow
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowHandle
from temporalio.worker import UnsandboxedWorkflowRunner, Worker


# -----------------------------------------------------------------------------
# Service interface
#
@dataclass
class SyncResponse:
    use_shorthand_defined_operation: bool


@dataclass
class AsyncResponse:
    operation_workflow_id: str
    block_forever_waiting_for_cancellation: bool
    use_shorthand_defined_operation: bool


# The order of the two types in this union is critical since the data converter matches
# eagerly, ignoring unknown fields, and so would identify an AsyncResponse as a
# SyncResponse if SyncResponse came first.
ResponseType = Union[AsyncResponse, SyncResponse]


@dataclass
class MyInput:
    response_type: ResponseType
    start_options: nexusrpc.handler.StartOperationOptions


@dataclass
class MyOutput:
    value: str
    start_options_received_by_handler: Optional[nexusrpc.handler.StartOperationOptions]


@nexusrpc.service
class MyService:
    my_sync_or_async_operation: nexusrpc.Operation[MyInput, MyOutput]
    my_sync_operation: nexusrpc.Operation[MyInput, MyOutput]
    my_async_operation: nexusrpc.Operation[MyInput, MyOutput]


# -----------------------------------------------------------------------------
# Service implementation
#


@workflow.defn
class MyHandlerWorkflow:
    @workflow.run
    async def run(
        self,
        input: MyInput,
        start_options_received_by_handler: nexusrpc.handler.StartOperationOptions,
    ) -> MyOutput:
        assert isinstance(input.response_type, AsyncResponse)
        if input.response_type.block_forever_waiting_for_cancellation:
            await asyncio.Future()
        return MyOutput(
            value="workflow result",
            start_options_received_by_handler=start_options_received_by_handler,
        )


class MySyncOrAsyncOperation:
    async def start(
        self, input: MyInput, options: nexusrpc.handler.StartOperationOptions
    ) -> Union[
        MyOutput,
        temporalio.nexus.handler.StartWorkflowOperationResult[MyOutput],
    ]:
        if isinstance(input.response_type, SyncResponse):
            return MyOutput(
                value="sync response",
                start_options_received_by_handler=options,
            )
        elif isinstance(input.response_type, AsyncResponse):
            return await temporalio.nexus.handler.start_workflow(
                MyHandlerWorkflow.run,
                args=[input, options],
                id=input.response_type.operation_workflow_id,
                options=options,
            )
        else:
            raise TypeError

    async def cancel(
        self, token: str, options: nexusrpc.handler.CancelOperationOptions
    ) -> None:
        return await temporalio.nexus.handler.cancel_workflow(token, options)

    async def fetch_info(self, *args, **kwargs):
        raise NotImplementedError

    async def fetch_result(self, *args, **kwargs):
        raise NotImplementedError


@nexusrpc.handler.service(interface=MyService)
class MyServiceImpl:
    @nexusrpc.handler.operation
    def my_sync_or_async_operation(
        self,
    ) -> nexusrpc.handler.Operation[MyInput, MyOutput]:
        return MySyncOrAsyncOperation()

    @nexusrpc.handler.sync_operation
    async def my_sync_operation(
        self, input: MyInput, options: nexusrpc.handler.StartOperationOptions
    ) -> MyOutput:
        assert isinstance(input.response_type, SyncResponse)
        return MyOutput(
            value="sync response",
            start_options_received_by_handler=options,
        )

    @temporalio.nexus.handler.workflow_operation
    async def my_async_operation(
        self, input: MyInput, options: nexusrpc.handler.StartOperationOptions
    ) -> temporalio.nexus.handler.StartWorkflowOperationResult[MyOutput]:
        assert isinstance(input.response_type, AsyncResponse)
        return await temporalio.nexus.handler.start_workflow(
            MyHandlerWorkflow.run,
            args=[input, options],
            id=input.response_type.operation_workflow_id,
            options=options,
        )


# -----------------------------------------------------------------------------
# Caller workflow
#
@workflow.defn
class MyCallerWorkflow:
    """
    A workflow that executes a Nexus operation, specifying whether it should return
    synchronously or asynchronously.
    """

    @workflow.init
    def __init__(
        self,
        input: MyInput,
        request_cancel: bool,
        task_queue: str,
    ) -> None:
        self.nexus_service = workflow.NexusClient(
            service=MyService,
            endpoint=make_nexus_endpoint_name(task_queue),
            schedule_to_close_timeout=timedelta(seconds=10),
        )
        self._nexus_operation_started = False
        self._proceed = False

    @workflow.run
    async def run(
        self,
        input: MyInput,
        request_cancel: bool,
        task_queue: str,
    ) -> MyOutput:
        if input.response_type.use_shorthand_defined_operation:
            operation = (
                MyService.my_sync_operation
                if isinstance(input.response_type, SyncResponse)
                else MyService.my_async_operation
            )
        else:
            operation = MyService.my_sync_or_async_operation

        op_handle = await self.nexus_service.start_operation(
            operation,
            input,
            headers=input.start_options.headers,
        )
        print(f"🌈 {'after await start':<24}: {op_handle}")
        self._nexus_operation_started = True
        if isinstance(input.response_type, SyncResponse):
            assert op_handle.operation_token is None
        else:
            assert op_handle.operation_token

        if request_cancel:
            # Even for SyncResponse, the op_handle future is not done at this point; that
            # transition doesn't happen until the handle is awaited.
            print(f"🌈 {'before op_handle.cancel':<24}: {op_handle}")
            cancel_ret = op_handle.cancel()
            print(f"🌈 {'cancel returned':<24}: {cancel_ret}")

        print(f"🌈 {'before await op_handle':<24}: {op_handle}")
        try:
            output = await op_handle
        except Exception as e:
            print(f"🌈 {'await op_handle failed':<24}: {e.__class__}({e})")
            raise
        print(f"🌈 {'after await op_handle':<24}: {op_handle} -> {output}")
        return output

    @workflow.update
    async def wait_nexus_operation_started(self) -> None:
        await workflow.wait_condition(lambda: self._nexus_operation_started)


# -----------------------------------------------------------------------------
# Tests
#


# TODO(dan): cross-namespace tests
# TODO(dan): nexus endpoint pytest fixture?
# TODO: get rid of UnsandboxedWorkflowRunner (due to xray)
@pytest.mark.parametrize("request_cancel", [False, True])
@pytest.mark.parametrize("use_shorthand_defined_operation", [False, True])
async def test_sync_response(
    client: Client,
    request_cancel: bool,
    use_shorthand_defined_operation: bool,
):
    task_queue = str(uuid.uuid4())
    async with Worker(
        client,
        nexus_services=[MyServiceImpl()],
        workflows=[MyCallerWorkflow, MyHandlerWorkflow],
        task_queue=task_queue,
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        await create_nexus_endpoint(task_queue, client)
        caller_wf_handle = await client.start_workflow(
            MyCallerWorkflow.run,
            args=[
                MyInput(
                    response_type=SyncResponse(use_shorthand_defined_operation),
                    start_options=nexusrpc.handler.StartOperationOptions(
                        headers={"my-header-key": "my-header-value"},
                    ),
                ),
                request_cancel,
                task_queue,
            ],
            id=str(uuid.uuid4()),
            task_queue=task_queue,
        )

        # The operation result is returned even when request_cancel=True, because the
        # response was synchronous and it could not be cancelled. See explanation below.
        result = await caller_wf_handle.result()
        assert result.value == "sync response"
        assert result.start_options_received_by_handler


@pytest.mark.parametrize("request_cancel", [False, True])
@pytest.mark.parametrize("use_shorthand_defined_operation", [False, True])
async def test_async_response(
    client: Client,
    request_cancel: bool,
    use_shorthand_defined_operation: bool,
):
    print(
        f"🌈 {'test_async_response':<24}: {request_cancel=} {use_shorthand_defined_operation=}"
    )
    task_queue = str(uuid.uuid4())
    async with Worker(
        client,
        nexus_services=[MyServiceImpl()],
        workflows=[MyCallerWorkflow, MyHandlerWorkflow],
        task_queue=task_queue,
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        await create_nexus_endpoint(task_queue, client)
        operation_workflow_id = "default-workflow-id"

        # Start the caller workflow.
        block_forever_waiting_for_cancellation = request_cancel
        caller_wf_handle = await client.start_workflow(
            MyCallerWorkflow.run,
            args=[
                MyInput(
                    response_type=AsyncResponse(
                        operation_workflow_id,
                        block_forever_waiting_for_cancellation,
                        use_shorthand_defined_operation,
                    ),
                    start_options=nexusrpc.handler.StartOperationOptions(
                        headers={"my-header-key": "my-header-value"},
                    ),
                ),
                request_cancel,
                task_queue,
            ],
            id=str(uuid.uuid4()),
            task_queue=task_queue,
        )

        # Wait until the caller wf knows that the Nexus operation has started.
        await caller_wf_handle.execute_update(
            MyCallerWorkflow.wait_nexus_operation_started
        )
        # check that the operation-backing workflow now exists, and that (a) the handler
        # workflow accepted the link to the calling Nexus event, and that (b) the caller
        # workflow NexusOperationStarted event received in return a link to the
        # operation-backing workflow.
        handler_wf_handle = client.get_workflow_handle(operation_workflow_id)
        # TODO(dan): race here? How do we know it hasn't been canceled already?
        handler_wf_info = await handler_wf_handle.describe()
        assert handler_wf_info.status in [
            WorkflowExecutionStatus.RUNNING,
            WorkflowExecutionStatus.COMPLETED,
        ]
        await assert_caller_workflow_has_link_to_handler_workflow(
            caller_wf_handle, handler_wf_handle, handler_wf_info.run_id
        )
        await assert_handler_workflow_has_link_to_caller_workflow(
            caller_wf_handle, handler_wf_handle
        )

        if request_cancel:
            # The operation response was asynchronous and so request_cancel is honored. See
            # explanation below.
            # TODO: what error should be raised here?
            with pytest.raises(BaseException) as ei:
                await caller_wf_handle.result()
            e = ei.value
            print(f"🌈 workflow failed: {e.__class__.__name__}({e})")
            handler_wf_info = await handler_wf_handle.describe()
            assert handler_wf_info.status == WorkflowExecutionStatus.CANCELED
        else:
            handler_wf_info = await handler_wf_handle.describe()
            assert handler_wf_info.status == WorkflowExecutionStatus.COMPLETED
            result = await caller_wf_handle.result()
            assert result.value == "workflow result"
            assert result.start_options_received_by_handler


def make_nexus_endpoint_name(task_queue: str) -> str:
    # Create endpoints for different task queues without name collisions.
    return f"nexus-endpoint-{task_queue}"


async def create_nexus_endpoint(task_queue: str, client: Client) -> None:
    name = make_nexus_endpoint_name(task_queue)
    await client.operator_service.create_nexus_endpoint(
        temporalio.api.operatorservice.v1.CreateNexusEndpointRequest(
            spec=temporalio.api.nexus.v1.EndpointSpec(
                name=name,
                target=temporalio.api.nexus.v1.EndpointTarget(
                    worker=temporalio.api.nexus.v1.EndpointTarget.Worker(
                        namespace=client.namespace,
                        task_queue=task_queue,
                    )
                ),
            )
        )
    )


async def assert_caller_workflow_has_link_to_handler_workflow(
    caller_wf_handle: WorkflowHandle,
    handler_wf_handle: WorkflowHandle,
    handler_wf_run_id: str,
):
    caller_history = await caller_wf_handle.fetch_history()
    op_started_event = next(
        e
        for e in caller_history.events
        if (
            e.event_type
            == temporalio.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED
        )
    )
    [link] = op_started_event.links
    assert link.workflow_event.namespace == handler_wf_handle._client.namespace
    assert link.workflow_event.workflow_id == handler_wf_handle.id
    assert link.workflow_event.run_id
    assert link.workflow_event.run_id == handler_wf_run_id
    assert (
        link.workflow_event.event_ref.event_type
        == temporalio.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
    )


async def assert_handler_workflow_has_link_to_caller_workflow(
    caller_wf_handle: WorkflowHandle,
    handler_wf_handle: WorkflowHandle,
):
    handler_history = await handler_wf_handle.fetch_history()
    wf_started_event = next(
        e
        for e in handler_history.events
        if (
            e.event_type
            == temporalio.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
        )
    )
    [link] = wf_started_event.links
    assert link.workflow_event.namespace == caller_wf_handle._client.namespace
    assert link.workflow_event.workflow_id == caller_wf_handle.id
    assert link.workflow_event.run_id
    assert link.workflow_event.run_id == caller_wf_handle.first_execution_run_id
    assert (
        link.workflow_event.event_ref.event_type
        == temporalio.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED
    )


# TODO(dan): test exceptions in Nexus worker are raised

# When request_cancel is True, the NexusOperationHandle in the workflow evolves
# through the following states:
#                           start_fut             result_fut            handle_task w/ fut_waiter                        (task._must_cancel)
#
# Case 1: Sync Nexus operation response w/ cancellation of NexusOperationHandle
# -----------------------------------------------------------------------------
# >>>>>>>>>>>> WFT 1
# after await start       : Future_7856[FINISHED] Future_7984[FINISHED] Task[PENDING] fut_waiter = Future_8240[FINISHED]) (False)
# before op_handle.cancel : Future_7856[FINISHED] Future_7984[FINISHED] Task[PENDING] fut_waiter = Future_8240[FINISHED]) (False)
# Future_8240[FINISHED].cancel() -> False  # no state transition; fut_waiter is already finished
# cancel returned         : True
# before await op_handle  : Future_7856[FINISHED] Future_7984[FINISHED] Task[PENDING] fut_waiter = Future_8240[FINISHED]) (True)
# --> Despite cancel having been requested, this await on the nexus op handle does not
#     raise CancelledError, because the task's underlying fut_waiter is already finished.
# after await op_handle   : Future_7856[FINISHED] Future_7984[FINISHED] Task[FINISHED] fut_waiter = None) (False)
#
#
# Case 2: Async Nexus operation response w/ cancellation of NexusOperationHandle
# ------------------------------------------------------------------------------
# >>>>>>>>>>>> WFT 1
# after await start       : Future_7568[FINISHED] Future_7696[PENDING] Task[PENDING] fut_waiter = Future_7952[PENDING]) (False)
# >>>>>>>>>>>> WFT 2
# >>>>>>>>>>>> WFT 3
# after await proceed     : Future_7568[FINISHED] Future_7696[PENDING] Task[PENDING] fut_waiter = Future_7952[PENDING]) (False)
# before op_handle.cancel : Future_7568[FINISHED] Future_7696[PENDING] Task[PENDING] fut_waiter = Future_7952[PENDING]) (False)
# Future_7952[PENDING].cancel() -> True  # transition to cancelled state; fut_waiter was not finished
# cancel returned         : True
# before await op_handle  : Future_7568[FINISHED] Future_7696[PENDING] Task[PENDING] fut_waiter = Future_7952[CANCELLED]) (False)
# --> This await on the nexus op handle raises CancelledError, because the task's underlying fut_waiter is cancelled.
#
# Thus in the sync case, although the caller workflow attempted to cancel the
# NexusOperationHandle, this did not result in a CancelledError when the handle was
# awaited, because both resolve_nexus_operation_start and resolve_nexus_operation jobs
# were sent in the same activation and hence the task's fut_waiter was already finished.
#
# But in the async case, at the time that we cancel the NexusOperationHandle, only the
# resolve_nexus_operation_start job had been sent; the result_fut was unresolved. Thus
# when the handle was awaited, CancelledError was raised.
#
# To create output like that above, set the following __repr__s:
# asyncio.Future:
# def __repr__(self):
#     return f"{self.__class__.__name__}_{str(id(self))[-4:]}[{self._state}]"
# _NexusOperationHandle:
# def __repr__(self) -> str:
#     return (
#         f"{self._start_fut} "
#         f"{self._result_fut} "
#         f"Task[{self._task._state}] fut_waiter = {self._task._fut_waiter}) ({self._task._must_cancel})"
#     )
