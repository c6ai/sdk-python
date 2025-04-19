from __future__ import annotations

import base64
import json
import logging
import re
import types
import typing
import urllib.parse
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from typing import (
    Any,
    Awaitable,
    Callable,
    Generic,
    Optional,
    Sequence,
    TypeVar,
)

import nexusrpc.handler
from hyperlinked import hyperlinked, print
from nexusrpc.handler import _ServiceImpl
from typing_extensions import Concatenate, overload

import temporalio.api.common.v1
import temporalio.api.enums.v1
import temporalio.common
from temporalio.client import (
    Client,
    WorkflowHandle,
)
from temporalio.types import (
    MethodAsyncNoParam,
    MethodAsyncSingleParam,
    MultiParamSpec,
    ParamType,
    ReturnType,
    SelfType,
)

O = TypeVar("O")
I = TypeVar("I")
S = TypeVar("S", bound=_ServiceImpl)

logger = logging.getLogger(__name__)


class StartWorkflowOperationResult(
    nexusrpc.handler.StartOperationAsyncResult, Generic[O]
):
    @classmethod
    def from_workflow_handle(
        cls, workflow_handle: WorkflowHandle[Any, O]
    ) -> StartWorkflowOperationResult[O]:
        if workflow_handle.first_execution_run_id is None:
            raise ValueError(
                f"Workflow handle {workflow_handle} has no first execution run ID. "
                "Cannot create StartWorkflowOperationResult."
            )
        return cls(
            token=cls._encode_token(
                workflow_handle.id, workflow_handle.first_execution_run_id
            ),
            links=[
                _workflow_event_to_nexus_link(
                    _workflow_handle_to_workflow_execution_started_event_link(
                        workflow_handle
                    )
                )
            ],
            # TODO(dan): headers
            headers={},
        )

    @staticmethod
    def _encode_token(workflow_id: str, run_id: str) -> str:
        return base64.b64encode(json.dumps([workflow_id, run_id]).encode()).decode()

    @staticmethod
    def _decode_token(token: str) -> tuple[str, str]:
        try:
            workflow_id, run_id = map(str, json.loads(base64.b64decode(token)))
        except Exception as e:
            raise ValueError(f"Invalid token: {token}") from e
        return workflow_id, run_id

    @staticmethod
    def to_workflow_handle(token: str, client: Client) -> WorkflowHandle[Any, O]:
        workflow_id, run_id = StartWorkflowOperationResult._decode_token(token)
        return client.get_workflow_handle(workflow_id, run_id=run_id)


# TODO(dan): overloads should use SelfType, ParamType, ReturnType?


# No-param overload
@overload
async def start_workflow(
    workflow: MethodAsyncNoParam[SelfType, ReturnType],
    *,
    id: str,
    options: nexusrpc.handler.StartOperationOptions,
    client: Optional[Client] = None,
    task_queue: Optional[str] = None,
) -> StartWorkflowOperationResult[ReturnType]: ...


# Single-param overload
@overload
async def start_workflow(
    workflow: MethodAsyncSingleParam[SelfType, ParamType, ReturnType],
    arg: ParamType,
    *,
    id: str,
    options: nexusrpc.handler.StartOperationOptions,
    client: Optional[Client] = None,
    task_queue: Optional[str] = None,
) -> StartWorkflowOperationResult[ReturnType]: ...


# Multiple-params overload
@overload
async def start_workflow(
    workflow: Callable[Concatenate[SelfType, MultiParamSpec], Awaitable[ReturnType]],
    *,
    args: Sequence[Any],
    id: str,
    options: nexusrpc.handler.StartOperationOptions,
    client: Optional[Client] = None,
    task_queue: Optional[str] = None,
) -> StartWorkflowOperationResult[ReturnType]: ...


# TODO(dan): Overload for string-name workflow


# TODO(dan): name of AsyncWorkflowOperationResult?
async def start_workflow(
    workflow: Callable[..., Awaitable[Any]],
    arg: Any = temporalio.common._arg_unset,
    *,
    args: Sequence[Any] = [],
    id: str,
    options: nexusrpc.handler.StartOperationOptions,
    client: Optional[Client] = None,
    task_queue: Optional[str] = None,
) -> StartWorkflowOperationResult[Any]:
    if client is None:
        client = get_client()
    if task_queue is None:
        # TODO(dan): are we handling empty string well elsewhere?
        task_queue = get_task_queue()
    completion_callbacks = (
        [
            temporalio.common.NexusCompletionCallback(
                url=options.callback_url, header=options.callback_header
            )
        ]
        if options.callback_url
        else []
    )
    print(f"🌈 starting workflow {workflow} {id} in task queue {task_queue}")
    for link in options.links:
        print(f"🌈 link: {link}")
    # We need to pass options (completion_callbacks, links, on_conflict_options) which are
    # deliberately not exposed in any overload, hence the type error.
    workflow_handle = await client.start_workflow(  # type: ignore
        workflow,
        args=temporalio.common._arg_or_args(arg, args),
        id=id,
        task_queue=task_queue,
        nexus_completion_callbacks=completion_callbacks,
        workflow_event_links=[_nexus_link_to_workflow_event(l) for l in options.links],
    )
    return StartWorkflowOperationResult.from_workflow_handle(workflow_handle)


# Not for merge: this is not required for Temporal Nexus, but implementing in
# order to check that the design extends well to this.
async def fetch_workflow_info(
    operation_token: str,
    options: nexusrpc.handler.FetchOperationInfoOptions,
) -> nexusrpc.handler.OperationInfo:
    # TODO(dan)
    return nexusrpc.handler.OperationInfo(
        token=operation_token,
        status=nexusrpc.handler.OperationState.RUNNING,
    )


# Not for merge: this is not required for Temporal Nexus, but implementing in
# order to check that the design extends well to this.
async def fetch_workflow_result(
    operation_token: str,
    options: nexusrpc.handler.FetchOperationResultOptions,
    client: Optional[Client] = None,
) -> Any:
    # TODO(dan): type safety
    _client = client or get_client()
    _client = get_client()
    workflow_handle = StartWorkflowOperationResult.to_workflow_handle(
        operation_token, _client
    )
    return await workflow_handle.result()


async def cancel_workflow(
    operation_token: str,
    options: nexusrpc.handler.CancelOperationOptions,
    client: Optional[Client] = None,
) -> None:
    _client = client or get_client()
    workflow_handle = StartWorkflowOperationResult.to_workflow_handle(
        operation_token, _client
    )
    await workflow_handle.cancel()


_current_context: ContextVar[_Context] = ContextVar("nexus-handler")


@dataclass
class _Context:
    client: Optional[Client]
    task_queue: Optional[str]


def get_client() -> Client:
    context = _current_context.get(None)
    if context is None:
        raise RuntimeError("Not in Nexus handler context")
    if context.client is None:
        raise RuntimeError("Nexus handler client not set")
    return context.client


def get_task_queue() -> str:
    context = _current_context.get(None)
    if context is None:
        raise RuntimeError("Not in Nexus handler context")
    if context.task_queue is None:
        raise RuntimeError("Nexus handler task queue not set")
    return context.task_queue


class WorkflowOperation(nexusrpc.handler.Operation[I, O]):
    def __init__(
        self,
        service: _ServiceImpl,
        start_method: Callable[
            [_ServiceImpl, I, nexusrpc.handler.StartOperationOptions],
            Awaitable[StartWorkflowOperationResult[O]],
        ],
    ):
        self.service = service

        # TODO: get rid of first parameter?
        @wraps(start_method)
        async def start(
            self, input: I, options: nexusrpc.handler.StartOperationOptions
        ) -> StartWorkflowOperationResult[O]:
            return await start_method(service, input, options)

        # TODO: get rid of first parameter?
        async def fetch_result(
            self, token: str, options: nexusrpc.handler.FetchOperationResultOptions
        ) -> O:
            return await fetch_workflow_result(token, options)

        # TODO(dan): experimental
        [out_type] = typing.get_args(typing.get_type_hints(start_method)["return"])
        fetch_result.__annotations__["return"] = out_type

        self.start = types.MethodType(start, self)
        self.fetch_result = types.MethodType(fetch_result, self)

    async def cancel(
        self, token: str, options: nexusrpc.handler.CancelOperationOptions
    ) -> None:
        await cancel_workflow(token, options)

    async def fetch_info(
        self, token: str, options: nexusrpc.handler.FetchOperationInfoOptions
    ) -> nexusrpc.handler.OperationInfo:
        return await fetch_workflow_info(token, options)


# TODO(dan): support overriding op name
def workflow_operation(
    start_method: Callable[
        [S, I, nexusrpc.handler.StartOperationOptions],
        Awaitable[StartWorkflowOperationResult[O]],
    ],
) -> Callable[[S], WorkflowOperation[I, O]]:
    def factory(service: S) -> WorkflowOperation[I, O]:
        return WorkflowOperation(service, start_method)

    factory.__nexus_operation__ = nexusrpc.handler._NexusOperationDefinition(
        name=start_method.__name__
    )
    return factory


# TODO(dan): confirm that it is correct not to use event_id in the following functions.
# Should the proto say explicitly that it's optional or how it behaves when it's missing?
def _workflow_handle_to_workflow_execution_started_event_link(
    handle: WorkflowHandle[Any, Any],
) -> temporalio.api.common.v1.Link.WorkflowEvent:
    if handle.first_execution_run_id is None:
        raise ValueError(
            f"Workflow handle {handle} has no first execution run ID. "
            "Cannot create WorkflowExecutionStarted event link."
        )
    return temporalio.api.common.v1.Link.WorkflowEvent(
        namespace=handle._client.namespace,
        workflow_id=handle.id,
        run_id=handle.first_execution_run_id,
        event_ref=temporalio.api.common.v1.Link.WorkflowEvent.EventReference(
            event_type=temporalio.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
        ),
    )


def _workflow_event_to_nexus_link(
    workflow_event: temporalio.api.common.v1.Link.WorkflowEvent,
) -> nexusrpc.handler.Link:
    scheme = "temporal"
    namespace = urllib.parse.quote(workflow_event.namespace)
    workflow_id = urllib.parse.quote(workflow_event.workflow_id)
    run_id = urllib.parse.quote(workflow_event.run_id)
    path = f"/namespaces/{namespace}/workflows/{workflow_id}/{run_id}/history"
    query_params = urllib.parse.urlencode(
        {
            "eventType": temporalio.api.enums.v1.EventType.Name(
                workflow_event.event_ref.event_type
            ),
            "referenceType": "EventReference",
        }
    )
    return nexusrpc.handler.Link(
        url=urllib.parse.urlunparse((scheme, "", path, "", query_params, "")),
        type=workflow_event.DESCRIPTOR.full_name,
    )


def _nexus_link_to_workflow_event(
    link: nexusrpc.handler.Link,
) -> Optional[temporalio.api.common.v1.Link.WorkflowEvent]:
    path_regex = re.compile(
        r"^/namespaces/(?P<namespace>[^/]+)/workflows/(?P<workflow_id>[^/]+)/(?P<run_id>[^/]+)/history$"
    )
    url = urllib.parse.urlparse(link.url)
    if not (match := path_regex.match(url.path)):
        from hyperlinked import print_stack

        logger.warning(
            hyperlinked(
                f"@@ Invalid Nexus link: {link}. Expected path to match {path_regex.pattern}"
            )
        )
        print_stack()
        exit(1)
        return None

    try:
        query_params = urllib.parse.parse_qs(url.query)
        [reference_type] = query_params.get("referenceType", [])
        if reference_type != "EventReference":
            raise ValueError(
                f"@@ Expected Nexus link URL query parameter referenceType to be EventReference but got: {reference_type}"
            )
        [event_type_name] = query_params.get("eventType", [])
        event_ref = temporalio.api.common.v1.Link.WorkflowEvent.EventReference(
            event_type=temporalio.api.enums.v1.EventType.Value(event_type_name)
        )
    except ValueError as err:
        logger.warning(
            f"@@ Failed to parse event type from Nexus link URL query parameters: {link} ({err})"
        )
        event_ref = None

    groups = match.groupdict()
    return temporalio.api.common.v1.Link.WorkflowEvent(
        namespace=urllib.parse.unquote(groups["namespace"]),
        workflow_id=urllib.parse.unquote(groups["workflow_id"]),
        run_id=urllib.parse.unquote(groups["run_id"]),
        event_ref=event_ref,
    )
