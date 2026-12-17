"""Time real FileSystem tools between two deterministic local model callbacks."""

from time import perf_counter_ns

from pydantic_ai import Agent
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai_harness import FileSystem


async def probe(backend, op, name, body) -> tuple[float, str]:
    if op == "read_file":
        args = {"path": name, "limit": 1}
        expected = body.partition("\n")[0].rstrip("\r")
    elif op == "write_file":
        args = {"path": name, "content": body}
        expected = f"Wrote {len(body)} chars"
    else:
        raise ValueError(f"Unknown tool {op!r}")

    started = result = None

    async def driver(messages, info):
        nonlocal started, result
        if started is None:
            response = ModelResponse(parts=[ToolCallPart(op, args)])
            started = perf_counter_ns()
            return response
        elapsed = (perf_counter_ns() - started) / 1e6
        part = messages[-1].parts[-1]
        if not isinstance(part, ToolReturnPart) or part.tool_name != op or part.outcome != "success":
            raise RuntimeError(f"No successful {op} response")
        text = str(part.content)
        if not expected or expected not in text:
            raise RuntimeError(f"Unexpected {op} result")
        result = elapsed, text
        return ModelResponse(parts=[TextPart("done")])

    agent = Agent(FunctionModel(driver), capabilities=[FileSystem()])
    await agent.run("Run the text file test.", workspace=backend)
    if result is None:
        raise RuntimeError("Missing tool result")
    return result
