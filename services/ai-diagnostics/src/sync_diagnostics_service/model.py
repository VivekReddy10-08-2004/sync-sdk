"""Expose the add-on's existing BYOM transport as a LangChain chat model."""

import json

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, convert_to_openai_messages
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.utils.function_calling import convert_to_openai_tool
from pydantic import ConfigDict

from sync_sdk.diagnostics.provider import (
    DiagnosticUnavailable,
    OpenAICompatibleProvider,
)


class DiagnosticChatModel(BaseChatModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    provider: OpenAICompatibleProvider

    @property
    def _llm_type(self) -> str:
        return "sync-sdk-byom"

    def bind_tools(self, tools, **kwargs):
        return self.bind(tools=[convert_to_openai_tool(tool) for tool in tools])

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        raise NotImplementedError("The diagnostics provider requires async invocation")

    async def _agenerate(
        self, messages, stop=None, run_manager=None, *, tools=None, **kwargs
    ):
        converted = convert_to_openai_messages(messages)
        assert isinstance(converted, list)
        message = await self.provider.complete_message(converted, tools=tools)
        try:
            calls = [
                {
                    "name": item["function"]["name"],
                    "args": json.loads(item["function"]["arguments"]),
                    "id": item["id"],
                }
                for item in message.get("tool_calls", [])
            ]
            reply = AIMessage(content=message.get("content") or "", tool_calls=calls)
        except (KeyError, TypeError, ValueError, RecursionError):
            raise DiagnosticUnavailable("Model returned an invalid tool call") from None
        return ChatResult(generations=[ChatGeneration(message=reply)])
