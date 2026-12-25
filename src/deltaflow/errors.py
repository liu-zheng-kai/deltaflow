"""Error types and CLI exit codes (ARCHITECTURE.md §17)."""
from __future__ import annotations


class DeltaFlowError(Exception):
    exit_code = 5
    code = "INTERNAL"

    def __init__(self, messages: str | list[str]):
        if isinstance(messages, str):
            messages = [messages]
        self.messages = list(messages)
        super().__init__("; ".join(self.messages))


class ConfigError(DeltaFlowError):
    exit_code = 1
    code = "CONFIG_ERROR"


class IncrementalRejected(DeltaFlowError):
    exit_code = 2
    code = "INCREMENTAL_REJECTED"


class CommitConflict(DeltaFlowError):
    exit_code = 3
    code = "COMMIT_CONFLICT"


class DataContractError(DeltaFlowError):
    exit_code = 4
    code = "DATA_CONTRACT"


class ConsumerBehindRetention(DeltaFlowError):
    """Required snapshot or CDC history has been expired (callers fall back to full refresh)."""
    exit_code = 5
    code = "CONSUMER_BEHIND_RETENTION"


class NotImplementedYet(DeltaFlowError):
    exit_code = 5
    code = "NOT_IMPLEMENTED"
