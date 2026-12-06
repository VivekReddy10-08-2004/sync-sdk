from app.adapters.postgres import PostgresRemoteStore
from sync_sdk import SyncRuntime
from sync_sdk.ports import RemoteStore

gateway = PostgresRemoteStore()
runtime = SyncRuntime(gateway)


def get_remote_store() -> RemoteStore:
    return gateway
