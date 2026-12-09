from dependency_injector import containers, providers
from manager.monitor import Monitor
from manager.command import Command
from manager.accessor import Accessor
from manager.storage import Storage
from manager.snapshot import Snapshot
from manager.register import Register

class Container(containers.DeclarativeContainer):

    monitor = providers.Singleton(Monitor)
    
    accessor = providers.Factory(Accessor, monitor)
    storage = providers.Factory(Storage, monitor)
    register = providers.Factory(Register, monitor, storage)
    command = providers.Factory(Command, monitor, accessor, register, storage)
    snapshot = providers.Factory(Snapshot, monitor, accessor, storage, register, command)
