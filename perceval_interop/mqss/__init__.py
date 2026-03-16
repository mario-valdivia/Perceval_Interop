try:
    from .mqss_session import MQSSSession
except ModuleNotFoundError:
    from perceval_interop.utils import MissingDependency

    extra_name = "mqss"
    MQSSSession = MissingDependency("MQSSSession", extra_name)
