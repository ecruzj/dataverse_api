from functools import wraps
from src.dataverse_apis.core.services.env_loader import get_dataverse_environment
from src.dataverse_apis.core.services.utils import confirm_production_execution
from src.dataverse_apis.core.logging.logging_conf import get_logger

def require_production_confirmation(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        log = get_logger(func.__module__)
        env = get_dataverse_environment()

        if env == "PROD":
            ok = confirm_production_execution(app_name="dataverse_apis")
            if not ok:
                log.warning(
                    f"Execution cancelled by user before running {func.__name__} in PROD."
                )
                return None

        log.info(f"Executing {func.__name__} in environment={env}")
        return func(*args, **kwargs)

    return wrapper