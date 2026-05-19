import logging
import sys
from utils.config import settings

def setup_logger(name: str) -> logging.Logger:
    """
    Sets up a structured logger for the specified module name.
    """
    logger = logging.getLogger(name)
    
    # If logger already has handlers, don't add them again
    if logger.handlers:
        return logger
        
    logger.setLevel(settings.LOG_LEVEL.upper())
    
    # Create console handler and set level
    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(settings.LOG_LEVEL.upper())
    
    # Create formatter matching a professional distributed logging style
    formatter = logging.Formatter(
        "[%(asctime)s] [%(levelname)s] [%(name)s] [Thread:%(thread)d] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    handler.setFormatter(formatter)
    
    # Add handler to logger
    logger.addHandler(handler)
    
    # Prevent propagation to the root logger if we've already configured it
    logger.propagate = False
    
    return logger
