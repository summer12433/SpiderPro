"""Offline project configuration contracts. No network or persistence side effects."""

from .project import CONFIG_VERSION, NormalizedProject, ProfileCatalog, normalize_project_yaml
from .schema import ContractError, SchemaCatalog
from .secret_preflight import PermissionDeclaration, verify_secret_bundle

__all__ = [
    "CONFIG_VERSION", "ContractError", "NormalizedProject", "ProfileCatalog",
    "SchemaCatalog", "normalize_project_yaml", "PermissionDeclaration", "verify_secret_bundle",
]
