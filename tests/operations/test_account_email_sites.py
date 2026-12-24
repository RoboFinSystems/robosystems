"""Every place that writes an account's address, or its verified standing.

An address is an account's once its holder has confirmed it, so the stored
address moves in one function (``operations.account_email.move_email``) and
each caller of it, and each place that creates an account or marks an address
verified, is listed here with the authority it acts on. A new site fails this
test until it is routed through the same function or listed with its reason.

A source scan, because the property is where the writes are, not what one
call returns.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "robosystems"

FIELDS = {"email", "email_verified"}
ADDRESS_FUNCTIONS = {"move_email", "provision_user", "verify_email"}
ACCOUNT_MODEL = "models/core/user/user.py"

Site = tuple[str, str, str]

# (file, enclosing function, what it does) -> the authority it acts on.
EXPECTED: dict[Site, str] = {
  # The mechanism.
  ("operations/account_email.py", "move_email", "sets .email"): (
    "the one assignment of a stored address after creation"
  ),
  ("operations/account_email.py", "move_email", "sets .email_verified"): (
    "the standing its caller states for the new address"
  ),
  ("operations/account_email.py", "confirm_email_change", "calls move_email"): (
    "the link sent to the new address, opened from the account's own session"
  ),
  ("routers/user/main.py", "update_user_profile", "calls move_email"): (
    "a deployment without email verification: there is no link to open"
  ),
  ("routers/scim/users.py", "replace_user", "calls move_email"): (
    "the identity provider's assertion, for a member of its own organization"
  ),
  # Verification.
  ("models/core/user/user.py", "verify_email", "sets .email_verified"): (
    "the verification link, opened from the account's own session"
  ),
  ("routers/auth/email_verification.py", "verify_email", "calls verify_email"): (
    "the verification link, opened from the account's own session"
  ),
  # Creation.
  ("models/core/user/user.py", "create", "builds an account"): (
    "a new account at an address nobody holds; unverified unless its caller says"
  ),
  ("operations/user_provisioning.py", "provision_user", "calls create"): (
    "the one place an account is created"
  ),
  ("operations/user_provisioning.py", "provision_user", "sets .email_verified"): (
    "the standing its caller states for a new account"
  ),
  ("routers/auth/register.py", "register", "calls provision_user"): (
    "verified only by an invitation link sent to the address, or with verification off"
  ),
  ("routers/scim/users.py", "create_user", "calls provision_user"): (
    "the identity provider's assertion"
  ),
  # Objects rebuilt from a cached profile for one request; never stored.
  ("middleware/auth/utils.py", "_hydrate_user_from_cache", "sets .email"): (
    "a copy of the stored profile"
  ),
  ("middleware/auth/utils.py", "_hydrate_user_from_cache", "sets .email_verified"): (
    "a copy of the stored profile"
  ),
  ("middleware/auth/dependencies.py", "_create_user_from_cache", "builds an account"): (
    "a copy of the stored profile"
  ),
  ("middleware/auth/oauth.py", "_principal_from_payload", "builds an account"): (
    "a copy of the stored profile"
  ),
  # Not an account's address.
  ("operations/extensions/loader.py", "_capture_agents_from_qb", "sets .email"): (
    "a counterparty record in a tenant's ledger"
  ),
  ("admin/commands/users_orgs.py", "list_users", 'sets ["email"]'): (
    "a search filter on a read"
  ),
}


def _callee(node: ast.Call) -> tuple[str | None, str | None]:
  """``(owner, name)`` of a call: ``User.create(...)`` -> ``("User", "create")``."""
  func = node.func
  if isinstance(func, ast.Name):
    return None, func.id
  if isinstance(func, ast.Attribute):
    owner = func.value.id if isinstance(func.value, ast.Name) else None
    return owner, func.attr
  return None, None


def _targets(node: ast.AST) -> list[ast.expr]:
  if isinstance(node, ast.Assign):
    return list(node.targets)
  if isinstance(node, (ast.AnnAssign, ast.AugAssign)):
    return [node.target]
  return []


def _what(node: ast.AST, relative: str) -> list[str]:
  found: list[str] = []
  constructors = {"User", "cls"} if relative == ACCOUNT_MODEL else {"User"}
  for target in _targets(node):
    if isinstance(target, ast.Attribute) and target.attr in FIELDS:
      found.append(f"sets .{target.attr}")
    if (
      isinstance(target, ast.Subscript)
      and isinstance(target.slice, ast.Constant)
      and target.slice.value in FIELDS
    ):
      found.append(f'sets ["{target.slice.value}"]')
  if isinstance(node, ast.Call):
    owner, name = _callee(node)
    keywords = {keyword.arg for keyword in node.keywords}
    if name in ADDRESS_FUNCTIONS:
      found.append(f"calls {name}")
    elif name == "update" and keywords & FIELDS:
      found.append("calls update with an address")
    elif name == "create" and owner in constructors:
      found.append("calls create")
    elif name in constructors and owner is None and "email" in keywords:
      found.append("builds an account")
    elif name == "setattr" and any(
      isinstance(arg, ast.Constant) and arg.value in FIELDS for arg in node.args
    ):
      found.append("calls setattr with an address")
  return found


def _scan() -> set[Site]:
  sites: set[Site] = set()
  for path in sorted(PACKAGE.rglob("*.py")):
    relative = path.relative_to(PACKAGE).as_posix()
    tree = ast.parse(path.read_text(encoding="utf-8"))

    def visit(node: ast.AST, function: str, relative: str = relative) -> None:
      for child in ast.iter_child_nodes(node):
        inner = function
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
          inner = child.name
        for what in _what(child, relative):
          sites.add((relative, inner, what))
        visit(child, inner)

    visit(tree, "<module>")
  return sites


FOUND = _scan()


@pytest.mark.unit
@pytest.mark.parametrize(
  "site", sorted(FOUND | set(EXPECTED)), ids=lambda site: " :: ".join(site)
)
def test_every_write_of_an_address_is_a_known_one(site: Site):
  assert site in EXPECTED, (
    f"{site[0]} ({site[1]}) {site[2]}, and is not listed. Route a change of a "
    "stored address through operations.account_email.move_email, or list the "
    "site in EXPECTED with the authority it acts on."
  )
  assert site in FOUND, (
    f"{site[0]} ({site[1]}) no longer {site[2]}. Remove it from EXPECTED, or "
    "check the scan still matches the code."
  )
