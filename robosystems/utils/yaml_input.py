"""YAML that arrives from a caller. Every parse of user input goes through here."""

from typing import Any

import yaml

# The most text read as YAML from a caller, checked before it is parsed. The
# platform's whole schema is under 70,000 characters as YAML.
MAX_YAML_CHARACTERS = 250_000


class _NoAliasLoader(yaml.SafeLoader):
  """Refuses YAML aliases: a repeated reference is cheap to parse and
  expands on every later copy or serialization."""

  def compose_node(self, parent, index):
    if self.check_event(yaml.AliasEvent):
      raise yaml.YAMLError("YAML aliases are not allowed")
    return super().compose_node(parent, index)


def load_untrusted_yaml(text: str) -> Any:
  if len(text) > MAX_YAML_CHARACTERS:
    raise yaml.YAMLError(
      f"YAML of {len(text):,} characters is not read; the most is "
      f"{MAX_YAML_CHARACTERS:,}. Send a document this large as JSON."
    )
  return yaml.load(text, Loader=_NoAliasLoader)  # noqa: S506
