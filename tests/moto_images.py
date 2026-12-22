"""One machine image id for tests that launch an instance under moto.

Listing every image moto ships (`describe_images(Owners=["amazon"])`) returns
more than a thousand of them and takes most of a second to serialize, which
a test that only needs any valid id paid on every launch. The catalog is the
same in every `mock_aws` context, so the id is looked up once per process.
"""

from typing import Any

_image_id: str | None = None


def any_image_id(ec2: Any) -> str:
  """An image id `run_instances` accepts. Call inside an active `mock_aws`."""
  global _image_id
  if _image_id is None:
    _image_id = ec2.describe_images(Owners=["amazon"])["Images"][0]["ImageId"]
  return _image_id
