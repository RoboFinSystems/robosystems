"""Every 422 the spec declares is the body the API sends.

The RequestValidationError handler in main.py flattens FastAPI's list detail
into ErrorResponse, so FastAPI's default HTTPValidationError is a body no
route returns. Declaring it made the generated Python client parse a string
detail as a list and raise instead of surfacing the message.
"""

import json


def _spec(client) -> dict:
  return client.get("/openapi.json").json()


def test_no_response_declares_the_list_detail_shape(client):
  spec = _spec(client)
  assert "HTTPValidationError" not in json.dumps(spec["paths"])
  schemas = spec["components"]["schemas"]
  assert "HTTPValidationError" not in schemas
  assert "ValidationError" not in schemas


def test_a_validated_route_declares_error_response_for_422(client):
  spec = _spec(client)
  declared = [
    media["schema"]
    for methods in spec["paths"].values()
    for operation in methods.values()
    if isinstance(operation, dict)
    for code, response in operation.get("responses", {}).items()
    if code == "422"
    for media in (response.get("content") or {}).values()
  ]
  assert declared
  assert {"$ref": "#/components/schemas/ErrorResponse"} in declared
  assert "ErrorResponse" in spec["components"]["schemas"]


def test_a_request_validation_failure_sends_that_shape(client):
  response = client.post("/v1/auth/login", json={})
  assert response.status_code == 422
  body = response.json()
  assert isinstance(body["detail"], str)
  assert body["code"] == "VALIDATION_ERROR"
